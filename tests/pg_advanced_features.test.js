import fs from 'fs';
import os from 'os';
import path from 'path';
import { EventEmitter } from 'events';
import parseSql from '../parser/index.js';
import executeSql, { runWithDatabaseManager, shutdown } from '../execution-engine/index.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { ProtocolHandler } from '../networking/pgwire/ProtocolHandler.js';
import { QueryProxy } from '../networking/pgwire/QueryProxy.js';

/**
 * In-memory duplex-like mock socket for capturing raw PgWire v3 frames including `'A'` NotificationResponse.
 */
class MockSocket extends EventEmitter {
    constructor() {
        super();
        this.chunks = [];
        this.ended = false;
        this.destroyed = false;
        this.writableEnded = false;
        this.remoteAddress = '127.0.0.1';
        this.remotePort = 54399;
    }

    write(buf) {
        this.chunks.push(Buffer.from(buf));
        this.emit('written');
        return true;
    }

    end() {
        this.ended = true;
        this.writableEnded = true;
        this.emit('end');
    }

    destroy() {
        this.destroyed = true;
        this.writableEnded = true;
        this.emit('close');
    }

    drain() {
        const all = Buffer.concat(this.chunks);
        this.chunks = [];
        return all;
    }
}

function buildStartupMessage(params = { user: 'postgres', database: 'relational' }) {
    const parts = [Buffer.alloc(4)];
    parts[0].writeInt32BE(196608, 0);
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from('\0', 'utf8'));
    const body = Buffer.concat(parts);
    const frame = Buffer.alloc(4 + body.length);
    frame.writeInt32BE(frame.length, 0);
    body.copy(frame, 4);
    return frame;
}

function buildSimpleQuery(sql) {
    const sqlBuf = Buffer.from(`${sql}\0`, 'utf8');
    const frame = Buffer.alloc(5 + sqlBuf.length);
    frame[0] = 'Q'.charCodeAt(0);
    frame.writeInt32BE(4 + sqlBuf.length, 1);
    sqlBuf.copy(frame, 5);
    return frame;
}

function parseBackendFrames(buf) {
    const frames = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const len = buf.readInt32BE(offset + 1);
        if (offset + 1 + len > buf.length) break;
        const payload = buf.subarray(offset + 5, offset + 1 + len);
        offset += 1 + len;

        if (type === 'A') {
            const pid = payload.readInt32BE(0);
            const chEnd = payload.indexOf(0, 4);
            const channel = payload.toString('utf8', 4, chEnd);
            const plEnd = payload.indexOf(0, chEnd + 1);
            const text = payload.toString('utf8', chEnd + 1, plEnd);
            frames.push({ type, pid, channel, payload: text });
        } else if (type === 'E') {
            frames.push({ type, payload: payload.toString('utf8') });
        } else {
            frames.push({ type, payload });
        }
    }
    return frames;
}

async function createPgWireClient(backendPid, dbMgr) {
    const socket = new MockSocket();
    const session = {
        searchPath: ['public'],
        currentDatabase: 'relational',
        user: 'postgres',
        authenticatedUser: 'postgres'
    };
    const handler = new ProtocolHandler(
        socket,
        (q, cb, opts) => runWithDatabaseManager(dbMgr, () => QueryProxy.execute(q, session, cb, opts)),
        session,
        null,
        null,
        { backendPid, databaseManager: dbMgr }
    );
    runWithDatabaseManager(dbMgr, () => {
        handler.handleData(buildStartupMessage({ user: 'postgres', database: 'relational' }));
    });
    await new Promise(r => setTimeout(r, 20));
    socket.drain();

    const query = async (sql) => {
        const done = new Promise((resolve) => {
            const check = () => {
                const raw = Buffer.concat(socket.chunks);
                const frames = parseBackendFrames(raw);
                if (frames.some(f => f.type === 'Z')) {
                    socket.removeListener('written', check);
                    resolve(parseBackendFrames(socket.drain()));
                }
            };
            socket.on('written', check);
        });
        runWithDatabaseManager(dbMgr, () => {
            handler.handleData(buildSimpleQuery(sql));
        });
        return done;
    };

    const drainNotifications = () => {
        const frames = parseBackendFrames(socket.drain());
        return frames.filter(f => f.type === 'A');
    };

    return { socket, session, handler, query, drainNotifications };
}

async function runSql(dbMgr, sql, session = null) {
    const ast = parseSql(sql);
    const s = session || { searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
    return await runWithDatabaseManager(dbMgr, () => executeSql(ast, s, null, [], { returnObject: true }));
}

describe('Issue #278: PgWire LISTEN/NOTIFY & restart persistence', () => {
    let tempDir;
    let prevDataDir;

    beforeAll(async () => {
        prevDataDir = process.env.DATA_DIR;
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'rel-adv-278-'));
        process.env.DATA_DIR = tempDir;
    });

    afterAll(async () => {
        await shutdown().catch(() => {});
        if (prevDataDir === undefined) {
            delete process.env.DATA_DIR;
        } else {
            process.env.DATA_DIR = prevDataDir;
        }
        fs.rmSync(tempDir, { recursive: true, force: true });
    });

    test('PgWire NotificationResponse (A) commits cleanly, deduplicates, and discards on ROLLBACK / SAVEPOINT', async () => {
        const dbDir = path.join(tempDir, 'notify_db');
        fs.mkdirSync(dbDir, { recursive: true });
        const dbMgr = new DatabaseManager(dbDir);
        await dbMgr.open();

        try {
            const listener = await createPgWireClient(9101, dbMgr);
            const notifier = await createPgWireClient(9102, dbMgr);

            await listener.query('LISTEN jobs;');

            // Transaction NOTIFY must NOT fire before COMMIT
            await notifier.query("BEGIN; NOTIFY jobs, 'before_commit';");
            expect(listener.drainNotifications()).toHaveLength(0);

            // COMMIT delivers NotificationResponse ('A') to idle listener immediately
            await notifier.query('COMMIT;');
            let received = listener.drainNotifications();
            expect(received).toEqual([
                { type: 'A', pid: 9102, channel: 'jobs', payload: 'before_commit' }
            ]);

            // ROLLBACK suppresses queued notifications
            await notifier.query("BEGIN; NOTIFY jobs, 'rolled_back'; ROLLBACK;");
            expect(listener.drainNotifications()).toHaveLength(0);

            // SAVEPOINT / ROLLBACK TO SAVEPOINT discards only post-savepoint notifications, and COMMIT deduplicates duplicates
            await notifier.query(
                "BEGIN; NOTIFY jobs, 'keep'; NOTIFY jobs, 'keep'; SAVEPOINT sp1; NOTIFY jobs, 'drop_me'; ROLLBACK TO SAVEPOINT sp1; COMMIT;"
            );
            received = listener.drainNotifications();
            expect(received).toEqual([
                { type: 'A', pid: 9102, channel: 'jobs', payload: 'keep' }
            ]);

            // pg_notify() delivers via PgWire query path
            await notifier.query("SELECT pg_notify('jobs', 'via_fn');");
            received = listener.drainNotifications();
            expect(received).toEqual([
                { type: 'A', pid: 9102, channel: 'jobs', payload: 'via_fn' }
            ]);

            // UNLISTEN stops delivery
            await listener.query('UNLISTEN jobs;');
            await notifier.query("NOTIFY jobs, 'ignored';");
            expect(listener.drainNotifications()).toHaveLength(0);

            // Transactional LISTEN rolls back cleanly, commits and delivers self-notify on COMMIT
            await listener.query('BEGIN; LISTEN tx_only; ROLLBACK;');
            await notifier.query("NOTIFY tx_only, 'missed';");
            expect(listener.drainNotifications()).toHaveLength(0);

            const selfFrames = await listener.query("BEGIN; LISTEN tx_only; NOTIFY tx_only, 'self_msg'; COMMIT;");
            received = selfFrames.filter(f => f.type === 'A');
            expect(received).toEqual([
                { type: 'A', pid: 9101, channel: 'tx_only', payload: 'self_msg' }
            ]);

            await listener.query('UNLISTEN *;');
            runWithDatabaseManager(dbMgr, () => {
                listener.handler.handleData(Buffer.from([0x58, 0, 0, 0, 4])); // Terminate 'X'
                notifier.handler.handleData(Buffer.from([0x58, 0, 0, 0, 4]));
            });
        } finally {
            await dbMgr.closeAll();
        }
    });

    test('Persists sequences, enums, partial indexes, and expression indexes across DatabaseManager closeAll() and restart', async () => {
        const persistDir = path.join(tempDir, 'persist_db');
        fs.mkdirSync(persistDir, { recursive: true });
        const dbMgr1 = new DatabaseManager(persistDir);
        await dbMgr1.open();

        try {
            await runSql(dbMgr1, 'CREATE SEQUENCE persist_seq INCREMENT BY 2 MINVALUE 10 MAXVALUE 14 START 10');
            expect((await runSql(dbMgr1, "SELECT nextval('persist_seq')")).rows[0][0]).toBe('10');
            expect((await runSql(dbMgr1, "SELECT nextval('persist_seq')")).rows[0][0]).toBe('12');

            await runSql(dbMgr1, "CREATE TYPE prio AS ENUM ('low', 'medium', 'high')");
            await runSql(dbMgr1, 'CREATE TABLE tasks (id INT PRIMARY KEY, title TEXT, p prio, active BOOLEAN)');
            await runSql(dbMgr1, 'CREATE INDEX idx_tasks_prio ON tasks (p)');
            await runSql(dbMgr1, 'CREATE INDEX idx_tasks_lower_title ON tasks ((LOWER(title)))');
            await runSql(dbMgr1, 'CREATE UNIQUE INDEX uq_active_title ON tasks (title) WHERE active = true');

            await runSql(dbMgr1, "INSERT INTO tasks VALUES (1, 'First', 'high', true), (2, 'Second', 'low', false), (3, 'Second', 'medium', false)");
        } finally {
            await dbMgr1.closeAll();
        }

        // Restart database completely from disk
        const dbMgr2 = new DatabaseManager(persistDir);
        await dbMgr2.open();

        try {
            // Sequence state, maxvalue exhaustion (2200H), and increment survive restart
            expect((await runSql(dbMgr2, "SELECT nextval('persist_seq')")).rows[0][0]).toBe('14');
            await expect(runSql(dbMgr2, "SELECT nextval('persist_seq')")).rejects.toThrow(/reached maximum value/i);

            // Enum ordering & SecondaryIndex sortOrder survive restart
            const sorted = await runSql(dbMgr2, 'SELECT id, p FROM tasks ORDER BY p ASC');
            expect(sorted.rows.map(r => [r[0], r[1]])).toEqual([
                [2, 'low'],
                [3, 'medium'],
                [1, 'high']
            ]);

            // Expression index lookup & DML maintenance after restart
            const exprLookup = await runSql(dbMgr2, "SELECT id FROM tasks WHERE LOWER(title) = 'first'");
            expect(exprLookup.rows).toEqual([[1]]);

            // Partial unique index enforces uniqueness only for active=true after restart
            await expect(runSql(dbMgr2, "INSERT INTO tasks VALUES (4, 'First', 'low', true)")).rejects.toThrow(/unique constraint/i);
            await runSql(dbMgr2, "INSERT INTO tasks VALUES (4, 'First', 'low', false)");

            // Clean up
            await runSql(dbMgr2, 'DROP TABLE tasks');
            await runSql(dbMgr2, 'DROP TYPE prio');
            await runSql(dbMgr2, 'DROP SEQUENCE persist_seq');
        } finally {
            await dbMgr2.closeAll();
        }
    });
});
