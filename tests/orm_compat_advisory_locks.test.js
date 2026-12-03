import fs from 'fs';
import os from 'os';
import path from 'path';
import { EventEmitter } from 'events';

/**
 * In-memory duplex-like mock socket for testing ProtocolHandler termination frames without TCP ports.
 */
class MockSocket extends EventEmitter {
    constructor() {
        super();
        this.chunks = [];
        this.ended = false;
        this.destroyed = false;
        this.writableEnded = false;
        this.remoteAddress = '127.0.0.1';
        this.remotePort = 54321;
    }

    write(buf) {
        this.chunks.push(Buffer.isBuffer(buf) ? buf : Buffer.from(buf));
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

    consumeOutput() {
        const all = Buffer.concat(this.chunks);
        this.chunks = [];
        return all;
    }
}

/**
 * Builds a PgWire StartupMessage (protocol 3.0).
 * @param {Object<string, string>} params
 * @returns {Buffer}
 */
function buildStartupMessage(params = { user: 'postgres', database: 'relational' }) {
    const parts = [];
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from('\0'));
    const body = Buffer.concat(parts);
    const header = Buffer.alloc(8);
    header.writeUInt32BE(8 + body.length, 0);
    header.writeUInt32BE(196608, 4);
    return Buffer.concat([header, body]);
}

/**
 * Parses PgWire backend frames from a buffer.
 * @param {Buffer} buf
 * @returns {Array<Object>}
 */
function parseBackendMessages(buf) {
    const messages = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const len = buf.readUInt32BE(offset + 1);
        if (offset + 1 + len > buf.length) break;
        const payload = buf.subarray(offset + 5, offset + 1 + len);
        offset += 1 + len;

        if (type === 'E') {
            const fields = {};
            let pos = 0;
            while (pos < payload.length && payload[pos] !== 0) {
                const key = String.fromCharCode(payload[pos]);
                const end = payload.indexOf(0, pos + 1);
                if (end === -1) break;
                fields[key] = payload.toString('utf8', pos + 1, end);
                pos = end + 1;
            }
            messages.push({ type, fields });
        } else {
            messages.push({ type });
        }
    }
    return messages;
}

describe('ORM Compatibility, Advisory Locks, Backend Control & Extended Catalog (#274)', () => {
    let tempDir;
    let parseSql;
    let executeSql;
    let cleanupSession;
    let shutdown;
    let getSessionRegistry;
    let ProtocolHandler;
    let QueryProxy;

    /**
     * Parses and executes a SQL statement in-process and returns the parsed JSON response.
     * @param {string} sql - SQL statement
     * @param {Object} session - Session object
     * @returns {Promise<Object>}
     */
    async function query(sql, session) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session);
        const jsonStr = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
        return JSON.parse(jsonStr);
    }

    /**
     * Creates a fresh in-process session object.
     * @param {string} [user='postgres'] - Session username
     * @returns {Object}
     */
    function createSession(user = 'postgres') {
        return {
            transaction: null,
            searchPath: ['public'],
            currentDatabase: 'relational',
            user
        };
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-orm-compat-'));
        process.env.DATA_DIR = tempDir;

        parseSql = (await import('../parser/index.js')).default;
        const execMod = await import('../execution-engine/index.js');
        executeSql = execMod.default;
        cleanupSession = execMod.cleanupSession;
        shutdown = execMod.shutdown;

        getSessionRegistry = (await import('../execution-engine/SessionRegistry.js')).getSessionRegistry;
        ProtocolHandler = (await import('../networking/pgwire/ProtocolHandler.js')).ProtocolHandler;
        QueryProxy = (await import('../networking/pgwire/QueryProxy.js')).QueryProxy;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('Session-level advisory locks', () => {
        test('supports exclusive, shared, re-entrant counts, disjoint 1-arg vs 2-arg namespaces, and unlock_all', async () => {
            const sA = createSession();
            const sB = createSession();
            const sC = createSession();

            try {
                // Session A acquires single-key exclusive lock twice (re-entrant)
                expect((await query('SELECT pg_try_advisory_lock(1001);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_advisory_lock(1001);', sA)).rows).toEqual([[null]]);

                // Session B cannot acquire exclusive or shared on key 1001
                expect((await query('SELECT pg_try_advisory_lock(1001);', sB)).rows).toEqual([[false]]);
                expect((await query('SELECT pg_try_advisory_lock_shared(1001);', sB)).rows).toEqual([[false]]);

                // Two-key (0, 1001) lives in a disjoint key space from single-key 1001
                expect((await query('SELECT pg_try_advisory_lock(0, 1001);', sB)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_lock(0, 1001);', sA)).rows).toEqual([[false]]);
                expect((await query('SELECT pg_advisory_unlock(0, 1001);', sB)).rows).toEqual([[true]]);

                // First unlock decrements count from 2 -> 1; lock remains held
                expect((await query('SELECT pg_advisory_unlock(1001);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_lock(1001);', sB)).rows).toEqual([[false]]);

                // Second unlock releases completely; third returns false
                expect((await query('SELECT pg_advisory_unlock(1001);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_advisory_unlock(1001);', sA)).rows).toEqual([[false]]);
                expect((await query('SELECT pg_try_advisory_lock(1001);', sB)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_advisory_unlock(1001);', sB)).rows).toEqual([[true]]);

                // Shared advisory locks allow multiple concurrent readers, block writers
                expect((await query('SELECT pg_try_advisory_lock_shared(2002);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_lock_shared(2002);', sB)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_lock(2002);', sC)).rows).toEqual([[false]]);
                expect((await query('SELECT pg_advisory_unlock_shared(2002);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_lock(2002);', sC)).rows).toEqual([[false]]);
                expect((await query('SELECT pg_advisory_unlock_shared(2002);', sB)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_lock(2002);', sC)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_advisory_unlock(2002);', sC)).rows).toEqual([[true]]);

                // pg_advisory_unlock_all releases all session locks but leaves xact locks intact
                await query('BEGIN;', sA);
                expect((await query('SELECT pg_try_advisory_lock(2100);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_lock_shared(7, 8);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_xact_lock(2200);', sA)).rows).toEqual([[true]]);
                await query('SELECT pg_advisory_unlock_all();', sA);

                expect((await query('SELECT pg_try_advisory_lock(2100);', sB)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_lock(7, 8);', sB)).rows).toEqual([[true]]);
                // Xact lock 2200 is still held until sA commits/rolls back
                expect((await query('SELECT pg_try_advisory_lock(2200);', sB)).rows).toEqual([[false]]);

                await query('COMMIT;', sA);
                expect((await query('SELECT pg_try_advisory_lock(2200);', sB)).rows).toEqual([[true]]);
                await query('SELECT pg_advisory_unlock_all();', sB);
            } finally {
                cleanupSession(sA);
                cleanupSession(sB);
                cleanupSession(sC);
            }
        });

        test('blocks conflicting waiters, exposes pg_locks rows, honors lock_timeout (55P03), and detects deadlocks (40P01)', async () => {
            const sA = createSession();
            const sB = createSession();
            const reg = getSessionRegistry();
            reg.registerSession(9101, { session: sA });
            reg.registerSession(9102, { session: sB });

            try {
                await query('SELECT pg_advisory_lock(3001);', sA);

                let bAcquired = false;
                const waitPromise = query('SELECT pg_advisory_lock(3001);', sB).then(() => {
                    bAcquired = true;
                });

                await new Promise(r => setTimeout(r, 30));
                expect(bAcquired).toBe(false);

                // Inspect pg_locks: one granted row for sA (9101), one waiting row for sB (9102)
                const locksRes = await query(
                    "SELECT locktype, classid, objid, objsubid, pid, mode, granted FROM pg_catalog.pg_locks WHERE locktype = 'advisory' ORDER BY granted DESC;",
                    sA
                );
                expect(locksRes.rows).toEqual([
                    ['advisory', 0, 3001, 1, 9101, 'ExclusiveLock', true],
                    ['advisory', 0, 3001, 1, 9102, 'ExclusiveLock', false]
                ]);

                // Releasing on sA wakes sB
                await query('SELECT pg_advisory_unlock(3001);', sA);
                await waitPromise;
                expect(bAcquired).toBe(true);
                await query('SELECT pg_advisory_unlock(3001);', sB);

                // lock_timeout rejects with SQLSTATE 55P03
                await query('SELECT pg_advisory_lock(3002);', sA);
                await query("SET lock_timeout = '60ms';", sB);
                await expect(query('SELECT pg_advisory_lock(3002);', sB))
                    .rejects.toMatchObject({ sqlState: '55P03' });
                await query('SET lock_timeout = 0;', sB);
                await query('SELECT pg_advisory_unlock(3002);', sA);

                // Deadlock detection across two advisory keys throws SQLSTATE 40P01
                await query('SELECT pg_advisory_lock(4001);', sA);
                await query('SELECT pg_advisory_lock(4002);', sB);
                const aWait = query('SELECT pg_advisory_lock(4002);', sA);
                await new Promise(r => setTimeout(r, 20));
                await expect(query('SELECT pg_advisory_lock(4001);', sB))
                    .rejects.toMatchObject({ sqlState: '40P01' });

                await query('SELECT pg_advisory_unlock(4002);', sB);
                await aWait;
                await query('SELECT pg_advisory_unlock_all();', sA);
            } finally {
                cleanupSession(sA);
                cleanupSession(sB);
            }
        });

        test('releases all session advisory locks on client disconnect (cleanupSession) and wakes waiters', async () => {
            const sA = createSession();
            const sB = createSession();

            try {
                await query('SELECT pg_advisory_lock(6001);', sA);
                await query('SELECT pg_advisory_lock(6, 1);', sA);

                let woke = false;
                const waiter = query('SELECT pg_advisory_lock(6001);', sB).then(() => {
                    woke = true;
                });

                await new Promise(r => setTimeout(r, 25));
                expect(woke).toBe(false);

                // Simulate abrupt client disconnect
                cleanupSession(sA);
                await waiter;
                expect(woke).toBe(true);
                expect((await query('SELECT pg_try_advisory_lock(6, 1);', sB)).rows).toEqual([[true]]);
            } finally {
                cleanupSession(sA);
                cleanupSession(sB);
            }
        });
    });

    describe('Transaction-level advisory locks', () => {
        test('releases on COMMIT, ROLLBACK, and autocommit statement end', async () => {
            const sA = createSession();
            const sB = createSession();

            try {
                // Explicit transaction COMMIT release
                await query('BEGIN;', sA);
                await query('SELECT pg_advisory_xact_lock(5001);', sA);
                await query('SELECT pg_advisory_xact_lock_shared(5, 6);', sA);
                expect((await query('SELECT pg_try_advisory_xact_lock(5001);', sB)).rows).toEqual([[false]]);
                expect((await query('SELECT pg_try_advisory_xact_lock_shared(5, 6);', sB)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_xact_lock(5, 6);', sB)).rows).toEqual([[false]]);
                // Session unlock does not release xact lock
                expect((await query('SELECT pg_advisory_unlock(5001);', sA)).rows).toEqual([[false]]);
                await query('COMMIT;', sA);
                expect((await query('SELECT pg_try_advisory_xact_lock(5001);', sB)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_xact_lock(5, 6);', sB)).rows).toEqual([[true]]);

                // Explicit transaction ROLLBACK release
                await query('BEGIN;', sA);
                expect((await query('SELECT pg_try_advisory_xact_lock(5002);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_xact_lock(5002);', sB)).rows).toEqual([[false]]);
                await query('ROLLBACK;', sA);
                expect((await query('SELECT pg_try_advisory_xact_lock(5002);', sB)).rows).toEqual([[true]]);

                // Autocommit statement-end release
                expect((await query('SELECT pg_try_advisory_xact_lock(5003);', sA)).rows).toEqual([[true]]);
                expect((await query('SELECT pg_try_advisory_xact_lock(5003);', sB)).rows).toEqual([[true]]);
            } finally {
                cleanupSession(sA);
                cleanupSession(sB);
            }
        });
    });

    describe('pg_cancel_backend, pg_terminate_backend & generate_series cancellation', () => {
        test('cancels active query with 57014, enforces 42501 RBAC, and terminates PgWire backend with FATAL 57P01', async () => {
            const admin = createSession('postgres');
            await query('CREATE ROLE cancel_alice LOGIN;', admin);
            await query('CREATE ROLE cancel_bob LOGIN;', admin);

            const reg = getSessionRegistry();
            const aliceSess = createSession('cancel_alice');
            const bobSess = createSession('cancel_bob');
            reg.registerSession(9201, { session: admin });
            reg.registerSession(9202, { session: aliceSess });
            reg.registerSession(9203, { session: bobSess });

            try {
                // Non-superuser Bob cannot cancel or terminate Alice's or superuser's backend (42501)
                await expect(query('SELECT pg_cancel_backend(9202);', bobSess))
                    .rejects.toMatchObject({ sqlState: '42501' });
                await expect(query('SELECT pg_terminate_backend(9201);', bobSess))
                    .rejects.toMatchObject({ sqlState: '42501' });

                // Alice holds a lock while Bob waits; superuser cancels Bob's query -> 57014
                await query('SELECT pg_advisory_lock(7001);', aliceSess);
                const blockedBob = query('SELECT pg_advisory_lock(7001);', bobSess);
                await new Promise(r => setTimeout(r, 25));

                expect((await query('SELECT pg_cancel_backend(9203);', admin)).rows).toEqual([[true]]);
                await expect(blockedBob).rejects.toMatchObject({ sqlState: '57014' });

                // Same-role cancel is permitted
                const aliceSleep = query('SELECT pg_sleep(5);', aliceSess);
                await new Promise(r => setTimeout(r, 25));
                const aliceOther = createSession('cancel_alice');
                expect((await query('SELECT pg_cancel_backend(9202);', aliceOther)).rows).toEqual([[true]]);
                await expect(aliceSleep).rejects.toMatchObject({ sqlState: '57014' });
                cleanupSession(aliceOther);

                // pg_terminate_backend on a PgWire ProtocolHandler sends FATAL 57P01 and releases advisory locks
                const mockSock = new MockSocket();
                const wireSess = createSession('postgres');
                const handler = new ProtocolHandler(
                    mockSock,
                    (sql, cb, opts) => QueryProxy.execute(sql, wireSess, cb, opts),
                    wireSess
                );
                mockSock.emit('data', buildStartupMessage());
                await new Promise(r => setImmediate(r));
                mockSock.consumeOutput();

                reg.registerSession(9204, {
                    session: wireSess,
                    onTerminate: () => handler.terminateConnection()
                });
                await query('SELECT pg_advisory_lock(7002);', wireSess);
                expect((await query('SELECT pg_try_advisory_lock(7002);', admin)).rows).toEqual([[false]]);

                expect((await query('SELECT pg_terminate_backend(9204);', admin)).rows).toEqual([[true]]);
                const frames = parseBackendMessages(mockSock.consumeOutput());
                const fatalFrame = frames.find(f => f.type === 'E');
                expect(fatalFrame).toBeDefined();
                expect(fatalFrame.fields.S).toBe('FATAL');
                expect(fatalFrame.fields.C).toBe('57P01');
                expect(mockSock.ended).toBe(true);

                // Advisory lock released and PID unregistered after termination
                expect((await query('SELECT pg_try_advisory_lock(7002);', admin)).rows).toEqual([[true]]);
                await query('SELECT pg_advisory_unlock(7002);', admin);
                expect((await query('SELECT pg_terminate_backend(9204);', admin)).rows).toEqual([[false]]);

                // generate_series honors AbortSignal cancellation
                const gsSess = createSession('postgres');
                await query("SET statement_timeout = '30ms';", gsSess);
                await expect(query('SELECT COUNT(*) FROM generate_series(1, 50000000);', gsSess))
                    .rejects.toMatchObject({ sqlState: '57014' });
                cleanupSession(gsSess);
            } finally {
                cleanupSession(aliceSess);
                cleanupSession(bobSess);
                await query('DROP ROLE IF EXISTS cancel_alice;', admin).catch(() => {});
                await query('DROP ROLE IF EXISTS cancel_bob;', admin).catch(() => {});
                cleanupSession(admin);
            }
        });
    });

    describe('ORM pg_catalog & information_schema introspection queries', () => {
        test('supports multi-table ORM schema inspection with int2[] indkey/conkey and pg_catalog helpers', async () => {
            const sess = createSession();
            try {
                await query('CREATE TABLE orm_orgs (id SERIAL PRIMARY KEY, slug VARCHAR(64) NOT NULL, score NUMERIC(8, 2));', sess);
                await query('CREATE UNIQUE INDEX idx_orm_orgs_slug ON orm_orgs (slug);', sess);
                await query('CREATE TABLE orm_members (id INTEGER PRIMARY KEY, org_id INTEGER REFERENCES orm_orgs(id) ON DELETE CASCADE, age INTEGER CHECK (age >= 0));', sess);
                await query('CREATE VIEW orm_active_orgs AS SELECT id, slug FROM orm_orgs;', sess);

                const indexRes = await query(
                    `SELECT ci.relname, i.indkey[1], pg_catalog.pg_get_indexdef(i.indexrelid)
                     FROM pg_catalog.pg_index i
                     JOIN pg_catalog.pg_class ci ON i.indexrelid = ci.oid
                     JOIN pg_catalog.pg_class ct ON i.indrelid = ct.oid
                     WHERE ct.relname = 'orm_orgs' AND ci.relname = 'idx_orm_orgs_slug';`,
                    sess
                );
                expect(indexRes.rows).toEqual([[
                    'idx_orm_orgs_slug',
                    2,
                    'CREATE UNIQUE INDEX idx_orm_orgs_slug ON public.orm_orgs USING btree (slug)'
                ]]);

                const colRes = await query(
                    `SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), pg_catalog.pg_get_expr(d.adbin, d.adrelid)
                     FROM pg_catalog.pg_attribute a
                     JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
                     LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
                     WHERE c.relname = 'orm_orgs'
                     ORDER BY a.attnum;`,
                    sess
                );
                expect(colRes.rows).toEqual([
                    ['id', 'integer', "nextval('public.orm_orgs_id_seq'::regclass)"],
                    ['slug', 'character varying(64)', null],
                    ['score', 'numeric(8,2)', null]
                ]);

                const conRes = await query(
                    `SELECT con.conname, con.contype, con.conkey[1], pg_catalog.pg_get_constraintdef(con.oid)
                     FROM pg_catalog.pg_constraint con
                     JOIN pg_catalog.pg_class c ON con.conrelid = c.oid
                     WHERE c.relname = 'orm_members'
                     ORDER BY con.contype, con.conname;`,
                    sess
                );
                expect(conRes.rows).toEqual([
                    ['orm_members_age_check', 'c', null, 'CHECK ((age >= 0))'],
                    ['orm_members_org_id_fkey', 'f', 2, 'FOREIGN KEY (org_id) REFERENCES orm_orgs(id) ON DELETE CASCADE'],
                    ['orm_members_pkey', 'p', 1, 'PRIMARY KEY (id)']
                ]);

                await query('DROP VIEW orm_active_orgs;', sess);
                await query('DROP TABLE orm_members;', sess);
                await query('DROP TABLE orm_orgs;', sess);
            } finally {
                cleanupSession(sess);
            }
        });
    });
});
