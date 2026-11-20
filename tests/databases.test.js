import fs from 'fs';
import os from 'os';
import path from 'path';
import { EventEmitter } from 'events';
import parseSql from '../parser/index.js';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import ValidationError from '../execution-engine/errors/ValidationError.js';

/**
 * In-memory duplex-like mock socket for testing ProtocolHandler without TCP port binding.
 */
class MockSocket extends EventEmitter {
    constructor() {
        super();
        this.chunks = [];
        this.ended = false;
    }

    write(buf) {
        this.chunks.push(Buffer.isBuffer(buf) ? buf : Buffer.from(buf));
        return true;
    }

    end() {
        this.ended = true;
        this.emit('end');
    }

    consumeOutput() {
        const all = Buffer.concat(this.chunks);
        this.chunks = [];
        return all;
    }
}

/**
 * Build a PgWire StartupMessage (protocol 3.0) with key-value parameters.
 * @param {Object<string, string>} params - Startup key-value pairs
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
 * Build a PgWire frontend message frame.
 * @param {string} type - Message type character
 * @param {Buffer} payload - Frame payload
 * @returns {Buffer}
 */
function buildFrame(type, payload) {
    const header = Buffer.alloc(5);
    header.write(type, 0);
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Build a Simple Query ('Q') message.
 * @param {string} sql - SQL query string
 * @returns {Buffer}
 */
function buildSimpleQuery(sql) {
    return buildFrame('Q', Buffer.from(sql + '\0', 'utf8'));
}

/**
 * Parse backend PgWire messages from a Buffer, including ErrorResponse fields.
 * @param {Buffer} buf - Raw backend output buffer
 * @returns {Array<Object>}
 */
function parseBackendMessages(buf) {
    const messages = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        const end = offset + 1 + length;
        if (end > buf.length) break;
        const payload = buf.subarray(offset + 5, end);

        if (type === 'D') {
            const numCols = payload.readInt16BE(0);
            let p = 2;
            const values = [];
            for (let i = 0; i < numCols; i++) {
                const colLen = payload.readInt32BE(p);
                p += 4;
                if (colLen === -1) {
                    values.push(null);
                } else {
                    values.push(payload.toString('utf8', p, p + colLen));
                    p += colLen;
                }
            }
            messages.push({ type, values });
        } else if (type === 'C') {
            messages.push({ type, tag: payload.toString('utf8', 0, payload.length - 1) });
        } else if (type === 'Z') {
            messages.push({ type, status: String.fromCharCode(payload[0]) });
        } else if (type === 'E') {
            const errorFields = {};
            let pos = 0;
            while (pos < payload.length) {
                const fieldType = String.fromCharCode(payload[pos]);
                if (fieldType === '\0') break;
                pos++;
                const nullPos = payload.indexOf(0, pos);
                errorFields[fieldType] = payload.toString('utf8', pos, nullPos);
                pos = nullPos + 1;
            }
            messages.push({ type, errorFields });
        } else {
            messages.push({ type });
        }
        offset = end;
    }
    return messages;
}

describe('Database Creation, Dropping, Switching, and Introspection', () => {
    let tempDir;
    let shutdown;
    let ProtocolHandler;
    let QueryProxy;

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-db-suite-'));
        process.env.DATA_DIR = tempDir;

        const execMod = await import('../execution-engine/index.js');
        shutdown = execMod.shutdown;

        ({ ProtocolHandler } = await import('../networking/pgwire/ProtocolHandler.js'));
        ({ QueryProxy } = await import('../networking/pgwire/QueryProxy.js'));
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('1. Parser Unit Tests', () => {
        test('parses CREATE DATABASE and CREATE DATABASE IF NOT EXISTS', () => {
            expect(parseSql('CREATE DATABASE mydb;')).toEqual({
                type: 'CREATE_DATABASE_STATEMENT',
                databaseName: 'mydb',
                ifNotExists: false
            });

            expect(parseSql('CREATE DATABASE IF NOT EXISTS MyDb')).toEqual({
                type: 'CREATE_DATABASE_STATEMENT',
                databaseName: 'mydb',
                ifNotExists: true
            });

            expect(() => parseSql('CREATE UNIQUE DATABASE mydb;')).toThrow(/UNIQUE cannot be used with CREATE DATABASE/);
        });

        test('parses DROP DATABASE and DROP DATABASE IF EXISTS', () => {
            expect(parseSql('DROP DATABASE mydb;')).toEqual({
                type: 'DROP_DATABASE_STATEMENT',
                databaseName: 'mydb',
                ifExists: false
            });

            expect(parseSql('DROP DATABASE IF EXISTS MyDb')).toEqual({
                type: 'DROP_DATABASE_STATEMENT',
                databaseName: 'mydb',
                ifExists: true
            });

            expect(() => parseSql('DROP DATABASE IF mydb;')).toThrow(/Expected 'EXISTS' after 'IF'/);
        });

        test('parses USE database and SHOW DATABASES', () => {
            expect(parseSql('USE mydb;')).toEqual({
                type: 'USE_DATABASE_STATEMENT',
                databaseName: 'mydb'
            });

            expect(parseSql('USE Analytics')).toEqual({
                type: 'USE_DATABASE_STATEMENT',
                databaseName: 'analytics'
            });

            expect(parseSql('SHOW DATABASES;')).toEqual({
                type: 'SHOW_STATEMENT',
                target: 'DATABASES'
            });

            expect(parseSql('SHOW databases')).toEqual({
                type: 'SHOW_STATEMENT',
                target: 'DATABASES'
            });
        });

        test('keeps USE and DATABASES usable as regular identifiers', () => {
            const createAst = parseSql('CREATE TABLE databases (use INTEGER);');
            expect(createAst.type).toBe('CREATE_TABLE_EXPRESSION');
            expect(createAst.tableName).toBe('databases');
            expect(createAst.expressions[0].name).toBe('use');

            const selectAst = parseSql('SELECT use FROM databases;');
            expect(selectAst.type).toBe('SELECT_STATEMENT');
            expect(selectAst.columns[0].expression.value).toBe('use');
        });
    });

    describe('2. DatabaseManager Disk Layout, Persistence & Crash Recovery', () => {
        let recoveryDir;

        beforeEach(() => {
            recoveryDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-db-recovery-'));
        });

        afterEach(() => {
            if (recoveryDir && fs.existsSync(recoveryDir)) {
                fs.rmSync(recoveryDir, { recursive: true, force: true });
            }
        });

        test('manages isolated database directories on disk and enforces SQLSTATE guard rails', async () => {
            const mgr = new DatabaseManager(recoveryDir);
            await mgr.open();

            await mgr.createDatabase('alpha');
            const alphaDir = path.join(recoveryDir, 'databases', 'alpha');
            expect(fs.existsSync(path.join(alphaDir, 'MANIFEST'))).toBe(true);

            // Idempotent IF NOT EXISTS vs duplicate 42P04
            await mgr.createDatabase('alpha', true);
            await expect(mgr.createDatabase('alpha')).rejects.toMatchObject({ sqlState: '42P04' });

            // System and currently open DB drop guard rails (55006)
            await expect(mgr.dropDatabase(DEFAULT_DATABASE)).rejects.toMatchObject({ sqlState: '55006' });
            await expect(mgr.dropDatabase('alpha', false, 'alpha')).rejects.toMatchObject({ sqlState: '55006' });

            // Drop deletes the directory; missing DB emits 3D000 unless IF EXISTS
            expect(await mgr.dropDatabase('alpha', false, DEFAULT_DATABASE)).toBe(true);
            expect(fs.existsSync(alphaDir)).toBe(false);
            expect(await mgr.dropDatabase('alpha', true, DEFAULT_DATABASE)).toBe(false);
            await expect(mgr.dropDatabase('alpha')).rejects.toMatchObject({ sqlState: '3D000' });

            await mgr.closeAll();
        });

        test('persists databases, schemas, tables, and rows across closeAll() and reopen', async () => {
            const mgr1 = new DatabaseManager(recoveryDir);
            await mgr1.open();

            const dbCtx = await mgr1.createDatabase('billing');
            await dbCtx.catalog.createTable('public', 'invoices', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'amount', dataType: 'INTEGER' }
            ]);
            await dbCtx.unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: 'row:public.invoices:i:1', value: [1, 500] }]]
            ]));

            await mgr1.closeAll();

            const mgr2 = new DatabaseManager(recoveryDir);
            await mgr2.open();
            expect(mgr2.listDatabases()).toEqual(['billing', 'relational']);

            const reopened = mgr2.getDatabase('billing');
            expect(reopened).not.toBeNull();
            expect(reopened.catalog.resolveTable('public', 'invoices')).not.toBeNull();
            expect(await reopened.lsm.get('row:public.invoices:i:1')).toEqual([1, 500]);

            await mgr2.closeAll();
        });

        test('cleans up orphaned directories from incomplete BEGIN_CREATE_DATABASE and BEGIN_DROP_DATABASE on open', async () => {
            const mgr1 = new DatabaseManager(recoveryDir);
            await mgr1.open();
            await mgr1.createDatabase('surviving');
            await mgr1.closeAll();

            // Simulate crash mid-CREATE (orphan dir + BEGIN_CREATE_DATABASE) and mid-DROP (dir + BEGIN_DROP_DATABASE)
            const orphanCreateDir = path.join(recoveryDir, 'databases', 'partial_create');
            fs.mkdirSync(orphanCreateDir, { recursive: true });
            fs.writeFileSync(path.join(orphanCreateDir, 'stale.txt'), 'orphan');

            const orphanDropDir = path.join(recoveryDir, 'databases', 'partial_drop');
            fs.mkdirSync(orphanDropDir, { recursive: true });
            fs.writeFileSync(path.join(orphanDropDir, 'stale.txt'), 'dropme');

            const manifestPath = path.join(recoveryDir, 'DATABASES_MANIFEST');
            fs.appendFileSync(
                manifestPath,
                [
                    JSON.stringify({ type: 'BEGIN_CREATE_DATABASE', name: 'partial_create' }),
                    JSON.stringify({ type: 'CREATE_DATABASE', name: 'partial_drop' }),
                    JSON.stringify({ type: 'BEGIN_DROP_DATABASE', name: 'partial_drop' })
                ].join('\n') + '\n'
            );

            const mgr2 = new DatabaseManager(recoveryDir);
            await mgr2.open();

            expect(mgr2.listDatabases()).toEqual(['relational', 'surviving']);
            expect(fs.existsSync(orphanCreateDir)).toBe(false);
            expect(fs.existsSync(orphanDropDir)).toBe(false);

            await mgr2.closeAll();
        });

        test('validates database names against invalid syntax and path traversal', () => {
            const mgr = new DatabaseManager(recoveryDir);
            expect(() => mgr.validateDatabaseName('')).toThrow(ValidationError);
            expect(() => mgr.validateDatabaseName('a'.repeat(64))).toThrow(ValidationError);
            expect(() => mgr.validateDatabaseName('rel_sys')).toThrow(ValidationError);
            expect(() => mgr.validateDatabaseName('../escape')).toThrow(ValidationError);
            expect(() => mgr.validateDatabaseName('bad-name')).toThrow(ValidationError);
            expect(() => mgr.validateDatabaseName('valid_db_1')).not.toThrow();
            expect(DEFAULT_DATABASE).toBe('relational');
        });
    });

    describe('3. PgWire StartupMessage, \\c Switching, Command Tags, and SQLSTATEs', () => {
        function createConnection(startupDatabase = 'relational') {
            const socket = new MockSocket();
            const session = { transaction: null };
            new ProtocolHandler(
                socket,
                (query, cb) => QueryProxy.execute(query, session, cb),
                session
            );
            socket.emit('data', buildStartupMessage({ user: 'postgres', database: startupDatabase }));
            socket.consumeOutput();
            return { socket, session };
        }

        function sendAndCollect(socket, frameBuf) {
            return new Promise((resolve, reject) => {
                const origWrite = socket.write.bind(socket);
                const timer = setTimeout(() => {
                    socket.write = origWrite;
                    reject(new Error('Timed out waiting for ReadyForQuery'));
                }, 5000);

                socket.write = (buf) => {
                    const ok = origWrite(buf);
                    const all = Buffer.concat(socket.chunks);
                    const msgs = parseBackendMessages(all);
                    if (msgs.some(m => m.type === 'Z')) {
                        clearTimeout(timer);
                        socket.write = origWrite;
                        socket.consumeOutput();
                        resolve(msgs);
                    }
                    return ok;
                };

                socket.emit('data', frameBuf);
            });
        }

        test('returns command tags for CREATE DATABASE, USE, and DROP DATABASE', async () => {
            const { socket } = createConnection();

            const createMsgs = await sendAndCollect(socket, buildSimpleQuery('CREATE DATABASE app_db;'));
            expect(createMsgs.find(m => m.type === 'C').tag).toBe('CREATE DATABASE');

            const useMsgs = await sendAndCollect(socket, buildSimpleQuery('USE app_db;'));
            expect(useMsgs.find(m => m.type === 'C').tag).toBe('USE');

            await sendAndCollect(socket, buildSimpleQuery('USE relational;'));
            const dropMsgs = await sendAndCollect(socket, buildSimpleQuery('DROP DATABASE app_db;'));
            expect(dropMsgs.find(m => m.type === 'C').tag).toBe('DROP DATABASE');
        });

        test('selects existing StartupMessage database, defaults omitted database, and rejects unknown database with FATAL 3D000', async () => {
            const admin = createConnection();
            await sendAndCollect(admin.socket, buildSimpleQuery('CREATE DATABASE tenant_pg;'));

            const connKnown = createConnection('tenant_pg');
            expect(connKnown.session.currentDatabase).toBe('tenant_pg');
            const curKnown = await sendAndCollect(connKnown.socket, buildSimpleQuery('SELECT current_database();'));
            expect(curKnown.find(m => m.type === 'D').values).toEqual(['tenant_pg']);

            // Omitted database defaults to 'relational' when user does not match an existing DB
            const omittedSocket = new MockSocket();
            const omittedSession = { transaction: null };
            new ProtocolHandler(
                omittedSocket,
                (query, cb) => QueryProxy.execute(query, omittedSession, cb),
                omittedSession
            );
            omittedSocket.emit('data', buildStartupMessage({ user: 'postgres' }));
            const omittedMsgs = parseBackendMessages(omittedSocket.consumeOutput());
            expect(omittedMsgs.some(m => m.type === 'Z')).toBe(true);
            expect(omittedSession.currentDatabase).toBe('relational');

            // Unknown startup database is rejected with FATAL 3D000 and closes the connection
            const unknownSocket = new MockSocket();
            const unknownSession = { transaction: null };
            new ProtocolHandler(
                unknownSocket,
                (query, cb) => QueryProxy.execute(query, unknownSession, cb),
                unknownSession
            );
            unknownSocket.emit('data', buildStartupMessage({ user: 'postgres', database: 'nonexistent_legacy_db' }));
            const unknownMsgs = parseBackendMessages(unknownSocket.consumeOutput());
            const errMsg = unknownMsgs.find(m => m.type === 'E');
            expect(errMsg).toBeDefined();
            expect(errMsg.errorFields.S).toBe('FATAL');
            expect(errMsg.errorFields.C).toBe('3D000');
            expect(errMsg.errorFields.M).toBe('database "nonexistent_legacy_db" does not exist');
            expect(unknownMsgs.some(m => m.type === 'Z')).toBe(false);
            expect(unknownSocket.ended).toBe(true);

            await sendAndCollect(admin.socket, buildSimpleQuery('DROP DATABASE tenant_pg;'));
        });

        test('supports \\c and \\connect switching, resets search_path, and rejects invalid/in-tx switches', async () => {
            const { socket, session } = createConnection();
            await sendAndCollect(socket, buildSimpleQuery('CREATE DATABASE switch_db;'));

            // Configure custom schema and search_path in relational
            await sendAndCollect(socket, buildSimpleQuery('CREATE SCHEMA custom_s;'));
            await sendAndCollect(socket, buildSimpleQuery('SET search_path TO custom_s, public;'));
            expect(session.searchPath).toEqual(['custom_s', 'public']);

            // \c switch_db updates currentDatabase and resets search_path
            const cMsgs = await sendAndCollect(socket, buildSimpleQuery('\\c switch_db'));
            expect(cMsgs.find(m => m.type === 'D').values).toEqual(['switch_db']);
            expect(session.currentDatabase).toBe('switch_db');
            expect(session.searchPath).toEqual(['public']);
            const curAfterC = await sendAndCollect(socket, buildSimpleQuery('SELECT current_database();'));
            expect(curAfterC.find(m => m.type === 'D').values).toEqual(['switch_db']);

            // \c missing_db returns SQLSTATE 3D000
            const missingMsgs = await sendAndCollect(socket, buildSimpleQuery('\\c missing_db'));
            expect(missingMsgs.find(m => m.type === 'E').errorFields.C).toBe('3D000');

            // \connect inside a transaction returns SQLSTATE 25001 and marks transaction failed ('E')
            await sendAndCollect(socket, buildSimpleQuery('BEGIN;'));
            const txMsgs = await sendAndCollect(socket, buildSimpleQuery('\\connect relational'));
            expect(txMsgs.find(m => m.type === 'E').errorFields.C).toBe('25001');
            expect(txMsgs.find(m => m.type === 'Z').status).toBe('E');
            await sendAndCollect(socket, buildSimpleQuery('ROLLBACK;'));

            // Switch back via \connect and clean up
            const backMsgs = await sendAndCollect(socket, buildSimpleQuery('\\connect relational'));
            expect(backMsgs.find(m => m.type === 'D').values).toEqual(['relational']);
            await sendAndCollect(socket, buildSimpleQuery('DROP SCHEMA custom_s;'));
            await sendAndCollect(socket, buildSimpleQuery('DROP DATABASE switch_db;'));
        });

        test('emits PostgreSQL SQLSTATE codes (42P04, 3D000, 55006, 25001) over PgWire', async () => {
            const { socket } = createConnection();

            await sendAndCollect(socket, buildSimpleQuery('CREATE DATABASE wire_err_db;'));

            const dup = await sendAndCollect(socket, buildSimpleQuery('CREATE DATABASE wire_err_db;'));
            expect(dup.find(m => m.type === 'E').errorFields.C).toBe('42P04');

            const missingUse = await sendAndCollect(socket, buildSimpleQuery('USE missing_wire_db;'));
            expect(missingUse.find(m => m.type === 'E').errorFields.C).toBe('3D000');

            const dropSys = await sendAndCollect(socket, buildSimpleQuery('DROP DATABASE relational;'));
            expect(dropSys.find(m => m.type === 'E').errorFields.C).toBe('55006');

            await sendAndCollect(socket, buildSimpleQuery('BEGIN;'));
            const txCreate = await sendAndCollect(socket, buildSimpleQuery('CREATE DATABASE tx_wire_bad;'));
            expect(txCreate.find(m => m.type === 'E').errorFields.C).toBe('25001');
            expect(txCreate.find(m => m.type === 'Z').status).toBe('E');
            await sendAndCollect(socket, buildSimpleQuery('ROLLBACK;'));

            await sendAndCollect(socket, buildSimpleQuery('DROP DATABASE wire_err_db;'));
        });
    });
});
