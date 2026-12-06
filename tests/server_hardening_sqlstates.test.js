import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { EventEmitter } from 'node:events';
import { parseSocketTimeoutMs, isLegacyTcpEnabled } from '../index.js';
import parseSql from '../parser/index.js';
import { Authenticator } from '../networking/pgwire/Authenticator.js';
import ValidationError from '../execution-engine/errors/ValidationError.js';
import DivisionByZeroError from '../execution-engine/errors/DivisionByZeroError.js';

/**
 * In-memory mock socket for testing ProtocolHandler without binding TCP ports.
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
 * Builds a PostgreSQL v3 StartupMessage frame.
 * @param {Object<string, string>} params - Startup key-value pairs
 * @returns {Buffer}
 */
function buildStartupMessage(params) {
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
 * Builds a PgWire PasswordMessage ('p') frame.
 * @param {string} hash - Computed MD5 password hash
 * @returns {Buffer}
 */
function buildPasswordMessage(hash) {
    const payload = Buffer.from(hash + '\0', 'utf8');
    const header = Buffer.alloc(5);
    header.write('p', 0);
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Computes PostgreSQL MD5 authentication hash ("md5" + md5(md5(password + user) + salt)).
 * @param {string} user - Username
 * @param {string} password - Plaintext password
 * @param {Buffer} salt - 4-byte salt from server challenge
 * @returns {string}
 */
function computeMD5Hash(user, password, salt) {
    const inner = crypto.createHash('md5').update(password + user).digest('hex');
    return 'md5' + crypto.createHash('md5').update(Buffer.concat([Buffer.from(inner, 'utf8'), salt])).digest('hex');
}

/**
 * Parses backend PgWire frames from a raw output Buffer.
 * @param {Buffer} buf - Raw backend bytes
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

        if (type === 'R') {
            const authType = payload.readUInt32BE(0);
            const salt = authType === 5 && payload.length >= 8 ? payload.subarray(4, 8) : null;
            messages.push({ type, authType, salt });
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

describe('1. Server Configuration Hardening (SOCKET_TIMEOUT_MS & Legacy TCP Gate)', () => {
    test('parseSocketTimeoutMs defaults to 0 when unset or blank and parses valid non-negative integers', () => {
        expect(parseSocketTimeoutMs(undefined)).toBe(0);
        expect(parseSocketTimeoutMs(null)).toBe(0);
        expect(parseSocketTimeoutMs('')).toBe(0);
        expect(parseSocketTimeoutMs('   ')).toBe(0);
        expect(parseSocketTimeoutMs('0')).toBe(0);
        expect(parseSocketTimeoutMs(0)).toBe(0);
        expect(parseSocketTimeoutMs('30000')).toBe(30000);
        expect(parseSocketTimeoutMs(' 60000 ')).toBe(60000);
        expect(parseSocketTimeoutMs(15000)).toBe(15000);
        expect(parseSocketTimeoutMs(undefined, 5000)).toBe(5000);
    });

    test('parseSocketTimeoutMs throws clear startup error for negative, fractional, overflow, or non-numeric values', () => {
        expect(() => parseSocketTimeoutMs('-1')).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs(-100)).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs('abc')).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs('30s')).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs('12.5')).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs(12.5)).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs(NaN)).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs(Infinity)).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs('2147483648')).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => parseSocketTimeoutMs(true)).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
    });

    test('isLegacyTcpEnabled is false by default and only enabled via ENABLE_LEGACY_TCP=true or NODE_ENV=development', () => {
        expect(isLegacyTcpEnabled({})).toBe(false);
        expect(isLegacyTcpEnabled({ NODE_ENV: 'production' })).toBe(false);
        expect(isLegacyTcpEnabled({ ENABLE_LEGACY_TCP: 'false' })).toBe(false);
        expect(isLegacyTcpEnabled({ ENABLE_LEGACY_TCP: '1' })).toBe(false);
        expect(isLegacyTcpEnabled({ ENABLE_LEGACY_TCP: 'true' })).toBe(true);
        expect(isLegacyTcpEnabled({ NODE_ENV: 'development' })).toBe(true);
    });
});

describe('2. SET SESSION CHARACTERISTICS Parser Unit Tests', () => {
    test('parses all four isolation levels case-insensitively with optional semicolon', () => {
        const cases = [
            ['SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;', 'read uncommitted'],
            ['SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED', 'read committed'],
            ['SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ;', 'repeatable read'],
            ['SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE', 'serializable'],
            ['set session characteristics as transaction isolation level Repeatable Read;', 'repeatable read']
        ];
        for (const [sql, expectedValue] of cases) {
            expect(parseSql(sql)).toEqual({
                type: 'SET_STATEMENT',
                variable: 'default_transaction_isolation',
                value: expectedValue,
                isDefault: false,
                scope: 'SESSION'
            });
        }
    });

    test('rejects malformed SET SESSION CHARACTERISTICS syntax', () => {
        expect(() => parseSql('SET SESSION CHARACTERISTICS TRANSACTION ISOLATION LEVEL SERIALIZABLE;')).toThrow(/Expected AS/);
        expect(() => parseSql('SET SESSION CHARACTERISTICS AS ISOLATION LEVEL SERIALIZABLE;')).toThrow(/Expected TRANSACTION/);
        expect(() => parseSql('SET SESSION CHARACTERISTICS AS TRANSACTION LEVEL SERIALIZABLE;')).toThrow(/Expected ISOLATION/);
        expect(() => parseSql('SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION SERIALIZABLE;')).toThrow(/Expected LEVEL/);
        expect(() => parseSql('SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL;')).toThrow(/Expected value/);
    });
});

describe('3. PgWireServer Defaults, Startup 3D000 Validation, SQLSTATEs, and Session Characteristics (In-Process)', () => {
    let tempDir;
    let PgWireServer;
    let ProtocolHandler;
    let QueryProxy;
    let classifySqlState;
    let shutdown;

    function execProxy(sql, session) {
        return new Promise((resolve, reject) => {
            QueryProxy.execute(sql, session, (err, res) => (err ? reject(err) : resolve(res)));
        });
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-pr1-'));
        process.env.DATA_DIR = tempDir;

        ({ PgWireServer } = await import('../networking/pgwire/PgWireServer.js'));
        ({ ProtocolHandler } = await import('../networking/pgwire/ProtocolHandler.js'));
        ({ QueryProxy, classifySqlState } = await import('../networking/pgwire/QueryProxy.js'));
        ({ shutdown } = await import('../execution-engine/index.js'));
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    test('PgWireServer defaults socketTimeoutMs to 0 and rejects invalid string/negative timeouts', () => {
        const srvDefault = new PgWireServer(5432, '127.0.0.1');
        expect(srvDefault.socketTimeoutMs).toBe(0);

        const srvNumericStr = new PgWireServer(5432, '127.0.0.1', '45000');
        expect(srvNumericStr.socketTimeoutMs).toBe(45000);

        expect(() => new PgWireServer(5432, '127.0.0.1', '-5')).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
        expect(() => new PgWireServer(5432, '127.0.0.1', 'notanumber')).toThrow(/Invalid SOCKET_TIMEOUT_MS/);
    });

    test('ProtocolHandler rejects unknown database with FATAL 3D000 in both trust and MD5 modes and defaults omitted DB', async () => {
        const adminSession = { transaction: null };
        await execProxy('CREATE DATABASE alice;', adminSession);

        // Trust mode: unknown DB -> FATAL 3D000 and socket.end()
        const trustUnknownSocket = new MockSocket();
        const trustUnknownSession = { transaction: null };
        new ProtocolHandler(trustUnknownSocket, (q, cb) => QueryProxy.execute(q, trustUnknownSession, cb), trustUnknownSession);
        trustUnknownSocket.emit('data', buildStartupMessage({ user: 'postgres', database: 'ghost_db' }));
        const trustUnknownMsgs = parseBackendMessages(trustUnknownSocket.consumeOutput());
        expect(trustUnknownMsgs).toHaveLength(1);
        expect(trustUnknownMsgs[0].type).toBe('E');
        expect(trustUnknownMsgs[0].errorFields).toEqual({
            S: 'FATAL',
            V: 'FATAL',
            C: '3D000',
            M: 'database "ghost_db" does not exist'
        });
        expect(trustUnknownSocket.ended).toBe(true);

        // Trust mode: omitted database matches existing user DB ('alice')
        const userMatchSocket = new MockSocket();
        const userMatchSession = { transaction: null };
        new ProtocolHandler(userMatchSocket, (q, cb) => QueryProxy.execute(q, userMatchSession, cb), userMatchSession);
        userMatchSocket.emit('data', buildStartupMessage({ user: 'alice' }));
        const userMatchMsgs = parseBackendMessages(userMatchSocket.consumeOutput());
        expect(userMatchMsgs.some(m => m.type === 'Z')).toBe(true);
        expect(userMatchSession.currentDatabase).toBe('alice');
        expect(userMatchSocket.ended).toBe(false);

        // Trust mode: empty database with non-matching user defaults to 'relational'
        const emptyDbSocket = new MockSocket();
        const emptyDbSession = { transaction: null };
        new ProtocolHandler(emptyDbSocket, (q, cb) => QueryProxy.execute(q, emptyDbSession, cb), emptyDbSession);
        emptyDbSocket.emit('data', buildStartupMessage({ user: 'nobody', database: '' }));
        const emptyDbMsgs = parseBackendMessages(emptyDbSocket.consumeOutput());
        expect(emptyDbMsgs.some(m => m.type === 'Z')).toBe(true);
        expect(emptyDbSession.currentDatabase).toBe('relational');

        // MD5 mode: valid credentials + unknown DB -> MD5 challenge, then FATAL 3D000 and socket.end()
        const auth = new Authenticator('admin', 'secret');
        const md5UnknownSocket = new MockSocket();
        const md5UnknownSession = { transaction: null };
        new ProtocolHandler(md5UnknownSocket, (q, cb) => QueryProxy.execute(q, md5UnknownSession, cb), md5UnknownSession, auth);
        md5UnknownSocket.emit('data', buildStartupMessage({ user: 'admin', database: 'ghost_db' }));
        const challengeMsgs = parseBackendMessages(md5UnknownSocket.consumeOutput());
        expect(challengeMsgs[0].type).toBe('R');
        expect(challengeMsgs[0].authType).toBe(5);
        const hash = computeMD5Hash('admin', 'secret', challengeMsgs[0].salt);
        md5UnknownSocket.emit('data', buildPasswordMessage(hash));
        const postAuthMsgs = parseBackendMessages(md5UnknownSocket.consumeOutput());
        expect(postAuthMsgs).toHaveLength(1);
        expect(postAuthMsgs[0].type).toBe('E');
        expect(postAuthMsgs[0].errorFields.S).toBe('FATAL');
        expect(postAuthMsgs[0].errorFields.C).toBe('3D000');
        expect(postAuthMsgs[0].errorFields.M).toBe('database "ghost_db" does not exist');
        expect(md5UnknownSocket.ended).toBe(true);

        // MD5 mode: wrong password + unknown DB still returns 28P01 (do not leak DB existence before auth)
        const md5BadPassSocket = new MockSocket();
        const md5BadPassSession = { transaction: null };
        new ProtocolHandler(md5BadPassSocket, (q, cb) => QueryProxy.execute(q, md5BadPassSession, cb), md5BadPassSession, auth);
        md5BadPassSocket.emit('data', buildStartupMessage({ user: 'admin', database: 'ghost_db' }));
        const badPassChallenge = parseBackendMessages(md5BadPassSocket.consumeOutput())[0];
        md5BadPassSocket.emit('data', buildPasswordMessage(computeMD5Hash('admin', 'wrong', badPassChallenge.salt)));
        const badPassResp = parseBackendMessages(md5BadPassSocket.consumeOutput());
        expect(badPassResp[0].errorFields.C).toBe('28P01');
        expect(md5BadPassSocket.ended).toBe(true);

        await execProxy('DROP DATABASE alice;', adminSession);
    });

    test('classifySqlState maps explicit codes, parser errors, and fallback patterns accurately', () => {
        expect(classifySqlState(new ValidationError('explicit', '40001'))).toBe('40001');
        expect(classifySqlState(new DivisionByZeroError('Division by zero'))).toBe('22012');
        expect(classifySqlState(new Error('Serialization Error: Concurrent update detected'))).toBe('40001');
        expect(classifySqlState(new Error('Cannot create unique index: duplicate values found'))).toBe('23505');
        expect(classifySqlState(new Error('Column foo does not exist in table bar'))).toBe('42703');
        expect(classifySqlState(new Error('Parser error: unexpected token'))).toBe('42601');
        expect(classifySqlState(new ValidationError('unclassified semantic error'))).toBe('42000');
        expect(classifySqlState(new Error('unexpected IO failure'))).toBe('XX000');
    });

    test('QueryProxy emits accurate PostgreSQL SQLSTATE codes across all error categories', async () => {
        const s1 = { transaction: null };
        const s2 = { transaction: null };

        // Parser / lexer syntax error -> 42601
        await expect(execProxy('NOT VALID SQL AT ALL;', s1)).rejects.toMatchObject({ code: '42601' });
        await expect(execProxy("SELECT 'unterminated", s1)).rejects.toMatchObject({ code: '42601' });

        // Division by zero -> 22012
        await expect(execProxy('SELECT 1 / 0;', s1)).rejects.toMatchObject({ code: '22012' });

        // Undefined / duplicate schema -> 3F000 / 42P06
        await expect(execProxy('DROP SCHEMA no_such_schema;', s1)).rejects.toMatchObject({ code: '3F000' });
        await execProxy('CREATE SCHEMA sqlstate_s;', s1);
        await expect(execProxy('CREATE SCHEMA sqlstate_s;', s1)).rejects.toMatchObject({ code: '42P06' });
        await expect(execProxy('CREATE TABLE no_such_schema.t (id INTEGER);', s1)).rejects.toMatchObject({ code: '3F000' });

        // Undefined / duplicate table -> 42P01 / 42P07
        await expect(execProxy('SELECT * FROM missing_tbl;', s1)).rejects.toMatchObject({ code: '42P01' });
        await expect(execProxy('DROP TABLE missing_tbl;', s1)).rejects.toMatchObject({ code: '42P01' });
        await execProxy('CREATE TABLE st_users (id INTEGER PRIMARY KEY, email TEXT NOT NULL, age INTEGER);', s1);
        await expect(execProxy('CREATE TABLE st_users (id INTEGER);', s1)).rejects.toMatchObject({ code: '42P07' });

        // Duplicate / undefined index -> 42P07 / 42704
        await execProxy('CREATE UNIQUE INDEX idx_st_email ON st_users (email);', s1);
        await expect(execProxy('CREATE INDEX idx_st_email ON st_users (age);', s1)).rejects.toMatchObject({ code: '42P07' });
        await expect(execProxy('DROP INDEX missing_idx;', s1)).rejects.toMatchObject({ code: '42704' });

        // Duplicate PK and duplicate unique index -> 23505
        await execProxy("INSERT INTO st_users VALUES (1, 'a@x.com', 20);", s1);
        await expect(execProxy("INSERT INTO st_users VALUES (1, 'b@x.com', 25);", s1)).rejects.toMatchObject({ code: '23505' });
        await expect(execProxy("INSERT INTO st_users VALUES (2, 'a@x.com', 25);", s1)).rejects.toMatchObject({ code: '23505' });

        // Duplicate key on UPDATE -> 23505
        await execProxy("INSERT INTO st_users VALUES (2, 'b@x.com', 30);", s1);
        await expect(execProxy("UPDATE st_users SET email = 'a@x.com' WHERE id = 2;", s1)).rejects.toMatchObject({ code: '23505' });
        await expect(execProxy('UPDATE st_users SET id = 1 WHERE id = 2;', s1)).rejects.toMatchObject({ code: '23505' });

        // NOT NULL violations on INSERT and UPDATE -> 23502
        await expect(execProxy('INSERT INTO st_users VALUES (3, NULL, 40);', s1)).rejects.toMatchObject({ code: '23502' });
        await expect(execProxy('INSERT INTO st_users (id, age) VALUES (3, 40);', s1)).rejects.toMatchObject({ code: '23502' });
        await expect(execProxy('UPDATE st_users SET email = NULL WHERE id = 1;', s1)).rejects.toMatchObject({ code: '23502' });

        // Undefined column -> 42703
        await expect(execProxy('SELECT bogus_col FROM st_users;', s1)).rejects.toMatchObject({ code: '42703' });
        await expect(execProxy('INSERT INTO st_users (id, bogus_col) VALUES (3, 1);', s1)).rejects.toMatchObject({ code: '42703' });
        await expect(execProxy('UPDATE st_users SET bogus_col = 1 WHERE id = 1;', s1)).rejects.toMatchObject({ code: '42703' });

        // Ambiguous column -> 42702
        await execProxy('CREATE TABLE st_orders (id INTEGER PRIMARY KEY, user_id INTEGER);', s1);
        await expect(
            execProxy('SELECT id FROM st_users INNER JOIN st_orders ON st_users.id = st_orders.user_id;', s1)
        ).rejects.toMatchObject({ code: '42702' });

        // Invalid / duplicate database -> 3D000 / 42P04
        await expect(execProxy('USE no_such_db;', s1)).rejects.toMatchObject({ code: '3D000' });
        await execProxy('CREATE DATABASE st_dup_db;', s1);
        await expect(execProxy('CREATE DATABASE st_dup_db;', s1)).rejects.toMatchObject({ code: '42P04' });
        await execProxy('DROP DATABASE st_dup_db;', s1);

        // GUC errors: undefined parameter -> 42704, invalid value -> 22023
        await expect(execProxy('SHOW nonexistent_guc_var;', s1)).rejects.toMatchObject({ code: '42704' });
        await expect(execProxy('SET nonexistent_guc_var = 1;', s1)).rejects.toMatchObject({ code: '42704' });
        await expect(execProxy('SET statement_timeout = -5;', s1)).rejects.toMatchObject({ code: '22023' });

        // Serialization / first-updater-wins conflict on concurrent UPDATE under REPEATABLE READ -> 40001
        await execProxy('BEGIN;', s1);
        await execProxy('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s1);
        await execProxy('SELECT age FROM st_users WHERE id = 1;', s1);
        await execProxy('UPDATE st_users SET age = 55 WHERE id = 1;', s2);
        await expect(execProxy('UPDATE st_users SET age = 99 WHERE id = 1;', s1)).rejects.toMatchObject({ code: '40001' });
        await execProxy('ROLLBACK;', s1);

        // Serialization / first-updater-wins conflict on concurrent DELETE under REPEATABLE READ -> 40001
        await execProxy('BEGIN;', s1);
        await execProxy('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s1);
        await execProxy('SELECT age FROM st_users WHERE id = 2;', s1);
        await execProxy('UPDATE st_users SET age = 77 WHERE id = 2;', s2);
        await expect(execProxy('DELETE FROM st_users WHERE id = 2;', s1)).rejects.toMatchObject({ code: '40001' });
        await execProxy('ROLLBACK;', s1);

        // Non-transactional command inside transaction -> 25001, followed by aborted transaction -> 25P02
        await execProxy('BEGIN;', s1);
        await expect(execProxy('CHECKPOINT;', s1)).rejects.toMatchObject({ code: '25001' });
        await expect(execProxy('SELECT 1;', s1)).rejects.toMatchObject({ code: '25P02' });
        await execProxy('ROLLBACK;', s1);

        // Cleanup
        await execProxy('DROP TABLE st_orders;', s1);
        await execProxy('DROP TABLE st_users;', s1);
        await execProxy('DROP SCHEMA sqlstate_s;', s1);
    });

    test('SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL executes end-to-end with PostgreSQL semantics', async () => {
        const session = { transaction: null };

        for (const [sqlLevel, expected] of [
            ['READ UNCOMMITTED', 'read uncommitted'],
            ['READ COMMITTED', 'read committed'],
            ['REPEATABLE READ', 'repeatable read'],
            ['SERIALIZABLE', 'serializable']
        ]) {
            const setRes = await execProxy(
                `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL ${sqlLevel};`,
                session
            );
            expect(setRes).toEqual({ status: 'ok', command: 'SET' });

            const showDefault = await execProxy('SHOW default_transaction_isolation;', session);
            expect(showDefault.rows).toEqual([[expected]]);

            const showCurrent = await execProxy('SHOW TRANSACTION ISOLATION LEVEL;', session);
            expect(showCurrent.rows).toEqual([[expected]]);
        }

        // Invalid level emits SQLSTATE 22023
        await expect(
            execProxy('SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SNAPSHOT;', session)
        ).rejects.toMatchObject({ code: '22023' });

        // Inside a transaction, updates default_transaction_isolation without mutating active transaction_isolation
        await execProxy('SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ;', session);
        await execProxy('BEGIN;', session);
        await execProxy('SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE;', session);
        expect((await execProxy('SHOW TRANSACTION ISOLATION LEVEL;', session)).rows).toEqual([['repeatable read']]);
        expect((await execProxy('SHOW default_transaction_isolation;', session)).rows).toEqual([['serializable']]);
        await execProxy('COMMIT;', session);
        expect((await execProxy('SHOW TRANSACTION ISOLATION LEVEL;', session)).rows).toEqual([['serializable']]);
    });
});
