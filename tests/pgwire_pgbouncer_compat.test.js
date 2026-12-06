import net from 'node:net';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { MessageBuilder } from '../networking/pgwire/MessageBuilder.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Builds a PostgreSQL v3 StartupMessage frame.
 * @param {Object<string, string>} [params]
 * @returns {Buffer}
 */
function buildStartupMessage(params = { user: 'postgres', database: 'relational' }) {
    const parts = [];
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from([0]));
    const body = Buffer.concat(parts);
    const header = Buffer.alloc(8);
    header.writeUInt32BE(8 + body.length, 0);
    header.writeUInt32BE(196608, 4);
    return Buffer.concat([header, body]);
}

/**
 * Builds an 8-byte PostgreSQL negotiation request frame (GSSENCRequest=80877104, SSLRequest=80877103).
 * @param {number} code
 * @returns {Buffer}
 */
function buildNegotiationRequest(code) {
    const buf = Buffer.alloc(8);
    buf.writeUInt32BE(8, 0);
    buf.writeUInt32BE(code, 4);
    return buf;
}

/**
 * Builds a Simple Query ('Q') wire frame.
 * @param {string} sql
 * @returns {Buffer}
 */
function buildSimpleQuery(sql) {
    const strBuf = Buffer.from(`${sql}\0`, 'utf8');
    const frame = Buffer.alloc(5 + strBuf.length);
    frame.write('Q', 0, 1, 'ascii');
    frame.writeUInt32BE(4 + strBuf.length, 1);
    strBuf.copy(frame, 5);
    return frame;
}

/**
 * Builds an Extended Query Parse ('P') wire frame.
 * @param {string} stmtName
 * @param {string} sql
 * @param {number[]} [paramOids=[]]
 * @returns {Buffer}
 */
function buildParse(stmtName, sql, paramOids = []) {
    const nameBuf = Buffer.from(`${stmtName}\0`, 'utf8');
    const sqlBuf = Buffer.from(`${sql}\0`, 'utf8');
    const countBuf = Buffer.alloc(2 + paramOids.length * 4);
    countBuf.writeUInt16BE(paramOids.length, 0);
    paramOids.forEach((oid, idx) => countBuf.writeUInt32BE(oid, 2 + idx * 4));
    const payload = Buffer.concat([nameBuf, sqlBuf, countBuf]);
    const header = Buffer.alloc(5);
    header.write('P', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Builds an Extended Query Bind ('B') wire frame.
 * @param {string} portalName
 * @param {string} stmtName
 * @param {Array<string|Buffer|null>} [params=[]]
 * @param {number[]} [paramFormatCodes=[]]
 * @param {number[]} [resultFormatCodes=[]]
 * @returns {Buffer}
 */
function buildBind(portalName, stmtName, params = [], paramFormatCodes = [], resultFormatCodes = []) {
    const parts = [
        Buffer.from(`${portalName}\0`, 'utf8'),
        Buffer.from(`${stmtName}\0`, 'utf8')
    ];

    const fmtBuf = Buffer.alloc(2 + paramFormatCodes.length * 2);
    fmtBuf.writeInt16BE(paramFormatCodes.length, 0);
    paramFormatCodes.forEach((fc, idx) => fmtBuf.writeInt16BE(fc, 2 + idx * 2));
    parts.push(fmtBuf);

    const cntBuf = Buffer.alloc(2);
    cntBuf.writeInt16BE(params.length, 0);
    parts.push(cntBuf);

    for (const p of params) {
        if (p === null || p === undefined) {
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeInt32BE(-1, 0);
            parts.push(lenBuf);
        } else {
            const valBuf = Buffer.isBuffer(p) ? p : Buffer.from(String(p), 'utf8');
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeInt32BE(valBuf.length, 0);
            parts.push(lenBuf, valBuf);
        }
    }

    const resFmtBuf = Buffer.alloc(2 + resultFormatCodes.length * 2);
    resFmtBuf.writeInt16BE(resultFormatCodes.length, 0);
    resultFormatCodes.forEach((fc, idx) => resFmtBuf.writeInt16BE(fc, 2 + idx * 2));
    parts.push(resFmtBuf);

    const payload = Buffer.concat(parts);
    const header = Buffer.alloc(5);
    header.write('B', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Builds an Extended Query Describe ('D') wire frame.
 * @param {'S'|'P'} typeChar
 * @param {string} name
 * @returns {Buffer}
 */
function buildDescribe(typeChar, name) {
    const payload = Buffer.concat([Buffer.from(typeChar, 'ascii'), Buffer.from(`${name}\0`, 'utf8')]);
    const header = Buffer.alloc(5);
    header.write('D', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Builds an Extended Query Execute ('E') wire frame.
 * @param {string} portalName
 * @param {number} [maxRows=0]
 * @returns {Buffer}
 */
function buildExecute(portalName, maxRows = 0) {
    const nameBuf = Buffer.from(`${portalName}\0`, 'utf8');
    const maxBuf = Buffer.alloc(4);
    maxBuf.writeInt32BE(maxRows, 0);
    const payload = Buffer.concat([nameBuf, maxBuf]);
    const header = Buffer.alloc(5);
    header.write('E', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Builds an Extended Query Close ('C') wire frame.
 * @param {'S'|'P'} typeChar
 * @param {string} name
 * @returns {Buffer}
 */
function buildClose(typeChar, name) {
    const payload = Buffer.concat([Buffer.from(typeChar, 'ascii'), Buffer.from(`${name}\0`, 'utf8')]);
    const header = Buffer.alloc(5);
    header.write('C', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Builds an Extended Query Sync ('S') wire frame.
 * @returns {Buffer}
 */
function buildSync() {
    const header = Buffer.alloc(5);
    header.write('S', 0, 1, 'ascii');
    header.writeUInt32BE(4, 1);
    return header;
}

class WireStreamParser {
    constructor() {
        this.buf = Buffer.alloc(0);
        this.messages = [];
    }

    push(chunk) {
        this.buf = Buffer.concat([this.buf, chunk]);
        while (this.buf.length >= 5) {
            const type = String.fromCharCode(this.buf[0]);
            const length = this.buf.readUInt32BE(1);
            if (this.buf.length < 1 + length) break;
            const payload = this.buf.subarray(5, 1 + length);
            this.buf = this.buf.subarray(1 + length);

            if (type === 'E') {
                const fields = {};
                let p = 0;
                while (p < payload.length && payload[p] !== 0) {
                    const key = String.fromCharCode(payload[p++]);
                    const end = payload.indexOf(0, p);
                    if (end === -1) break;
                    fields[key] = payload.toString('utf8', p, end);
                    p = end + 1;
                }
                this.messages.push({ type, fields });
            } else if (type === 'S') {
                const nameEnd = payload.indexOf(0);
                const name = payload.toString('utf8', 0, nameEnd);
                const valEnd = payload.indexOf(0, nameEnd + 1);
                const value = payload.toString('utf8', nameEnd + 1, valEnd === -1 ? payload.length : valEnd);
                this.messages.push({ type, name, value });
            } else if (type === 'D') {
                const colCount = payload.readInt16BE(0);
                const values = [];
                const rawValues = [];
                let p = 2;
                for (let i = 0; i < colCount; i++) {
                    const len = payload.readInt32BE(p);
                    p += 4;
                    if (len === -1) {
                        values.push(null);
                        rawValues.push(null);
                    } else {
                        const slice = Buffer.from(payload.subarray(p, p + len));
                        rawValues.push(slice);
                        values.push(slice.toString('utf8'));
                        p += len;
                    }
                }
                this.messages.push({ type, values, rawValues });
            } else if (type === 't') {
                const count = payload.readInt16BE(0);
                const oids = [];
                for (let i = 0; i < count; i++) {
                    oids.push(payload.readUInt32BE(2 + i * 4));
                }
                this.messages.push({ type, paramOids: oids });
            } else if (type === 'T') {
                const count = payload.readInt16BE(0);
                const fields = [];
                let p = 2;
                for (let i = 0; i < count; i++) {
                    const end = payload.indexOf(0, p);
                    const name = payload.toString('utf8', p, end);
                    p = end + 1;
                    const tableOid = payload.readUInt32BE(p);
                    const columnAttrNum = payload.readInt16BE(p + 4);
                    const typeOid = payload.readUInt32BE(p + 6);
                    const typeLen = payload.readInt16BE(p + 10);
                    const typeMod = payload.readInt32BE(p + 12);
                    const formatCode = payload.readInt16BE(p + 16);
                    p += 18;
                    fields.push({ name, tableOid, columnAttrNum, typeOid, typeLen, typeMod, formatCode });
                }
                this.messages.push({ type, fields });
            } else if (type === 'C') {
                const end = payload.indexOf(0);
                this.messages.push({ type, tag: payload.toString('utf8', 0, end === -1 ? payload.length : end) });
            } else if (type === 'Z') {
                this.messages.push({ type, txStatus: String.fromCharCode(payload[0]) });
            } else {
                this.messages.push({ type });
            }
        }
    }
}

/**
 * Connects a PgWire TCP client to `port`, performs Startup, and captures startup messages.
 * @param {number} port
 * @param {Object<string, string>} [startupParams]
 * @returns {Promise<{ sock: import('net').Socket, startupMessages: Array<Object>, sendAndWaitReady: Function, close: Function }>}
 */
function connectClient(port, startupParams = { user: 'postgres', database: 'relational' }) {
    return new Promise((resolve, reject) => {
        const sock = net.createConnection({ port, host: '127.0.0.1' });
        const parser = new WireStreamParser();
        let ready = false;

        const client = {
            sock,
            startupMessages: [],
            sendAndWaitReady: (frameBuf, timeoutMs = 15000) => {
                const startIdx = parser.messages.length;
                return new Promise((res, rej) => {
                    const check = () => {
                        const recent = parser.messages.slice(startIdx);
                        if (recent.some((m) => m.type === 'Z')) {
                            cleanup();
                            res(recent);
                        }
                    };
                    const onClose = () => {
                        cleanup();
                        res(parser.messages.slice(startIdx));
                    };
                    const timer = setTimeout(() => {
                        cleanup();
                        rej(new Error('Timed out waiting for ReadyForQuery'));
                    }, timeoutMs);
                    const cleanup = () => {
                        clearTimeout(timer);
                        sock.off('data', check);
                        sock.off('close', onClose);
                    };
                    sock.on('data', check);
                    sock.on('close', onClose);
                    sock.write(frameBuf);
                });
            },
            close: () => {
                if (!sock.destroyed) sock.end();
            }
        };

        sock.on('data', (chunk) => {
            parser.push(chunk);
            if (!ready && parser.messages.some((m) => m.type === 'Z')) {
                ready = true;
                client.startupMessages = [...parser.messages];
                resolve(client);
            }
        });
        sock.once('error', (err) => {
            if (!ready) reject(err);
        });
        sock.once('connect', () => {
            sock.write(buildStartupMessage(startupParams));
        });
    });
}

describe('PgWire PgBouncer Compatibility, Streaming Portals, Structured ErrorResponse & GSSENCRequest (#275)', () => {
    let tempDir;
    let shutdown;
    let dbManager;
    let PgWireServer;
    let server;
    let port;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-pgbouncer-275-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        shutdown = engineMod.shutdown;
        dbManager = engineMod.getDatabaseManager();
        const srvMod = await import('../networking/pgwire/PgWireServer.js');
        PgWireServer = srvMod.PgWireServer;

        server = new PgWireServer(0, '127.0.0.1', 0);
        const bound = await server.start();
        port = bound.port;
    });

    afterAll(async () => {
        if (server) {
            await server.drainAndClose(1000);
        }
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    test('1. Startup ParameterStatus emits DateStyle, TimeZone, IntervalStyle, default_transaction_read_only, in_hot_standby and honors startup overrides', async () => {
        const defaultClient = await connectClient(port);
        try {
            const params = Object.fromEntries(
                defaultClient.startupMessages
                    .filter((m) => m.type === 'S')
                    .map((m) => [m.name, m.value])
            );
            expect(params.server_version).toBe('15.0');
            expect(params.client_encoding).toBe('UTF8');
            expect(params.DateStyle).toBe('ISO, MDY');
            expect(params.TimeZone).toBe('UTC');
            expect(params.IntervalStyle).toBe('postgres');
            expect(params.default_transaction_read_only).toBe('off');
            expect(params.in_hot_standby).toBe('off');
            expect(params.standard_conforming_strings).toBe('on');
        } finally {
            defaultClient.close();
        }

        const customClient = await connectClient(port, {
            user: 'postgres',
            database: 'relational',
            TimeZone: 'America/New_York',
            DateStyle: 'Postgres, DMY',
            IntervalStyle: 'iso_8601',
            application_name: 'pgbouncer-pool'
        });
        try {
            const params = Object.fromEntries(
                customClient.startupMessages
                    .filter((m) => m.type === 'S')
                    .map((m) => [m.name, m.value])
            );
            expect(params.TimeZone).toBe('America/New_York');
            expect(params.DateStyle).toBe('Postgres, DMY');
            expect(params.IntervalStyle).toBe('iso_8601');
            expect(params.application_name).toBe('pgbouncer-pool');
        } finally {
            customClient.close();
        }
    });

    test('2. Runtime ParameterStatus frames are emitted on SET, RESET, SET ROLE, SET SESSION AUTHORIZATION, tx rollback/SET LOCAL, and DISCARD ALL', async () => {
        const client = await connectClient(port);
        try {
            await client.sendAndWaitReady(buildSimpleQuery("CREATE ROLE app_user LOGIN NOSUPERUSER PASSWORD 'pw';"));

            const getParams = (msgs) => Object.fromEntries(
                msgs.filter((m) => m.type === 'S').map((m) => [m.name, m.value])
            );

            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery("SET TimeZone = 'Europe/Madrid';"))))
                .toEqual({ TimeZone: 'Europe/Madrid' });
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery("SET DateStyle = 'Postgres, DMY';"))))
                .toEqual({ DateStyle: 'Postgres, DMY' });
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery("SET IntervalStyle = 'iso_8601';"))))
                .toEqual({ IntervalStyle: 'iso_8601' });
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery("SET application_name = 'worker-1';"))))
                .toEqual({ application_name: 'worker-1' });
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery("SET client_encoding = 'LATIN1';"))))
                .toEqual({ client_encoding: 'LATIN1' });
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery('SET default_transaction_read_only = on;'))))
                .toEqual({ default_transaction_read_only: 'on' });
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery('SET standard_conforming_strings = off;'))))
                .toEqual({ standard_conforming_strings: 'off' });

            // SET ROLE & RESET ROLE emit is_superuser change
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery('SET ROLE app_user;'))))
                .toEqual({ is_superuser: 'off' });
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery('RESET ROLE;'))))
                .toEqual({ is_superuser: 'on' });

            // SET SESSION AUTHORIZATION emits session_authorization + is_superuser
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery('SET SESSION AUTHORIZATION app_user;'))))
                .toEqual({ session_authorization: 'app_user', is_superuser: 'off' });

            // SET LOCAL inside tx emits on SET LOCAL and emits revert on COMMIT
            await client.sendAndWaitReady(buildSimpleQuery('BEGIN;'));
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery("SET LOCAL TimeZone = 'Asia/Tokyo';"))))
                .toEqual({ TimeZone: 'Asia/Tokyo' });
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery('COMMIT;'))))
                .toEqual({ TimeZone: 'Europe/Madrid' });

            // RESET single parameter emits only that parameter
            expect(getParams(await client.sendAndWaitReady(buildSimpleQuery('RESET TimeZone;'))))
                .toEqual({ TimeZone: 'UTC' });

            // DISCARD ALL emits ParameterStatus for every modified parameter returning to default
            const discardMsgs = await client.sendAndWaitReady(buildSimpleQuery('DISCARD ALL;'));
            expect(discardMsgs.find((m) => m.type === 'C')?.tag).toBe('DISCARD ALL');
            expect(getParams(discardMsgs)).toEqual({
                client_encoding: 'UTF8',
                DateStyle: 'ISO, MDY',
                IntervalStyle: 'postgres',
                application_name: '',
                session_authorization: 'postgres',
                is_superuser: 'on',
                default_transaction_read_only: 'off',
                standard_conforming_strings: 'on'
            });

            // Re-running a non-mutating query emits zero ParameterStatus frames
            const noopMsgs = await client.sendAndWaitReady(buildSimpleQuery('SELECT 1;'));
            expect(noopMsgs.filter((m) => m.type === 'S')).toHaveLength(0);

            await client.sendAndWaitReady(buildSimpleQuery('DROP ROLE app_user;'));
        } finally {
            client.close();
        }
    });

    test('3. DISCARD ALL & DEALLOCATE ALL clear both SQL and PgWire prepared statements and open portals', async () => {
        const db = dbManager.getDatabase('relational');
        const client = await connectClient(port);
        try {
            await client.sendAndWaitReady(buildSimpleQuery('CREATE TABLE pgb_t (id INT PRIMARY KEY, v TEXT);'));
            await client.sendAndWaitReady(buildSimpleQuery("INSERT INTO pgb_t VALUES (1, 'a'), (2, 'b'), (3, 'c');"));

            // Parse via PgWire Extended Query and suspend a portal
            const p1 = await client.sendAndWaitReady(Buffer.concat([
                buildParse('wire_stmt', 'SELECT id, v FROM pgb_t ORDER BY id'),
                buildBind('wire_portal', 'wire_stmt'),
                buildExecute('wire_portal', 1),
                buildSync()
            ]));
            expect(p1.filter((m) => m.type === 'D')).toHaveLength(1);
            expect(p1.some((m) => m.type === 's')).toBe(true);

            // Also prepare via SQL PREPARE
            const prepSql = await client.sendAndWaitReady(buildSimpleQuery('PREPARE sql_stmt (INT) AS SELECT v FROM pgb_t WHERE id = $1;'));
            expect(prepSql.find((m) => m.type === 'C')?.tag).toBe('PREPARE');

            // Cross-interop: PgWire Bind/Execute on SQL-prepared statement
            const extSqlRes = await client.sendAndWaitReady(Buffer.concat([
                buildDescribe('S', 'sql_stmt'),
                buildBind('', 'sql_stmt', ['2']),
                buildExecute('', 0),
                buildSync()
            ]));
            expect(extSqlRes.find((m) => m.type === 't')?.paramOids).toEqual([23]);
            expect(extSqlRes.find((m) => m.type === 'D')?.values).toEqual(['b']);

            // Cross-interop: SQL EXECUTE on PgWire-parsed statement
            const sqlWireRes = await client.sendAndWaitReady(buildSimpleQuery('EXECUTE wire_stmt;'));
            expect(sqlWireRes.filter((m) => m.type === 'D')).toHaveLength(3);

            // DISCARD ALL clears both statements AND suspended portal (releasing its MVCC snapshot)
            const discardRes = await client.sendAndWaitReady(buildSimpleQuery('DISCARD ALL;'));
            expect(discardRes.find((m) => m.type === 'C')?.tag).toBe('DISCARD ALL');
            expect(db.txManager.getActiveSnapshotCount()).toBe(0);

            const bindAfterDiscard = await client.sendAndWaitReady(Buffer.concat([
                buildBind('', 'wire_stmt'),
                buildSync()
            ]));
            expect(bindAfterDiscard.find((m) => m.type === 'E')?.fields.C).toBe('26000');

            const execPortalAfterDiscard = await client.sendAndWaitReady(Buffer.concat([
                buildExecute('wire_portal', 0),
                buildSync()
            ]));
            expect(execPortalAfterDiscard.find((m) => m.type === 'E')?.fields.C).toBe('34000');

            const execSqlAfterDiscard = await client.sendAndWaitReady(buildSimpleQuery('EXECUTE sql_stmt(1);'));
            expect(execSqlAfterDiscard.find((m) => m.type === 'E')?.fields.C).toBe('26000');

            // DEALLOCATE ALL clears PgWire-parsed statements too
            await client.sendAndWaitReady(Buffer.concat([
                buildParse('wire_stmt_2', 'SELECT 1'),
                buildSync()
            ]));
            const deallocAll = await client.sendAndWaitReady(buildSimpleQuery('DEALLOCATE ALL;'));
            expect(deallocAll.find((m) => m.type === 'C')?.tag).toBe('DEALLOCATE ALL');

            const bindAfterDealloc = await client.sendAndWaitReady(Buffer.concat([
                buildBind('', 'wire_stmt_2'),
                buildSync()
            ]));
            expect(bindAfterDealloc.find((m) => m.type === 'E')?.fields.C).toBe('26000');

            await client.sendAndWaitReady(buildSimpleQuery('DROP TABLE pgb_t;'));
        } finally {
            client.close();
        }
    });

    test('4. Extended Query rejects duplicate named statement (42P05) & named portal (42P03), enforces caps (53200), auto-closes portals on COMMIT/ROLLBACK, and preserves exhausted commandTag', async () => {
        const db = dbManager.getDatabase('relational');
        const client = await connectClient(port);
        try {
            await client.sendAndWaitReady(buildSimpleQuery('CREATE TABLE ext_spec (id INT PRIMARY KEY, v TEXT);'));

            // Duplicate named prepared statement -> 42P05
            const parse1 = await client.sendAndWaitReady(Buffer.concat([
                buildParse('dup_s', 'SELECT 1'),
                buildSync()
            ]));
            expect(parse1.find((m) => m.type === 'E')).toBeUndefined();

            const parseDup = await client.sendAndWaitReady(Buffer.concat([
                buildParse('dup_s', 'SELECT 2'),
                buildSync()
            ]));
            expect(parseDup.find((m) => m.type === 'E')?.fields.C).toBe('42P05');

            // Unnamed statement ("") CAN be overwritten freely
            const unnamed1 = await client.sendAndWaitReady(Buffer.concat([
                buildParse('', 'SELECT 1'),
                buildParse('', 'SELECT 2'),
                buildBind('', ''),
                buildExecute('', 0),
                buildSync()
            ]));
            expect(unnamed1.find((m) => m.type === 'E')).toBeUndefined();
            expect(unnamed1.find((m) => m.type === 'D')?.values).toEqual(['2']);

            // Duplicate named portal -> 42P03
            const bind1 = await client.sendAndWaitReady(Buffer.concat([
                buildBind('dup_p', 'dup_s'),
                buildSync()
            ]));
            expect(bind1.find((m) => m.type === 'E')).toBeUndefined();

            const bindDup = await client.sendAndWaitReady(Buffer.concat([
                buildBind('dup_p', 'dup_s'),
                buildSync()
            ]));
            expect(bindDup.find((m) => m.type === 'E')?.fields.C).toBe('42P03');

            // Unnamed portal ("") CAN be overwritten freely
            const unnamedBind = await client.sendAndWaitReady(Buffer.concat([
                buildBind('', 'dup_s'),
                buildBind('', 'dup_s'),
                buildExecute('', 0),
                buildSync()
            ]));
            expect(unnamedBind.find((m) => m.type === 'E')).toBeUndefined();
            expect(unnamedBind.find((m) => m.type === 'D')?.values).toEqual(['1']);

            // Exhausted portal re-execution returns actual zero-row commandTag (INSERT 0 0, UPDATE 0, DELETE 0, SELECT 0)
            const insExec = await client.sendAndWaitReady(Buffer.concat([
                buildParse('s_ins_tag', "INSERT INTO ext_spec VALUES (1, 'one')"),
                buildBind('p_ins_tag', 's_ins_tag'),
                buildExecute('p_ins_tag', 0),
                buildExecute('p_ins_tag', 0),
                buildSync()
            ]));
            expect(insExec.filter((m) => m.type === 'C').map((m) => m.tag)).toEqual(['INSERT 0 1', 'INSERT 0 0']);

            const updExec = await client.sendAndWaitReady(Buffer.concat([
                buildParse('s_upd_tag', "UPDATE ext_spec SET v = 'ONE' WHERE id = 1"),
                buildBind('p_upd_tag', 's_upd_tag'),
                buildExecute('p_upd_tag', 0),
                buildExecute('p_upd_tag', 0),
                buildSync()
            ]));
            expect(updExec.filter((m) => m.type === 'C').map((m) => m.tag)).toEqual(['UPDATE 1', 'UPDATE 0']);

            const delExec = await client.sendAndWaitReady(Buffer.concat([
                buildParse('s_del_tag', 'DELETE FROM ext_spec WHERE id = 1'),
                buildBind('p_del_tag', 's_del_tag'),
                buildExecute('p_del_tag', 0),
                buildExecute('p_del_tag', 0),
                buildSync()
            ]));
            expect(delExec.filter((m) => m.type === 'C').map((m) => m.tag)).toEqual(['DELETE 1', 'DELETE 0']);

            // Auto-close non-holdable portals on COMMIT and ROLLBACK
            await client.sendAndWaitReady(buildSimpleQuery("INSERT INTO ext_spec VALUES (10, 'a'), (11, 'b'), (12, 'c');"));
            await client.sendAndWaitReady(buildSimpleQuery('BEGIN;'));
            await client.sendAndWaitReady(Buffer.concat([
                buildParse('s_tx_p', 'SELECT id FROM ext_spec ORDER BY id'),
                buildBind('p_tx_commit', 's_tx_p'),
                buildExecute('p_tx_commit', 1),
                buildSync()
            ]));
            await client.sendAndWaitReady(buildSimpleQuery('COMMIT;'));
            expect(db.txManager.getActiveSnapshotCount()).toBe(0);
            const afterCommit = await client.sendAndWaitReady(Buffer.concat([
                buildExecute('p_tx_commit', 0),
                buildSync()
            ]));
            expect(afterCommit.find((m) => m.type === 'E')?.fields.C).toBe('34000');

            await client.sendAndWaitReady(buildSimpleQuery('BEGIN;'));
            await client.sendAndWaitReady(Buffer.concat([
                buildBind('p_tx_rb', 's_tx_p'),
                buildExecute('p_tx_rb', 1),
                buildSync()
            ]));
            await client.sendAndWaitReady(buildSimpleQuery('ROLLBACK;'));
            expect(db.txManager.getActiveSnapshotCount()).toBe(0);
            const afterRollback = await client.sendAndWaitReady(Buffer.concat([
                buildExecute('p_tx_rb', 0),
                buildSync()
            ]));
            expect(afterRollback.find((m) => m.type === 'E')?.fields.C).toBe('34000');

            // Verify per-connection cap (53200) on prepared statements and portals
            const capClient = await connectClient(port);
            try {
                // Find the connection entry on server and set small test limits directly
                const connEntry = [...server.activeConnections].find(
                    (c) => c.handler && c.socket.remotePort === capClient.sock.localPort
                );
                connEntry.handler.maxPreparedStatements = 2;
                connEntry.handler.maxPortals = 2;

                const capStmtRes = await capClient.sendAndWaitReady(Buffer.concat([
                    buildParse('c1', 'SELECT 1'),
                    buildParse('c2', 'SELECT 2'),
                    buildParse('c3', 'SELECT 3'),
                    buildSync()
                ]));
                expect(capStmtRes.find((m) => m.type === 'E')?.fields.C).toBe('53200');

                const capPortalRes = await capClient.sendAndWaitReady(Buffer.concat([
                    buildBind('p1', 'c1'),
                    buildBind('p2', 'c2'),
                    buildBind('p3', 'c1'),
                    buildSync()
                ]));
                expect(capPortalRes.find((m) => m.type === 'E')?.fields.C).toBe('53200');
            } finally {
                capClient.close();
            }

            await client.sendAndWaitReady(buildSimpleQuery('DROP TABLE ext_spec;'));
        } finally {
            client.close();
        }
    });

    test('5. Streaming maxRows > 0 portals use suspended async cursor without pendingRows materialization and release snapshots on early Close or disconnect', async () => {
        const db = dbManager.getDatabase('relational');
        const client = await connectClient(port);
        try {
            await client.sendAndWaitReady(buildSimpleQuery('CREATE TABLE stream_portal (id INT PRIMARY KEY, ts TIMESTAMP);'));
            const vals = [];
            for (let i = 1; i <= 25; i++) {
                vals.push(`(${i}, TIMESTAMP '2024-06-15 10:00:${String(i).padStart(2, '0')}')`);
            }
            await client.sendAndWaitReady(buildSimpleQuery(`INSERT INTO stream_portal VALUES ${vals.join(', ')};`));

            // Suspend portal after 5 rows
            const page1 = await client.sendAndWaitReady(Buffer.concat([
                buildParse('st_cur', 'SELECT id, ts FROM stream_portal ORDER BY id'),
                buildBind('p_cur', 'st_cur', [], [], [1, 0]), // col 0 binary INT4, col 1 text TIMESTAMP
                buildExecute('p_cur', 5),
                buildSync()
            ]));
            const rows1 = page1.filter((m) => m.type === 'D');
            expect(rows1).toHaveLength(5);
            expect(rows1[0].rawValues[0].readInt32BE(0)).toBe(1);
            expect(rows1[0].values[1]).toBe('2024-06-15 10:00:01');
            expect(page1.some((m) => m.type === 's')).toBe(true);

            // Inspect internal portal state: streaming cursor active, pendingRows is null!
            const connEntry = [...server.activeConnections].find(
                (c) => c.handler && c.socket.remotePort === client.sock.localPort
            );
            const portalState = connEntry.handler.portals.get('p_cur');
            expect(portalState.pendingRows).toBeNull();
            expect(portalState.cursor).not.toBeNull();
            expect(portalState.cursor.isClosed).toBe(false);
            expect(portalState.cursor.totalRowsEmitted).toBe(5);
            expect(db.txManager.getActiveSnapshotCount()).toBeGreaterThanOrEqual(1);

            // Exact-count completion: fetch remaining 20 rows with maxRows = 20 -> CommandComplete (NOT PortalSuspended)
            const page2 = await client.sendAndWaitReady(Buffer.concat([
                buildExecute('p_cur', 20),
                buildSync()
            ]));
            expect(page2.filter((m) => m.type === 'D')).toHaveLength(20);
            expect(page2.some((m) => m.type === 's')).toBe(false);
            expect(page2.find((m) => m.type === 'C')?.tag).toBe('SELECT 25');
            expect(portalState.cursor).toBeNull();
            expect(db.txManager.getActiveSnapshotCount()).toBe(0);

            // Early Close('P') on suspended portal immediately unwinds cursor and releases snapshot
            await client.sendAndWaitReady(Buffer.concat([
                buildBind('p_early', 'st_cur'),
                buildExecute('p_early', 3),
                buildSync()
            ]));
            expect(db.txManager.getActiveSnapshotCount()).toBe(1);
            await client.sendAndWaitReady(Buffer.concat([
                buildClose('P', 'p_early'),
                buildSync()
            ]));
            expect(db.txManager.getActiveSnapshotCount()).toBe(0);

            // Mid-portal disconnect releases pinned MVCC snapshot
            const dropClient = await connectClient(port);
            await dropClient.sendAndWaitReady(Buffer.concat([
                buildParse('st_drop', 'SELECT id FROM stream_portal ORDER BY id'),
                buildBind('p_drop', 'st_drop'),
                buildExecute('p_drop', 2),
                buildSync()
            ]));
            expect(db.txManager.getActiveSnapshotCount()).toBe(1);
            dropClient.sock.destroy();
            await sleep(80);
            expect(db.txManager.getActiveSnapshotCount()).toBe(0);

            await client.sendAndWaitReady(buildSimpleQuery('DROP TABLE stream_portal;'));
        } finally {
            client.close();
        }
    });

    test('6. Structured ErrorResponse emits V and constraint metadata (s, t, c, n, D) for 23505, 23503, 23502, 23514', async () => {
        // Direct unit check on MessageBuilder.errorResponse
        const rawErr = MessageBuilder.errorResponse('ERROR', '23505', 'dup', {
            detail: 'Key (id)=(1) already exists.',
            hint: 'Use ON CONFLICT.',
            position: 15,
            schemaName: 'public',
            tableName: 'users',
            columnName: 'id',
            constraintName: 'users_pkey'
        });
        const unitParser = new WireStreamParser();
        unitParser.push(rawErr);
        expect(unitParser.messages[0].fields).toEqual({
            S: 'ERROR',
            V: 'ERROR',
            C: '23505',
            M: 'dup',
            D: 'Key (id)=(1) already exists.',
            H: 'Use ON CONFLICT.',
            P: '15',
            s: 'public',
            t: 'users',
            c: 'id',
            n: 'users_pkey'
        });

        const client = await connectClient(port);
        try {
            await client.sendAndWaitReady(buildSimpleQuery(
                'CREATE TABLE err_parent (id INT PRIMARY KEY);'
            ));
            await client.sendAndWaitReady(buildSimpleQuery(
                'CREATE TABLE err_child (' +
                'id INT PRIMARY KEY, ' +
                'parent_id INT REFERENCES err_parent(id), ' +
                'email TEXT NOT NULL, ' +
                'age INT CONSTRAINT chk_positive_age CHECK (age > 0)' +
                ');'
            ));
            await client.sendAndWaitReady(buildSimpleQuery('CREATE UNIQUE INDEX idx_err_child_email ON err_child (email);'));
            await client.sendAndWaitReady(buildSimpleQuery('INSERT INTO err_parent VALUES (1);'));
            await client.sendAndWaitReady(buildSimpleQuery("INSERT INTO err_child VALUES (1, 1, 'a@b.com', 25);"));

            // 23505 PK violation
            const pkErr = (await client.sendAndWaitReady(
                buildSimpleQuery("INSERT INTO err_child VALUES (1, 1, 'x@y.com', 20);")
            )).find((m) => m.type === 'E').fields;
            expect(pkErr.S).toBe('ERROR');
            expect(pkErr.V).toBe('ERROR');
            expect(pkErr.C).toBe('23505');
            expect(pkErr.s).toBe('public');
            expect(pkErr.t).toBe('err_child');
            expect(pkErr.n).toBe('err_child_pkey');

            // 23505 UNIQUE secondary index violation
            const uniqErr = (await client.sendAndWaitReady(
                buildSimpleQuery("INSERT INTO err_child VALUES (2, 1, 'a@b.com', 20);")
            )).find((m) => m.type === 'E').fields;
            expect(uniqErr.C).toBe('23505');
            expect(uniqErr.s).toBe('public');
            expect(uniqErr.t).toBe('err_child');
            expect(uniqErr.n).toBe('idx_err_child_email');

            // 23503 FK violation
            const fkErr = (await client.sendAndWaitReady(
                buildSimpleQuery("INSERT INTO err_child VALUES (3, 999, 'c@d.com', 20);")
            )).find((m) => m.type === 'E').fields;
            expect(fkErr.C).toBe('23503');
            expect(fkErr.V).toBe('ERROR');
            expect(fkErr.s).toBe('public');
            expect(fkErr.t).toBe('err_child');
            expect(fkErr.n).toBeTruthy();
            expect(fkErr.D).toContain('err_parent');

            // 23502 NOT NULL violation (INSERT and UPDATE)
            const nnInsErr = (await client.sendAndWaitReady(
                buildSimpleQuery('INSERT INTO err_child VALUES (4, 1, NULL, 20);')
            )).find((m) => m.type === 'E').fields;
            expect(nnInsErr.C).toBe('23502');
            expect(nnInsErr.s).toBe('public');
            expect(nnInsErr.t).toBe('err_child');
            expect(nnInsErr.c).toBe('email');

            const nnUpdErr = (await client.sendAndWaitReady(
                buildSimpleQuery('UPDATE err_child SET email = NULL WHERE id = 1;')
            )).find((m) => m.type === 'E').fields;
            expect(nnUpdErr.C).toBe('23502');
            expect(nnUpdErr.s).toBe('public');
            expect(nnUpdErr.t).toBe('err_child');
            expect(nnUpdErr.c).toBe('email');

            // 23514 CHECK constraint violation
            const chkErr = (await client.sendAndWaitReady(
                buildSimpleQuery("INSERT INTO err_child VALUES (5, 1, 'ok@b.com', -5);")
            )).find((m) => m.type === 'E').fields;
            expect(chkErr.C).toBe('23514');
            expect(chkErr.s).toBe('public');
            expect(chkErr.t).toBe('err_child');
            expect(chkErr.n).toBe('chk_positive_age');

            await client.sendAndWaitReady(buildSimpleQuery('DROP TABLE err_child;'));
            await client.sendAndWaitReady(buildSimpleQuery('DROP TABLE err_parent;'));
        } finally {
            client.close();
        }
    });

    test('7. GSSENCRequest (80877104) replies with single N byte and continues startup negotiation cleanly', async () => {
        const sock = net.createConnection({ port, host: '127.0.0.1' });
        await new Promise((resolve, reject) => {
            sock.once('connect', resolve);
            sock.once('error', reject);
        });

        try {
            // Send GSSENCRequest -> expect single 'N'
            const readSingleByte = () => new Promise((resolve, reject) => {
                const timer = setTimeout(() => reject(new Error('Timed out waiting for N')), 5000);
                sock.once('data', (chunk) => {
                    clearTimeout(timer);
                    resolve(chunk);
                });
            });

            const gssPromise = readSingleByte();
            sock.write(buildNegotiationRequest(80877104));
            const gssReply = await gssPromise;
            expect(gssReply.toString('ascii')).toBe('N');

            // Follow immediately with SSLRequest -> expect single 'N'
            const sslPromise = readSingleByte();
            sock.write(buildNegotiationRequest(80877103));
            const sslReply = await sslPromise;
            expect(sslReply.toString('ascii')).toBe('N');

            // Follow with normal StartupMessage and run a query
            const parser = new WireStreamParser();
            await new Promise((resolve, reject) => {
                const timer = setTimeout(() => reject(new Error('Timed out on startup')), 5000);
                const onData = (chunk) => {
                    parser.push(chunk);
                    if (parser.messages.some((m) => m.type === 'Z')) {
                        clearTimeout(timer);
                        sock.off('data', onData);
                        resolve();
                    }
                };
                sock.on('data', onData);
                sock.write(buildStartupMessage());
            });

            const qStart = parser.messages.length;
            await new Promise((resolve, reject) => {
                const timer = setTimeout(() => reject(new Error('Timed out on query')), 5000);
                const onData = (chunk) => {
                    parser.push(chunk);
                    if (parser.messages.slice(qStart).some((m) => m.type === 'Z')) {
                        clearTimeout(timer);
                        sock.off('data', onData);
                        resolve();
                    }
                };
                sock.on('data', onData);
                sock.write(buildSimpleQuery('SELECT 42 AS answer;'));
            });
            expect(parser.messages.slice(qStart).find((m) => m.type === 'D')?.values).toEqual(['42']);
        } finally {
            if (!sock.destroyed) sock.end();
        }
    });

    test('8. Multi-statement Simple Query wraps batches without explicit BEGIN in an implicit transaction block', async () => {
        const client = await connectClient(port);
        try {
            await client.sendAndWaitReady(buildSimpleQuery('CREATE TABLE multi_tx (id INT PRIMARY KEY, v TEXT);'));

            // Failure on statement 2 rolls back statement 1 atomically and leaves connection idle ('I')
            const failBatch = await client.sendAndWaitReady(
                buildSimpleQuery("INSERT INTO multi_tx VALUES (1, 'first'); INSERT INTO multi_tx VALUES (1, 'dup'); INSERT INTO multi_tx VALUES (2, 'never');")
            );
            expect(failBatch.find((m) => m.type === 'E')?.fields.C).toBe('23505');
            expect(failBatch.find((m) => m.type === 'Z')?.txStatus).toBe('I');

            const checkAfterFail = await client.sendAndWaitReady(buildSimpleQuery('SELECT COUNT(*) FROM multi_tx;'));
            expect(checkAfterFail.find((m) => m.type === 'D')?.values).toEqual(['0']);

            // All statements succeed -> implicit transaction commits atomically
            const okBatch = await client.sendAndWaitReady(
                buildSimpleQuery("INSERT INTO multi_tx VALUES (1, 'one'); INSERT INTO multi_tx VALUES (2, 'two');")
            );
            expect(okBatch.filter((m) => m.type === 'C').map((m) => m.tag)).toEqual(['INSERT 0 1', 'INSERT 0 1']);
            expect(okBatch.find((m) => m.type === 'Z')?.txStatus).toBe('I');

            const checkAfterOk = await client.sendAndWaitReady(buildSimpleQuery('SELECT COUNT(*) FROM multi_tx;'));
            expect(checkAfterOk.find((m) => m.type === 'D')?.values).toEqual(['2']);

            // Explicit BEGIN; ...; COMMIT; works normally
            const explicitCommit = await client.sendAndWaitReady(
                buildSimpleQuery("BEGIN; INSERT INTO multi_tx VALUES (3, 'three'); COMMIT;")
            );
            expect(explicitCommit.filter((m) => m.type === 'C').map((m) => m.tag)).toEqual(['BEGIN', 'INSERT 0 1', 'COMMIT']);
            expect(explicitCommit.find((m) => m.type === 'Z')?.txStatus).toBe('I');

            // Explicit BEGIN without COMMIT leaves transaction open ('T')
            const openTx = await client.sendAndWaitReady(
                buildSimpleQuery("BEGIN; INSERT INTO multi_tx VALUES (4, 'four');")
            );
            expect(openTx.find((m) => m.type === 'Z')?.txStatus).toBe('T');
            await client.sendAndWaitReady(buildSimpleQuery('ROLLBACK;'));

            const checkFinal = await client.sendAndWaitReady(buildSimpleQuery('SELECT id FROM multi_tx ORDER BY id;'));
            expect(checkFinal.filter((m) => m.type === 'D').map((m) => m.values[0])).toEqual(['1', '2', '3']);

            await client.sendAndWaitReady(buildSimpleQuery('DROP TABLE multi_tx;'));
        } finally {
            client.close();
        }
    });
});
