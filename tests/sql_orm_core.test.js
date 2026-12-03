import fs from 'node:fs/promises';
import fsSync from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { EventEmitter } from 'events';
import parseSql from '../parser/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { analyzeAndKeyBoundNode } from '../query-processor/optimizer/PlanCache.js';
import { PhysicalDistinct } from '../query-processor/physical-plan/PhysicalDistinct.js';
import { createUserCancelError } from '../execution-engine/QueryCancellation.js';
import {
    Decimal,
    DateValue,
    TimestampValue,
    UuidValue,
    JsonbValue,
    ArrayValue
} from '../execution-engine/ValueUtils.js';

/**
 * In-memory mock TCP socket for driving ProtocolHandler without binding network ports.
 */
class MockSocket extends EventEmitter {
    constructor() {
        super();
        this.chunks = [];
        this.ended = false;
    }

    write(buf) {
        this.chunks.push(Buffer.from(buf));
        this.emit('written');
        return true;
    }

    end() {
        this.ended = true;
    }

    drain() {
        const all = Buffer.concat(this.chunks);
        this.chunks = [];
        return all;
    }
}

function parseBackendMessages(buf) {
    const msgs = [];
    let offset = 0;

    while (offset < buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        const payload = buf.subarray(offset + 5, offset + 1 + length);
        offset += 1 + length;

        const msg = { type, payload };
        if (type === 'Z') {
            msg.txStatus = String.fromCharCode(payload[0]);
        } else if (type === 'C') {
            msg.tag = payload.toString('utf8', 0, payload.length - 1);
        } else if (type === 'E') {
            const fields = {};
            let p = 0;
            while (p < payload.length && payload[p] !== 0) {
                const code = String.fromCharCode(payload[p++]);
                const end = payload.indexOf(0, p);
                fields[code] = payload.toString('utf8', p, end);
                p = end + 1;
            }
            msg.errorFields = fields;
        } else if (type === 't') {
            const count = payload.readInt16BE(0);
            const oids = [];
            for (let i = 0; i < count; i++) {
                oids.push(payload.readUInt32BE(2 + i * 4));
            }
            msg.paramCount = count;
            msg.paramOids = oids;
        } else if (type === 'D') {
            const count = payload.readInt16BE(0);
            const values = [];
            let p = 2;
            for (let i = 0; i < count; i++) {
                const len = payload.readInt32BE(p);
                p += 4;
                if (len === -1) {
                    values.push(null);
                } else {
                    values.push(payload.subarray(p, p + len).toString('utf8'));
                    p += len;
                }
            }
            msg.values = values;
        }
        msgs.push(msg);
    }

    return msgs;
}

function buildStartupMessage(user = 'postgres') {
    const body = Buffer.concat([
        Buffer.from([0, 3, 0, 0]),
        Buffer.from('user\0', 'utf8'),
        Buffer.from(`${user}\0`, 'utf8'),
        Buffer.from([0])
    ]);
    const header = Buffer.alloc(4);
    header.writeUInt32BE(4 + body.length, 0);
    return Buffer.concat([header, body]);
}

function buildParse(stmtName, sql, paramOids = []) {
    const nameBuf = Buffer.from(`${stmtName}\0`, 'utf8');
    const sqlBuf = Buffer.from(`${sql}\0`, 'utf8');
    const oidsBuf = Buffer.alloc(2 + paramOids.length * 4);
    oidsBuf.writeInt16BE(paramOids.length, 0);
    paramOids.forEach((oid, idx) => oidsBuf.writeUInt32BE(oid, 2 + idx * 4));
    const body = Buffer.concat([nameBuf, sqlBuf, oidsBuf]);
    const header = Buffer.alloc(5);
    header[0] = 'P'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

function buildDescribe(targetType, name) {
    const body = Buffer.concat([
        Buffer.from([targetType.charCodeAt(0)]),
        Buffer.from(`${name}\0`, 'utf8')
    ]);
    const header = Buffer.alloc(5);
    header[0] = 'D'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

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

    const body = Buffer.concat(parts);
    const header = Buffer.alloc(5);
    header[0] = 'B'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

function buildExecute(portalName, maxRows = 0) {
    const nameBuf = Buffer.from(`${portalName}\0`, 'utf8');
    const maxBuf = Buffer.alloc(4);
    maxBuf.writeInt32BE(maxRows, 0);
    const body = Buffer.concat([nameBuf, maxBuf]);
    const header = Buffer.alloc(5);
    header[0] = 'E'.charCodeAt(0);
    header.writeUInt32BE(4 + body.length, 1);
    return Buffer.concat([header, body]);
}

function buildSync() {
    const buf = Buffer.alloc(5);
    buf[0] = 'S'.charCodeAt(0);
    buf.writeUInt32BE(4, 1);
    return buf;
}

/**
 * Encodes a 1-D PostgreSQL binary int4[] array payload (`oid 1007`, element oid `23`).
 * @param {Array<number|null>} items
 * @returns {Buffer}
 */
function encodeBinaryInt4Array(items) {
    if (items.length === 0) {
        const buf = Buffer.alloc(12);
        buf.writeInt32BE(0, 0);   // ndim = 0
        buf.writeInt32BE(0, 4);   // hasNull
        buf.writeInt32BE(23, 8);  // elemOid = INT4
        return buf;
    }
    const parts = [];
    const header = Buffer.alloc(20);
    header.writeInt32BE(1, 0); // ndim = 1
    header.writeInt32BE(items.some(v => v === null) ? 1 : 0, 4);
    header.writeInt32BE(23, 8); // INT4 OID
    header.writeInt32BE(items.length, 12);
    header.writeInt32BE(1, 16); // lower bound
    parts.push(header);

    for (const item of items) {
        if (item === null) {
            const nullLen = Buffer.alloc(4);
            nullLen.writeInt32BE(-1, 0);
            parts.push(nullLen);
        } else {
            const elemBuf = Buffer.alloc(8);
            elemBuf.writeInt32BE(4, 0);
            elemBuf.writeInt32BE(item, 4);
            parts.push(elemBuf);
        }
    }
    return Buffer.concat(parts);
}

describe('Core SQL ORM ergonomics: PgWire ANY($1), PhysicalDistinct spilling, SQLSTATEs (#273)', () => {
    let tempDir;
    let executeSql;
    let shutdown;
    let catalog;
    let ProtocolHandler;
    let QueryProxy;

    const runSql = async (sql, session) => {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session);
        if (typeof raw === 'string' && raw.endsWith('\0')) {
            return JSON.parse(raw.slice(0, -1));
        }
        return raw;
    };

    const sendAndWait = (socket, data, expectedZCount = 1) => new Promise((resolve) => {
        const collected = [];
        let zCount = 0;
        const onWritten = () => {
            const chunk = socket.drain();
            collected.push(chunk);
            const all = Buffer.concat(collected);
            const msgs = parseBackendMessages(all);
            zCount = msgs.filter(m => m.type === 'Z').length;
            if (zCount >= expectedZCount) {
                socket.off('written', onWritten);
                resolve(msgs);
            }
        };
        socket.on('written', onWritten);
        socket.emit('data', data);
    });

    const createConnection = () => {
        const socket = new MockSocket();
        const session = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
        new ProtocolHandler(
            socket,
            (q, cb, opts) => QueryProxy.execute(q, session, cb, opts),
            session
        );
        socket.emit('data', buildStartupMessage('postgres'));
        socket.drain();
        return { socket, session };
    };

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-orm-core-273-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        executeSql = engineMod.default;
        shutdown = engineMod.shutdown;
        catalog = engineMod.getCatalogReader('relational');

        ({ ProtocolHandler } = await import('../networking/pgwire/ProtocolHandler.js'));
        ({ QueryProxy } = await import('../networking/pgwire/QueryProxy.js'));

        const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
        await runSql(`
            CREATE TABLE IF NOT EXISTS orm_pg_users (
                id INTEGER PRIMARY KEY,
                big_id BIGINT,
                name TEXT,
                uid UUID,
                active BOOLEAN
            )
        `, session);
        await runSql(`
            INSERT INTO orm_pg_users VALUES
                (1, 10000000001, 'alice', '550e8400-e29b-41d4-a716-446655440001', TRUE),
                (2, 10000000002, 'bob',   '550e8400-e29b-41d4-a716-446655440002', FALSE),
                (3, 10000000003, 'carol', '550e8400-e29b-41d4-a716-446655440003', NULL),
                (4, 10000000004, 'dave',  '550e8400-e29b-41d4-a716-446655440004', TRUE)
        `, session);
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    test('PgWire Describe infers array OIDs for WHERE col = ANY($1) across INT4, BIGINT, TEXT, and UUID', async () => {
        const { socket } = createConnection();

        const cases = [
            { stmt: 's_int4', sql: 'SELECT id FROM orm_pg_users WHERE id = ANY($1)', expectedOid: 1007 },
            { stmt: 's_int8', sql: 'SELECT id FROM orm_pg_users WHERE big_id = ANY($1)', expectedOid: 1016 },
            { stmt: 's_text', sql: 'SELECT id FROM orm_pg_users WHERE name = ANY($1)', expectedOid: 1009 },
            { stmt: 's_uuid', sql: 'SELECT id FROM orm_pg_users WHERE uid = ANY($1)', expectedOid: 2951 },
            { stmt: 's_bool', sql: 'SELECT id FROM orm_pg_users WHERE active IS DISTINCT FROM $1', expectedOid: 16 },
            { stmt: 's_ist',  sql: 'SELECT $1 IS NOT TRUE', expectedOid: 16 }
        ];

        for (const c of cases) {
            const payload = Buffer.concat([
                buildParse(c.stmt, c.sql, []),
                buildDescribe('S', c.stmt),
                buildSync()
            ]);
            const msgs = await sendAndWait(socket, payload);
            const errMsg = msgs.find(m => m.type === 'E');
            expect(errMsg).toBeUndefined();
            const paramDesc = msgs.find(m => m.type === 't');
            expect(paramDesc).toBeDefined();
            expect(paramDesc.paramOids).toEqual([c.expectedOid]);
        }
    });

    test('PgWire Extended Query executes WHERE id = ANY($1) with text and binary array parameters (including empty & NULL)', async () => {
        const { socket } = createConnection();

        // 1. Text-format array parameter with untyped Parse OID (inferred as INT4[])
        const textQuery = Buffer.concat([
            buildParse('any_txt', 'SELECT id, name FROM orm_pg_users WHERE id = ANY($1) ORDER BY id', []),
            buildBind('p1', 'any_txt', ['{1,3}'], [0], [0]),
            buildExecute('p1', 0),
            buildSync()
        ]);
        const textMsgs = await sendAndWait(socket, textQuery);
        expect(textMsgs.find(m => m.type === 'E')).toBeUndefined();
        expect(textMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([
            ['1', 'alice'],
            ['3', 'carol']
        ]);

        // 2. Text-format empty array -> 0 rows for ANY, all rows for ALL
        const emptyAny = Buffer.concat([
            buildBind('p2', 'any_txt', ['{}'], [0], [0]),
            buildExecute('p2', 0),
            buildSync()
        ]);
        const emptyAnyMsgs = await sendAndWait(socket, emptyAny);
        expect(emptyAnyMsgs.find(m => m.type === 'E')).toBeUndefined();
        expect(emptyAnyMsgs.filter(m => m.type === 'D')).toEqual([]);

        const emptyAll = Buffer.concat([
            buildParse('all_txt', 'SELECT id FROM orm_pg_users WHERE id = ALL($1) ORDER BY id', []),
            buildBind('p_all', 'all_txt', ['{}'], [0], [0]),
            buildExecute('p_all', 0),
            buildSync()
        ]);
        const emptyAllMsgs = await sendAndWait(socket, emptyAll);
        expect(emptyAllMsgs.find(m => m.type === 'E')).toBeUndefined();
        expect(emptyAllMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([['1'], ['2'], ['3'], ['4']]);

        // 3. Binary-format array parameter (int4[] with NULL element and values [2, 4])
        const binBuf = encodeBinaryInt4Array([2, null, 4]);
        const binQuery = Buffer.concat([
            buildParse('any_bin', 'SELECT id, name FROM orm_pg_users WHERE id = ANY($1) ORDER BY id', []),
            buildBind('p_bin', 'any_bin', [binBuf], [1], [0]),
            buildExecute('p_bin', 0),
            buildSync()
        ]);
        const binMsgs = await sendAndWait(socket, binQuery);
        expect(binMsgs.find(m => m.type === 'E')).toBeUndefined();
        expect(binMsgs.filter(m => m.type === 'D').map(m => m.values)).toEqual([
            ['2', 'bob'],
            ['4', 'dave']
        ]);

        // 4. Binary-format empty array (ndim = 0)
        const binEmptyBuf = encodeBinaryInt4Array([]);
        const binEmptyQuery = Buffer.concat([
            buildBind('p_bin_empty', 'any_bin', [binEmptyBuf], [1], [0]),
            buildExecute('p_bin_empty', 0),
            buildSync()
        ]);
        const binEmptyMsgs = await sendAndWait(socket, binEmptyQuery);
        expect(binEmptyMsgs.find(m => m.type === 'E')).toBeUndefined();
        expect(binEmptyMsgs.filter(m => m.type === 'D')).toEqual([]);

        // 5. SQL NULL array parameter -> yields UNKNOWN -> 0 rows
        const nullArrQuery = Buffer.concat([
            buildBind('p_null', 'any_bin', [null], [0], [0]),
            buildExecute('p_null', 0),
            buildSync()
        ]);
        const nullArrMsgs = await sendAndWait(socket, nullArrQuery);
        expect(nullArrMsgs.find(m => m.type === 'E')).toBeUndefined();
        expect(nullArrMsgs.filter(m => m.type === 'D')).toEqual([]);
    });

    test('PhysicalDistinct handles work_mem spilling, canonical rich-type dedup, early LIMIT cleanup, and cancellation', async () => {
        const rows = [];
        // 60 distinct logical tuples repeated 4 times each (240 rows total), exercising rich types + NULL=NULL
        for (let rep = 0; rep < 4; rep++) {
            for (let i = 0; i < 60; i++) {
                const decStr = rep % 2 === 0 ? `${i}.5` : `${i}.500`;
                const tsStr = rep % 2 === 0
                    ? `2024-06-${String((i % 28) + 1).padStart(2, '0')}T10:00:00`
                    : `2024-06-${String((i % 28) + 1).padStart(2, '0')}T10:00:00.000000`;
                const jbObj = rep % 2 === 0 ? { a: i, b: 'x' } : { b: 'x', a: i };
                const projected = i === 0
                    ? [null, null, null, null, null, null]
                    : [
                        new Decimal(decStr),
                        new DateValue(`2024-06-${String((i % 28) + 1).padStart(2, '0')}`),
                        new TimestampValue(tsStr),
                        new UuidValue(`550e8400-e29b-41d4-a716-${String(i).padStart(12, '0')}`),
                        new JsonbValue(jbObj),
                        new ArrayValue([i, i % 3 === 0 ? null : i + 1], 'INTEGER')
                    ];
                rows.push({ _projected: projected, _sourceRow: [i] });
            }
        }

        const makeChild = () => ({
            async *execute() {
                for (const r of rows) {
                    yield r;
                }
            }
        });

        const serializeRow = (r) => r._projected.map(v => (v === null ? 'NULL' : v.toString())).join('|');

        // In-memory execution
        const memNode = new PhysicalDistinct(makeChild());
        const memOut = [];
        for await (const r of memNode.execute({ workMem: 16 * 1024 * 1024 })) {
            memOut.push(r);
        }
        expect(memNode.lastExecutionStats.spilled).toBe(false);
        expect(memNode.lastExecutionStats.inputRows).toBe(240);
        expect(memNode.lastExecutionStats.distinctRows).toBe(60);
        expect(memOut).toHaveLength(60);

        // Spilled execution under tight work_mem (2KB)
        const spillNode = new PhysicalDistinct(makeChild());
        const spillOut = [];
        for await (const r of spillNode.execute({ workMem: 2048 })) {
            spillOut.push(r);
        }
        expect(spillNode.lastExecutionStats.spilled).toBe(true);
        expect(spillNode.lastExecutionStats.partitions).toBe(16);
        expect(spillNode.lastExecutionStats.distinctRows).toBe(60);
        expect(fsSync.existsSync(spillNode.lastExecutionStats.spillDir)).toBe(false);
        expect(spillOut.map(serializeRow).sort()).toEqual(memOut.map(serializeRow).sort());

        // Early break (LIMIT 5) still removes temporary spill directory
        const earlyNode = new PhysicalDistinct(makeChild());
        const first5 = [];
        for await (const r of earlyNode.execute({ workMem: 2048 })) {
            first5.push(r);
            if (first5.length === 5) break;
        }
        expect(first5).toHaveLength(5);
        expect(earlyNode.lastExecutionStats.spilled).toBe(true);
        expect(fsSync.existsSync(earlyNode.lastExecutionStats.spillDir)).toBe(false);

        // Cancellation mid-stream throws SQLSTATE 57014 and cleans up spill directory
        const abortController = new AbortController();
        const cancelSession = { activeQueryController: abortController };
        const cancelNode = new PhysicalDistinct({
            async *execute() {
                for (let idx = 0; idx < 320; idx++) {
                    if (idx === 150) abortController.abort(createUserCancelError());
                    yield rows[idx % rows.length];
                }
            }
        });
        await expect(async () => {
            for await (const _ of cancelNode.execute({ workMem: 2048, session: cancelSession })) { // eslint-disable-line no-unused-vars
                // consume
            }
        }).rejects.toMatchObject({ sqlState: '57014' });
        if (cancelNode.lastExecutionStats?.spillDir) {
            expect(fsSync.existsSync(cancelNode.lastExecutionStats.spillDir)).toBe(false);
        }
    });

    test('SQLSTATE codes and PlanCache key separation for DISTINCT, NULLS FIRST/LAST, USING, and ANY(array)', async () => {
        const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

        await expect(runSql('CREATE INDEX idx_bad_am ON orm_pg_users USING hash (name)', session))
            .rejects.toMatchObject({
                sqlState: '0A000',
                message: 'access method "hash" is not supported'
            });

        await expect(runSql('SELECT DISTINCT name FROM orm_pg_users ORDER BY id', session))
            .rejects.toMatchObject({ sqlState: '42P10' });

        await expect(runSql('SELECT 1 = ANY(42)', session))
            .rejects.toMatchObject({ sqlState: '42809' });

        const binder = new Binder(catalog, ['public']);
        const boundPlain = binder.bind(parseSql('SELECT name FROM orm_pg_users ORDER BY name ASC NULLS LAST'));
        const boundDistinct = binder.bind(parseSql('SELECT DISTINCT name FROM orm_pg_users ORDER BY name ASC NULLS LAST'));
        const boundNullsFirst = binder.bind(parseSql('SELECT name FROM orm_pg_users ORDER BY name ASC NULLS FIRST'));

        const keyPlain = analyzeAndKeyBoundNode(boundPlain).key;
        const keyDistinct = analyzeAndKeyBoundNode(boundDistinct).key;
        const keyNullsFirst = analyzeAndKeyBoundNode(boundNullsFirst).key;

        expect(keyPlain).not.toBe(keyDistinct);
        expect(keyPlain).not.toBe(keyNullsFirst);
        expect(keyDistinct).not.toBe(keyNullsFirst);
    });
});
