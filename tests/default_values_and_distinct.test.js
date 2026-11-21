import fs from 'fs';
import os from 'os';
import path from 'path';
import { EventEmitter } from 'events';
import parseSql from '../parser/index.js';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { evaluateColumnDefault, validateColumnDefaults } from '../execution-engine/DefaultUtils.js';
import { validateAndCastValue, toStorageRow } from '../execution-engine/ValueUtils.js';
import { buildRowKey } from '../storage/lsm/keyUtils.js';
import { encodeVersionedKey } from '../storage/lsm/mvccUtils.js';

/**
 * In-memory mock TCP socket for driving ProtocolHandler without binding real ports.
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
                    values.push(Buffer.from(payload.subarray(p, p + len)).toString('utf8'));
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

function buildBind(portalName, stmtName, params = []) {
    const parts = [
        Buffer.from(`${portalName}\0`, 'utf8'),
        Buffer.from(`${stmtName}\0`, 'utf8'),
        Buffer.from([0, 0])
    ];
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

    parts.push(Buffer.from([0, 0]));
    const body = Buffer.concat(parts);
    const header = Buffer.alloc(5);
    header[0] = 'B'.charCodeAt(0);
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

function delay(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

async function sendAndCollect(socket, buffer, expectedZCount = 1, timeoutMs = 5000) {
    return new Promise((resolve, reject) => {
        const collected = [];
        let settled = false;

        const finish = (err, result) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            socket.off('written', onWritten);
            if (err) reject(err);
            else resolve(result);
        };

        const timer = setTimeout(() => finish(new Error('Timed out waiting for ProtocolHandler response')), timeoutMs);

        const onWritten = () => {
            collected.push(socket.drain());
            const msgs = parseBackendMessages(Buffer.concat(collected));
            if (msgs.filter(m => m.type === 'Z').length >= expectedZCount) {
                finish(null, msgs);
            }
        };

        socket.on('written', onWritten);
        socket.emit('data', buffer);
    });
}

describe('PR 10 (#134): Column Defaults Persistence, PgJDBC Timestamps, Comma Joins & Aggregate DISTINCT', () => {
    let tempDir;
    let executeSql;
    let shutdown;
    let ProtocolHandler;
    let QueryProxy;

    async function queryExec(sql, session = { transaction: null, searchPath: ['public'] }, params = null, paramTypes = []) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session, params, paramTypes);
        return JSON.parse(raw.replace(/\0$/, ''));
    }

    function queryProxy(sql, session, options = {}) {
        return new Promise((resolve, reject) => {
            QueryProxy.execute(sql, session, (err, res) => (err ? reject(err) : resolve(res)), options);
        });
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-pr10-'));
        process.env.DATA_DIR = tempDir;

        const engine = await import('../execution-engine/index.js');
        executeSql = engine.default;
        shutdown = engine.shutdown;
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

    describe('1. MANIFEST Persistence & Compaction for Column DEFAULT Expressions', () => {
        test('persists literal, BigInt, cast, NULL, and dynamic temporal defaults across DatabaseManager close/reopen and compactManifest()', async () => {
            const persistDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-pr10-manifest-'));
            const ddl = `
                CREATE TABLE tpcc_cust (
                    c_id INTEGER PRIMARY KEY,
                    c_status VARCHAR(16) NOT NULL DEFAULT 'active',
                    c_credit INTEGER DEFAULT -10,
                    c_big BIGINT DEFAULT 9007199254740993,
                    c_balance NUMERIC(12, 2) DEFAULT 0::numeric,
                    c_since TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    c_updated TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    c_delivery TIMESTAMP NULL DEFAULT NULL
                );
            `;

            /**
             * Inserts a row using only `c_id`, evaluating all omitted column defaults dynamically
             * against the given `DatabaseManager` instance.
             */
            const insertWithDefaults = async (db, cId) => {
                const table = db.catalog.resolveTable('public', 'tpcc_cust');
                const binder = new Binder(db.catalog, ['public']);
                const bound = binder.bind(parseSql(`INSERT INTO tpcc_cust (c_id) VALUES (${cId});`));
                const row = bound.values[0].map((expr, idx) => {
                    const rawVal = expr.type === 'BoundDefault'
                        ? evaluateColumnDefault(table.columns[idx], db.tables, null)
                        : expr.value;
                    return validateAndCastValue(rawVal, table.columns[idx]);
                });
                const commitTs = await db.txManager.allocateCommitTs();
                const rowKey = buildRowKey('tpcc_cust', `l${String(cId).padStart(8, '0')}`, 'public');
                await db.unifiedWal.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: encodeVersionedKey(rowKey, commitTs), value: toStorageRow(row) }]]
                ]));
                db.txManager.publishCommitTs(commitTs);
                return row;
            };

            let firstRow;
            let secondRow;
            let thirdRow;

            try {
                // Phase 1: Create table with defaults and insert first row
                const dm1 = new DatabaseManager(persistDir);
                await dm1.open();
                try {
                    const db1 = dm1.getDatabase(DEFAULT_DATABASE);
                    const ast = parseSql(ddl);
                    const cols = ast.expressions.filter(e => e.type === 'COLUMN_DEFINITION');
                    validateColumnDefaults(cols, db1.catalog, db1.tables, null);
                    await db1.catalog.createTable('public', 'tpcc_cust', cols);
                    firstRow = await insertWithDefaults(db1, 1);
                } finally {
                    await dm1.closeAll();
                }

                await delay(25);

                // Phase 2: Reopen from raw MANIFEST replay, verify defaults survive & evaluate dynamically, then compactManifest()
                const dm2 = new DatabaseManager(persistDir);
                await dm2.open();
                try {
                    const db2 = dm2.getDatabase(DEFAULT_DATABASE);
                    const tbl2 = db2.catalog.resolveTable('public', 'tpcc_cust');
                    expect(tbl2).not.toBeNull();
                    expect(tbl2.getColumn('c_status').hasDefault).toBe(true);
                    expect(tbl2.getColumn('c_big').hasDefault).toBe(true);
                    expect(tbl2.getColumn('c_since').hasDefault).toBe(true);
                    expect(tbl2.getColumn('c_since').defaultExpr.functionName).toBe('CURRENT_TIMESTAMP');
                    expect(tbl2.getColumn('c_updated').defaultExpr.functionName.toUpperCase()).toBe('NOW');
                    expect(tbl2.getColumn('c_delivery').hasDefault).toBe(true);
                    expect(tbl2.getColumn('c_delivery').defaultExpr.value).toBeNull();

                    secondRow = await insertWithDefaults(db2, 2);
                    expect(secondRow[1]).toBe('active');
                    expect(secondRow[2]).toBe(-10);
                    expect(secondRow[3]).toBe(9007199254740993n);
                    expect(secondRow[4].toString()).toBe('0');
                    expect(secondRow[7]).toBeNull();
                    // CURRENT_TIMESTAMP and NOW() must evaluate dynamically after restart
                    expect(secondRow[5].toString() > firstRow[5].toString()).toBe(true);
                    expect(secondRow[6].toString() > firstRow[6].toString()).toBe(true);

                    await db2.catalog.compactManifest();
                } finally {
                    await dm2.closeAll();
                }

                await delay(25);

                // Phase 3: Reopen after compactManifest(), verify defaults STILL survive & evaluate dynamically
                const dm3 = new DatabaseManager(persistDir);
                await dm3.open();
                try {
                    const db3 = dm3.getDatabase(DEFAULT_DATABASE);
                    const tbl3 = db3.catalog.resolveTable('public', 'tpcc_cust');
                    expect(tbl3.getColumn('c_status').hasDefault).toBe(true);
                    expect(tbl3.getColumn('c_big').hasDefault).toBe(true);
                    expect(tbl3.getColumn('c_since').hasDefault).toBe(true);
                    expect(tbl3.getColumn('c_updated').hasDefault).toBe(true);
                    expect(tbl3.getColumn('c_delivery').hasDefault).toBe(true);

                    thirdRow = await insertWithDefaults(db3, 3);
                    expect(thirdRow[1]).toBe('active');
                    expect(thirdRow[2]).toBe(-10);
                    expect(thirdRow[3]).toBe(9007199254740993n);
                    expect(thirdRow[4].toString()).toBe('0');
                    expect(thirdRow[7]).toBeNull();
                    expect(thirdRow[5].toString() > secondRow[5].toString()).toBe(true);
                    expect(thirdRow[6].toString() > secondRow[6].toString()).toBe(true);
                } finally {
                    await dm3.closeAll();
                }
            } finally {
                if (fs.existsSync(persistDir)) {
                    fs.rmSync(persistDir, { recursive: true, force: true });
                }
            }
        });
    });

    describe('2. Extended Query Protocol (ProtocolHandler / QueryProxy) with PgJDBC Timestamps, Comma Joins, and COUNT(DISTINCT)', () => {
        test('accepts PgJDBC-formatted timestamp parameters (+01, nanoseconds, Z) via Extended Query Parse/Bind/Execute', async () => {
            const session = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
            await queryExec('DROP TABLE IF EXISTS pgjdbc_orders;', session);
            await queryExec(
                'CREATE TABLE pgjdbc_orders (o_id INTEGER PRIMARY KEY, o_entry_d TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, o_tz TIMESTAMPTZ, o_delivery_d TIMESTAMP NULL DEFAULT NULL);',
                session
            );

            const socket = new MockSocket();
            const handler = new ProtocolHandler(
                socket,
                (q, cb, opts) => QueryProxy.execute(q, session, cb, opts),
                session
            );
            expect(handler).toBeDefined();
            socket.emit('data', buildStartupMessage('postgres'));
            socket.drain();

            // 1) Unspecified OID (0) with pgjdbc text timestamp '2026-11-21 10:28:00.123+01' into TIMESTAMP & TIMESTAMPTZ
            const insert1 = Buffer.concat([
                buildParse('ins_ts_1', 'INSERT INTO pgjdbc_orders (o_id, o_entry_d, o_tz) VALUES ($1, $2, $3);', [23, 0, 0]),
                buildDescribe('S', 'ins_ts_1'),
                buildBind('p1', 'ins_ts_1', ['1', '2026-11-21 10:28:00.123+01', '2026-11-21 10:28:00.123+01']),
                buildExecute('p1'),
                buildSync()
            ]);
            const msgs1 = await sendAndCollect(socket, insert1);
            expect(msgs1.find(m => m.type === 'E')).toBeUndefined();
            const paramDesc1 = msgs1.find(m => m.type === 't');
            expect(paramDesc1.paramOids).toEqual([23, 1114, 1184]);

            // 2) Explicit TIMESTAMPTZ OID (1184) sent by pgjdbc setTimestamp into a TIMESTAMP column + nanosecond fraction
            const insert2 = Buffer.concat([
                buildParse('ins_ts_2', 'INSERT INTO pgjdbc_orders (o_id, o_entry_d, o_tz) VALUES ($1, $2, $3);', [23, 1184, 1114]),
                buildBind('p2', 'ins_ts_2', ['2', '2026-11-21 10:28:00.123456789+01', '2026-11-21 10:28:00.123456789Z']),
                buildExecute('p2'),
                buildSync()
            ]);
            const msgs2 = await sendAndCollect(socket, insert2);
            expect(msgs2.find(m => m.type === 'E')).toBeUndefined();

            // 3) Omitting o_entry_d triggers DEFAULT CURRENT_TIMESTAMP; o_delivery_d defaults to NULL
            const insert3 = Buffer.concat([
                buildParse('ins_ts_3', 'INSERT INTO pgjdbc_orders (o_id) VALUES ($1);', [23]),
                buildBind('p3', 'ins_ts_3', ['3']),
                buildExecute('p3'),
                buildSync()
            ]);
            const msgs3 = await sendAndCollect(socket, insert3);
            expect(msgs3.find(m => m.type === 'E')).toBeUndefined();

            const selectAll = Buffer.concat([
                buildParse('sel_all', 'SELECT o_id, o_entry_d, o_tz, o_delivery_d FROM pgjdbc_orders ORDER BY o_id;'),
                buildBind('ps', 'sel_all', []),
                buildExecute('ps'),
                buildSync()
            ]);
            const selMsgs = await sendAndCollect(socket, selectAll);
            const dataRows = selMsgs.filter(m => m.type === 'D').map(m => m.values);
            expect(dataRows).toHaveLength(3);
            expect(dataRows[0]).toEqual(['1', '2026-11-21T10:28:00.123000', '2026-11-21T09:28:00.123Z', null]);
            expect(dataRows[1]).toEqual(['2', '2026-11-21T09:28:00.123000', '2026-11-21T10:28:00.123Z', null]);
            expect(dataRows[2][0]).toBe('3');
            expect(dataRows[2][1]).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}$/);
            expect(dataRows[2][3]).toBeNull();

            await queryExec('DROP TABLE IF EXISTS pgjdbc_orders;', session);
        });

        test('executes parameterized TATP comma join and TPC-C StockLevel COUNT(DISTINCT (s_i_id)) via QueryProxy & ProtocolHandler', async () => {
            const session = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
            await queryExec('DROP TABLE IF EXISTS p_sf;', session);
            await queryExec('DROP TABLE IF EXISTS p_cf;', session);
            await queryExec('DROP TABLE IF EXISTS p_ol;', session);
            await queryExec('DROP TABLE IF EXISTS p_st;', session);

            await queryExec('CREATE TABLE p_sf (s_id INTEGER, sf_type INTEGER, is_active INTEGER);', session);
            await queryExec('CREATE TABLE p_cf (s_id INTEGER, sf_type INTEGER, start_time INTEGER, end_time INTEGER, numberx VARCHAR(15));', session);
            await queryExec('INSERT INTO p_sf VALUES (1, 1, 1), (1, 2, 1), (2, 1, 0);', session);
            await queryExec("INSERT INTO p_cf VALUES (1, 1, 0, 8, '555-1111'), (1, 1, 8, 16, '555-2222'), (1, 2, 8, 16, '555-3333');", session);

            const tatpSql =
                'SELECT cf.numberx FROM p_sf AS sf, p_cf AS cf ' +
                'WHERE sf.s_id = $1 AND sf.sf_type = $2 AND sf.is_active = 1 ' +
                'AND cf.s_id = sf.s_id AND cf.sf_type = sf.sf_type ' +
                'AND cf.start_time <= $3 AND $4 < cf.end_time;';

            const tatpDesc = QueryProxy.describeStatement(tatpSql, session, []);
            expect(tatpDesc.paramOids).toEqual([23, 23, 23, 23]);
            expect(tatpDesc.resultFields.map(f => f.name)).toEqual(['numberx']);

            const tatpRes = await queryProxy(tatpSql, session, {
                params: [
                    { value: '1', oid: 0, format: 0, dataType: null },
                    { value: '1', oid: 0, format: 0, dataType: null },
                    { value: '8', oid: 0, format: 0, dataType: null },
                    { value: '8', oid: 0, format: 0, dataType: null }
                ],
                paramOids: []
            });
            expect(tatpRes.rows).toEqual([['555-2222']]);

            // TPC-C StockLevel parameterized comma join + COUNT(DISTINCT (s_i_id)) over ProtocolHandler
            await queryExec('CREATE TABLE p_ol (ol_w_id INTEGER, ol_d_id INTEGER, ol_o_id INTEGER, ol_i_id INTEGER);', session);
            await queryExec('CREATE TABLE p_st (s_w_id INTEGER, s_i_id INTEGER, s_quantity INTEGER);', session);
            await queryExec('INSERT INTO p_ol VALUES (1, 1, 100, 10), (1, 1, 101, 10), (1, 1, 102, 20), (1, 1, 103, 30);', session);
            await queryExec('INSERT INTO p_st VALUES (1, 10, 5), (1, 20, 7), (1, 30, 40);', session);

            const stockLevelSql =
                'SELECT COUNT(DISTINCT (s_i_id)) AS stock_count FROM p_ol, p_st ' +
                'WHERE ol_w_id = $1 AND ol_d_id = $2 AND ol_o_id < $3 AND ol_o_id >= $4 ' +
                'AND s_w_id = $5 AND s_i_id = ol_i_id AND s_quantity < $6;';

            const socket = new MockSocket();
            new ProtocolHandler(
                socket,
                (q, cb, opts) => QueryProxy.execute(q, session, cb, opts),
                session
            );
            socket.emit('data', buildStartupMessage('postgres'));
            socket.drain();

            const wireBuf = Buffer.concat([
                buildParse('stock_lvl', stockLevelSql, [23, 23, 23, 23, 23, 23]),
                buildBind('psl', 'stock_lvl', ['1', '1', '110', '100', '1', '15']),
                buildExecute('psl'),
                buildSync()
            ]);
            const wireMsgs = await sendAndCollect(socket, wireBuf);
            expect(wireMsgs.find(m => m.type === 'E')).toBeUndefined();
            const stockRows = wireMsgs.filter(m => m.type === 'D').map(m => m.values);
            expect(stockRows).toEqual([['2']]);

            await queryExec('DROP TABLE IF EXISTS p_sf;', session);
            await queryExec('DROP TABLE IF EXISTS p_cf;', session);
            await queryExec('DROP TABLE IF EXISTS p_ol;', session);
            await queryExec('DROP TABLE IF EXISTS p_st;', session);
        });

        test('emits accurate PostgreSQL SQLSTATE codes for default & aggregate DISTINCT errors', async () => {
            const session = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
            await queryExec('DROP TABLE IF EXISTS sqlstate_t;', session);
            await queryExec('CREATE TABLE sqlstate_t (id INTEGER PRIMARY KEY, label TEXT NOT NULL DEFAULT \'x\');', session);

            await expect(queryProxy('CREATE TABLE bad_null (a INTEGER NULL NOT NULL);', session))
                .rejects.toMatchObject({ code: '42601' });

            await expect(queryProxy("CREATE TABLE bad_def (a INTEGER DEFAULT 'abc');", session))
                .rejects.toMatchObject({ code: '42804' });

            await expect(queryProxy('CREATE TABLE bad_ref (a INTEGER, b INTEGER DEFAULT a);', session))
                .rejects.toMatchObject({ code: '0A000' });

            await expect(queryProxy('INSERT INTO sqlstate_t (id, label) VALUES (1, NULL);', session))
                .rejects.toMatchObject({ code: '23502' });

            await expect(queryProxy('SELECT COUNT(DISTINCT *) FROM sqlstate_t;', session))
                .rejects.toMatchObject({ code: '42601' });

            await expect(queryProxy('SELECT ABS(DISTINCT id) FROM sqlstate_t;', session))
                .rejects.toMatchObject({ code: '42809' });

            await queryExec('DROP TABLE IF EXISTS sqlstate_t;', session);
        });
    });

    describe('5. Connected Greedy Multi-Way Join Ordering', () => {
        test('reorders disconnected 4-table comma joins to anchor on PK filter and eliminates CROSS joins while preserving LEFT JOIN semantics', async () => {
            const session = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
            await queryExec('DROP TABLE IF EXISTS gj_a;', session);
            await queryExec('DROP TABLE IF EXISTS gj_b;', session);
            await queryExec('DROP TABLE IF EXISTS gj_c;', session);
            await queryExec('DROP TABLE IF EXISTS gj_d;', session);

            await queryExec('CREATE TABLE gj_a (id INTEGER PRIMARY KEY, val TEXT);', session);
            await queryExec('CREATE TABLE gj_b (id INTEGER PRIMARY KEY, a_id INTEGER, val TEXT);', session);
            await queryExec('CREATE TABLE gj_c (id INTEGER PRIMARY KEY, b_id INTEGER, val TEXT);', session);
            await queryExec('CREATE TABLE gj_d (id INTEGER PRIMARY KEY, c_id INTEGER, val TEXT);', session);

            await queryExec("INSERT INTO gj_a VALUES (1, 'a1'), (2, 'a2');", session);
            await queryExec("INSERT INTO gj_b VALUES (10, 1, 'b1');", session);
            await queryExec("INSERT INTO gj_c VALUES (100, 10, 'c1'), (200, 20, 'c2');", session);
            await queryExec("INSERT INTO gj_d VALUES (1000, 100, 'd1');", session);

            // Disconnected FROM order (d, b, a, c) must anchor on gj_a (PK eq) and produce zero CROSS joins
            const planRes = await queryProxy(
                'EXPLAIN SELECT a.val, d.val FROM gj_d d, gj_b b, gj_a a, gj_c c WHERE c.b_id = b.id AND d.c_id = c.id AND b.a_id = a.id AND a.id = 1;',
                session
            );
            const planText = planRes.rows.map(r => r[0]).join('\n');
            expect(planText).toContain('PkScan [gj_a AS a (id)]');
            expect(planText).not.toContain('(CROSS)');

            const res = await queryProxy(
                'SELECT a.val, d.val FROM gj_d d, gj_b b, gj_a a, gj_c c WHERE c.b_id = b.id AND d.c_id = c.id AND b.a_id = a.id AND a.id = 1;',
                session
            );
            expect(res.rows).toEqual([['a1', 'd1']]);

            // Outer join embedded in a 3-table chain must preserve unmatched NULL rows (never push IS NULL into nullable side)
            const outerRes = await queryProxy(
                'SELECT a.id, b.val, c.val FROM gj_c c, gj_a a LEFT JOIN gj_b b ON a.id = b.a_id WHERE c.id = 200 AND b.val IS NULL ORDER BY a.id;',
                session
            );
            expect(outerRes.rows).toEqual([[2, null, 'c2']]);

            await queryExec('DROP TABLE IF EXISTS gj_a;', session);
            await queryExec('DROP TABLE IF EXISTS gj_b;', session);
            await queryExec('DROP TABLE IF EXISTS gj_c;', session);
            await queryExec('DROP TABLE IF EXISTS gj_d;', session);
        });
    });
});
