import fs from 'fs';
import os from 'os';
import path from 'path';
import { Catalog } from '../catalog/index.js';

/**
 * Wraps a client payload into a PgWire frontend frame: [type(1B)][length(4B)][payload].
 * @param {string} type
 * @param {Buffer} payload
 * @returns {Buffer}
 */
function buildClientFrame(type, payload) {
    const header = Buffer.alloc(5);
    header.write(type, 0);
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Fake socket used to drive ProtocolHandler frames in-process without opening TCP ports.
 */
class FakeSocket {
    constructor() {
        this.listeners = new Map();
        this.chunks = [];
        this.ended = false;
    }

    on(event, fn) {
        this.listeners.set(event, fn);
    }

    write(buf) {
        this.chunks.push(Buffer.from(buf));
        return true;
    }

    end() {
        this.ended = true;
    }

    clearWrites() {
        this.chunks = [];
    }
}

/**
 * Decodes framed backend messages accumulated in FakeSocket.
 * @param {Buffer[]} chunks
 * @returns {Array<{ type: string, length: number, payload: Buffer }>}
 */
function parseBackendFrames(chunks) {
    const buf = Buffer.concat(chunks);
    const messages = [];
    let offset = 0;
    while (offset < buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        const payload = buf.subarray(offset + 5, offset + 1 + length);
        messages.push({ type, length, payload });
        offset += 1 + length;
    }
    return messages;
}

/**
 * Builds a Parse ('P') client frame.
 * @param {string} stmtName
 * @param {string} sql
 * @param {number[]} [paramOids=[]]
 * @returns {Buffer}
 */
function buildParseMsg(stmtName, sql, paramOids = []) {
    const nameBuf = Buffer.from(stmtName + '\0', 'utf8');
    const sqlBuf = Buffer.from(sql + '\0', 'utf8');
    const oidsBuf = Buffer.alloc(2 + paramOids.length * 4);
    oidsBuf.writeInt16BE(paramOids.length, 0);
    for (let i = 0; i < paramOids.length; i++) {
        oidsBuf.writeUInt32BE(paramOids[i], 2 + i * 4);
    }
    return buildClientFrame('P', Buffer.concat([nameBuf, sqlBuf, oidsBuf]));
}

/**
 * Builds a Bind ('B') client frame with text parameters.
 * @param {string} portalName
 * @param {string} stmtName
 * @param {Array<string|number|bigint|null>} params
 * @returns {Buffer}
 */
function buildBindMsg(portalName, stmtName, params = []) {
    const pBuf = Buffer.from(portalName + '\0', 'utf8');
    const sBuf = Buffer.from(stmtName + '\0', 'utf8');
    const fcBuf = Buffer.alloc(2);
    fcBuf.writeInt16BE(0, 0);

    const paramParts = [];
    const numParamsBuf = Buffer.alloc(2);
    numParamsBuf.writeInt16BE(params.length, 0);
    paramParts.push(numParamsBuf);

    for (const val of params) {
        if (val === null || val === undefined) {
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeInt32BE(-1, 0);
            paramParts.push(lenBuf);
        } else {
            const data = Buffer.from(String(val), 'utf8');
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeInt32BE(data.length, 0);
            paramParts.push(lenBuf, data);
        }
    }

    const rfcBuf = Buffer.alloc(2);
    rfcBuf.writeInt16BE(0, 0);

    return buildClientFrame(
        'B',
        Buffer.concat([pBuf, sBuf, fcBuf, ...paramParts, rfcBuf])
    );
}

/**
 * Builds an Execute ('E') client frame.
 * @param {string} [portalName='']
 * @param {number} [maxRows=0]
 * @returns {Buffer}
 */
function buildExecuteMsg(portalName = '', maxRows = 0) {
    const pBuf = Buffer.from(portalName + '\0', 'utf8');
    const maxBuf = Buffer.alloc(4);
    maxBuf.writeInt32BE(maxRows, 0);
    return buildClientFrame('E', Buffer.concat([pBuf, maxBuf]));
}

/**
 * Builds a Sync ('S') client frame.
 * @returns {Buffer}
 */
function buildSyncMsg() {
    return buildClientFrame('S', Buffer.alloc(0));
}

/**
 * Decodes a DataRow ('D') payload into an array of UTF-8 strings (or null).
 * @param {Buffer} payload
 * @returns {Array<string|null>}
 */
function decodeDataRowText(payload) {
    const count = payload.readInt16BE(0);
    let offset = 2;
    const cols = [];
    for (let i = 0; i < count; i++) {
        const len = payload.readInt32BE(offset);
        offset += 4;
        if (len === -1) {
            cols.push(null);
        } else {
            cols.push(payload.toString('utf8', offset, offset + len));
            offset += len;
        }
    }
    return cols;
}

describe('PR 8: Foreign Keys, Table-Level CONSTRAINTs, FLOAT Aliases, SQL Comments & SmallBank', () => {
    let tempDir;
    let getDatabaseManager;
    let ProtocolHandler;
    let QueryProxy;

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-fk-smallbank-'));
        process.env.DATA_DIR = tempDir;

        const engineMod = await import('../execution-engine/index.js');
        getDatabaseManager = engineMod.getDatabaseManager;
        const protoMod = await import('../networking/pgwire/ProtocolHandler.js');
        ProtocolHandler = protoMod.ProtocolHandler;
        const proxyMod = await import('../networking/pgwire/QueryProxy.js');
        QueryProxy = proxyMod.QueryProxy;
    });

    afterAll(async () => {
        const dbManager = getDatabaseManager();
        await dbManager.closeAll();
        fs.rmSync(tempDir, { recursive: true, force: true });
    });

    /**
     * Executes a SQL statement through QueryProxy and resolves with the result or rejects with the classified error.
     * @param {string} sql
     * @param {Object} session
     * @param {Object} [options={}]
     * @returns {Promise<any>}
     */
    function execProxy(sql, session, options = {}) {
        return new Promise((resolve, reject) => {
            QueryProxy.execute(
                sql,
                session,
                (err, res) => {
                    if (err) reject(err);
                    else resolve(res);
                },
                options
            );
        });
    }

    describe('1. SQL Comments & FLOAT Aliases', () => {
        test('handles single-line (--), block (/* */), nested block comments, and comment-only queries', async () => {
            const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

            // Comment-only query returns empty result cleanly
            const emptyRes = await execProxy('-- just a comment\n/* and a block /* nested */ comment */', session);
            expect(emptyRes).toEqual([]);

            // Unterminated block comment throws SQLSTATE 42601
            await expect(execProxy('SELECT 1 /* unclosed comment', session)).rejects.toMatchObject({
                code: '42601'
            });
        });

        test('maps FLOAT, FLOAT(p), FLOAT4, FLOAT8, REAL, DOUBLE, DOUBLE PRECISION with correct OIDs and SQLSTATEs', async () => {
            const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

            await expect(execProxy('CREATE TABLE bad_flt (v FLOAT(0));', session)).rejects.toMatchObject({
                code: '22023'
            });
            await expect(execProxy('CREATE TABLE bad_flt (v FLOAT(54));', session)).rejects.toMatchObject({
                code: '22023'
            });

            await execProxy(
                'CREATE TABLE flt_meta (a FLOAT, b FLOAT(24), c FLOAT4, d FLOAT8, e DOUBLE, f REAL);',
                session
            );
            const desc = QueryProxy.describeStatement('SELECT a, b, c, d, e, f FROM flt_meta;', session);
            expect(desc.resultFields.map(f => f.typeOid)).toEqual([701, 701, 700, 701, 701, 700]);
            await execProxy('DROP TABLE flt_meta;', session);
        });
    });

    describe('2. DDL SQLSTATE Validation (42830, 42P16, 42703, 42804, 2BP01)', () => {
        test('rejects invalid foreign key and primary key definitions with exact PostgreSQL SQLSTATE codes', async () => {
            const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

            await execProxy('CREATE TABLE parent_no_pk (id INTEGER, code TEXT);', session);

            // 42830: parent has no primary key when refColumns omitted
            await expect(
                execProxy('CREATE TABLE child_bad1 (id INTEGER REFERENCES parent_no_pk);', session)
            ).rejects.toMatchObject({ code: '42830' });

            // 42830: referenced parent column is neither PRIMARY KEY nor UNIQUE
            await expect(
                execProxy('CREATE TABLE child_bad2 (id INTEGER, FOREIGN KEY (id) REFERENCES parent_no_pk (id));', session)
            ).rejects.toMatchObject({ code: '42830' });

            await execProxy('CREATE TABLE parent_pk (id INTEGER PRIMARY KEY, label TEXT);', session);

            // 42804: incompatible types (TEXT referencing INTEGER)
            await expect(
                execProxy('CREATE TABLE child_bad_type (pid TEXT REFERENCES parent_pk (id));', session)
            ).rejects.toMatchObject({ code: '42804' });

            // 42P16: multiple primary keys (column-level + table-level)
            await expect(
                execProxy(
                    'CREATE TABLE dup_pk (id INTEGER PRIMARY KEY, name TEXT, CONSTRAINT pk_dup PRIMARY KEY (id));',
                    session
                )
            ).rejects.toMatchObject({ code: '42P16' });

            // 42703: nonexistent column in table-level PRIMARY KEY or FOREIGN KEY
            await expect(
                execProxy('CREATE TABLE missing_pk_col (id INTEGER, PRIMARY KEY (nope));', session)
            ).rejects.toMatchObject({ code: '42703' });

            await expect(
                execProxy('CREATE TABLE missing_fk_col (id INTEGER, FOREIGN KEY (nope) REFERENCES parent_pk (id));', session)
            ).rejects.toMatchObject({ code: '42703' });

            // Create valid child and verify DROP TABLE without CASCADE fails with 2BP01
            await execProxy(
                'CREATE TABLE valid_child (cid INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent_pk (id));',
                session
            );
            await expect(execProxy('DROP TABLE parent_pk;', session)).rejects.toMatchObject({
                code: '2BP01'
            });

            // DROP TABLE ... CASCADE succeeds and removes the FK from valid_child
            await execProxy('DROP TABLE parent_pk CASCADE;', session);
            await execProxy('DROP TABLE valid_child;', session);
            await execProxy('DROP TABLE parent_no_pk;', session);
        });
    });

    describe('3. Catalog MANIFEST Persistence & Crash Recovery of Foreign Keys', () => {
        test('persists foreignKeys and primaryKeyConstraintName across Catalog reopen and compaction', async () => {
            const catDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-cat-fk-persist-'));
            try {
                const cat1 = new Catalog(catDir);
                await cat1.open();
                await cat1.createTable(
                    'public',
                    'accounts',
                    [
                        { name: 'custid', dataType: 'BIGINT', primaryKey: true, notNull: true },
                        { name: 'name', dataType: 'VARCHAR', maxLength: 64, notNull: true }
                    ],
                    { primaryKeyConstraintName: 'pk_accounts' }
                );
                await cat1.createTable(
                    'public',
                    'savings',
                    [
                        { name: 'custid', dataType: 'BIGINT', primaryKey: true, notNull: true },
                        { name: 'bal', dataType: 'DOUBLE PRECISION', notNull: true }
                    ],
                    {
                        primaryKeyConstraintName: 'pk_savings',
                        foreignKeys: [
                            {
                                name: 'savings_custid_fkey',
                                columns: ['custid'],
                                refSchema: 'public',
                                refTable: 'accounts',
                                refColumns: ['custid'],
                                onDelete: 'NO ACTION',
                                onUpdate: 'CASCADE'
                            }
                        ]
                    }
                );
                await cat1.close();

                // Reopen from MANIFEST and verify TableDescriptor metadata is intact
                const cat2 = new Catalog(catDir);
                await cat2.open();
                const acc = cat2.resolveTable('public', 'accounts');
                const sav = cat2.resolveTable('public', 'savings');
                expect(acc.primaryKeyConstraintName).toBe('pk_accounts');
                expect(sav.primaryKeyConstraintName).toBe('pk_savings');
                expect(sav.foreignKeys).toEqual([
                    {
                        name: 'savings_custid_fkey',
                        columns: ['custid'],
                        refSchema: 'public',
                        refTable: 'accounts',
                        refColumns: ['custid'],
                        onDelete: 'NO ACTION',
                        onUpdate: 'CASCADE'
                    }
                ]);

                // Compact MANIFEST, reopen a third time, and verify compaction preserved FKs
                await cat2.compactManifest();
                await cat2.close();

                const cat3 = new Catalog(catDir);
                await cat3.open();
                const savAfterCompact = cat3.resolveTable('public', 'savings');
                expect(savAfterCompact.primaryKeyConstraintName).toBe('pk_savings');
                expect(savAfterCompact.foreignKeys).toHaveLength(1);
                expect(savAfterCompact.foreignKeys[0].name).toBe('savings_custid_fkey');

                // Test updateTableForeignKeys persistence across reopen
                await cat3.updateTableForeignKeys('public', 'savings', []);
                await cat3.close();

                const cat4 = new Catalog(catDir);
                await cat4.open();
                expect(cat4.resolveTable('public', 'savings').foreignKeys).toEqual([]);
                await cat4.close();
            } finally {
                fs.rmSync(catDir, { recursive: true, force: true });
            }
        });
    });

    describe('4. End-to-End BenchBase SmallBank Workload via PgWire Extended Query Protocol under SERIALIZABLE', () => {
        /**
         * Creates an in-process PgWire ProtocolHandler bound to a fresh session.
         */
        function createWireClient() {
            const socket = new FakeSocket();
            const session = {
                transaction: null,
                searchPath: ['public'],
                currentDatabase: 'relational',
                trackFailedTransaction: true
            };
            const handler = new ProtocolHandler(
                socket,
                (query, cb, options) => QueryProxy.execute(query, session, cb, options),
                session,
                null
            );
            handler.completeStartup();
            socket.clearWrites();

            const waitForReady = async () => {
                for (let i = 0; i < 400; i++) {
                    const frames = parseBackendFrames(socket.chunks);
                    if (frames.some(f => f.type === 'Z')) {
                        socket.clearWrites();
                        return frames;
                    }
                    await new Promise(r => setTimeout(r, 2));
                }
                throw new Error('Timed out waiting for ReadyForQuery (Z)');
            };

            const preparedStatements = new Set();
            const execExtended = async (stmtName, sql, params = [], paramOids = []) => {
                const framesToSend = [];
                if (stmtName === '' || !preparedStatements.has(stmtName)) {
                    framesToSend.push(buildParseMsg(stmtName, sql, paramOids));
                    if (stmtName !== '') {
                        preparedStatements.add(stmtName);
                    }
                }
                framesToSend.push(
                    buildBindMsg('', stmtName, params),
                    buildExecuteMsg('', 0),
                    buildSyncMsg()
                );
                const batch = Buffer.concat(framesToSend);
                handler.handleData(batch);
                const frames = await waitForReady();
                const errFrame = frames.find(f => f.type === 'E');
                const rows = frames.filter(f => f.type === 'D').map(f => decodeDataRowText(f.payload));
                return { frames, errFrame, rows };
            };

            return { socket, session, handler, execExtended };
        }

        test('executes SmallBank DDL, loader inserts, FK violation check (23503), and all 6 SmallBank procedures', async () => {
            const client = createWireClient();

            // Execute exact BenchBase SmallBank PostgreSQL DDL (with comments!)
            const ddlStatements = [
                '-- BenchBase SmallBank DDL\nDROP TABLE IF EXISTS checking',
                'DROP TABLE IF EXISTS savings',
                'DROP TABLE IF EXISTS accounts',
                `CREATE TABLE accounts (
                    custid bigint      NOT NULL,
                    name   varchar(64) NOT NULL,
                    CONSTRAINT pk_accounts PRIMARY KEY (custid)
                )`,
                'CREATE INDEX idx_accounts_name ON accounts (name)',
                `CREATE TABLE savings (
                    custid bigint NOT NULL,
                    bal    float  NOT NULL,
                    CONSTRAINT pk_savings PRIMARY KEY (custid),
                    FOREIGN KEY (custid) REFERENCES accounts (custid)
                )`,
                `CREATE TABLE checking (
                    custid bigint NOT NULL,
                    bal    float  NOT NULL,
                    CONSTRAINT pk_checking PRIMARY KEY (custid),
                    FOREIGN KEY (custid) REFERENCES accounts (custid)
                )`
            ];

            for (const sql of ddlStatements) {
                const { errFrame } = await client.execExtended('', sql);
                expect(errFrame).toBeUndefined();
            }

            // Switch session to SERIALIZABLE isolation as used by BenchBase
            await client.execExtended('', 'SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE');

            // Seed 3 SmallBank customers using parameterized Extended Query
            for (const [id, name, savBal, chkBal] of [
                [1, 'customer_0001', 10000.0, 5000.0],
                [2, 'customer_0002', 20000.0, 8000.0],
                [3, 'customer_0003', 15000.0, 4000.0]
            ]) {
                expect((await client.execExtended('ins_acc', 'INSERT INTO accounts VALUES ($1, $2)', [id, name])).errFrame).toBeUndefined();
                expect((await client.execExtended('ins_sav', 'INSERT INTO savings VALUES ($1, $2)', [id, savBal])).errFrame).toBeUndefined();
                expect((await client.execExtended('ins_chk', 'INSERT INTO checking VALUES ($1, $2)', [id, chkBal])).errFrame).toBeUndefined();
            }

            // Verify FK violation returns SQLSTATE 23503 over PgWire Extended Query
            const fkViolation = await client.execExtended('ins_sav', 'INSERT INTO savings VALUES ($1, $2)', [9999, 50.0]);
            expect(fkViolation.errFrame).toBeDefined();
            expect(fkViolation.errFrame.payload.toString('utf8')).toContain('23503');

            // 1. Balance procedure
            await client.execExtended('', 'BEGIN');
            const acctRes = await client.execExtended('get_acct', 'SELECT custid, name FROM accounts WHERE name = $1', ['customer_0001']);
            expect(acctRes.rows).toEqual([['1', 'customer_0001']]);
            const savRes = await client.execExtended('get_sav', 'SELECT bal FROM savings WHERE custid = $1', [1]);
            const chkRes = await client.execExtended('get_chk', 'SELECT bal FROM checking WHERE custid = $1', [1]);
            expect(Number(savRes.rows[0][0]) + Number(chkRes.rows[0][0])).toBeCloseTo(15000.0, 5);
            await client.execExtended('', 'COMMIT');

            // 2. DepositChecking procedure (bal = bal + $1)
            await client.execExtended('', 'BEGIN');
            const depRes = await client.execExtended(
                'dep_chk',
                'UPDATE checking SET bal = bal + $1 WHERE custid = $2',
                ['250.75', 1]
            );
            expect(depRes.errFrame).toBeUndefined();
            await client.execExtended('', 'COMMIT');

            // 3. TransactSavings procedure (bal = bal - $1)
            await client.execExtended('', 'BEGIN');
            const tsRes = await client.execExtended(
                'upd_sav',
                'UPDATE savings SET bal = bal - $1 WHERE custid = $2',
                ['500.25', 1]
            );
            expect(tsRes.errFrame).toBeUndefined();
            await client.execExtended('', 'COMMIT');

            // 4. WriteCheck procedure
            await client.execExtended('', 'BEGIN');
            const wcRes = await client.execExtended(
                'wc_chk',
                'UPDATE checking SET bal = bal - $1 WHERE custid = $2',
                ['250.5', 1]
            );
            expect(wcRes.errFrame).toBeUndefined();
            await client.execExtended('', 'COMMIT');

            // 5. SendPayment procedure (custid 2 -> custid 3)
            await client.execExtended('', 'BEGIN');
            expect(
                (await client.execExtended('sp_dec', 'UPDATE checking SET bal = bal - $1 WHERE custid = $2', ['1000.0', 2])).errFrame
            ).toBeUndefined();
            expect(
                (await client.execExtended('sp_inc', 'UPDATE checking SET bal = bal + $1 WHERE custid = $2', ['1000.0', 3])).errFrame
            ).toBeUndefined();
            await client.execExtended('', 'COMMIT');

            // 6. Amalgamate procedure (move all funds from custid 3 to custid 2 checking)
            await client.execExtended('', 'BEGIN');
            const s3 = Number((await client.execExtended('get_sav', 'SELECT bal FROM savings WHERE custid = $1', [3])).rows[0][0]);
            const c3 = Number((await client.execExtended('get_chk', 'SELECT bal FROM checking WHERE custid = $1', [3])).rows[0][0]);
            expect(s3 + c3).toBeCloseTo(20000.0, 5);
            expect((await client.execExtended('z_sav', 'UPDATE savings SET bal = 0.0 WHERE custid = $1', [3])).errFrame).toBeUndefined();
            expect((await client.execExtended('z_chk', 'UPDATE checking SET bal = 0.0 WHERE custid = $1', [3])).errFrame).toBeUndefined();
            expect(
                (await client.execExtended('cr_chk', 'UPDATE checking SET bal = bal + $1 WHERE custid = $2', [String(s3 + c3), 2])).errFrame
            ).toBeUndefined();
            await client.execExtended('', 'COMMIT');

            const finalChk = await client.execExtended('', 'SELECT custid, bal FROM checking ORDER BY custid');
            expect(finalChk.rows).toEqual([
                ['1', '5000.25'],
                ['2', '27000'],
                ['3', '0']
            ]);

            // Cleanup in SmallBank drop order
            await client.execExtended('', 'DROP TABLE checking');
            await client.execExtended('', 'DROP TABLE savings');
            await client.execExtended('', 'DROP TABLE accounts');
        });
    });

    describe('5. SQL Logic Test Suites (foreign_keys_ddl.slt & constraints.slt) In-Process Verification', () => {
        test.each([
            'foreign_keys_ddl.slt',
            'constraints.slt'
        ])('executes all statements and queries in tests/sqllogictest/%s cleanly', async (sltFile) => {
            const sltPath = path.join(process.cwd(), 'tests', 'sqllogictest', sltFile);
            const content = fs.readFileSync(sltPath, 'utf8');
            const lines = content.split('\n');
            const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

            let i = 0;
            while (i < lines.length) {
                const trimmed = lines[i].trim();
                if (!trimmed || trimmed.startsWith('#')) {
                    i++;
                    continue;
                }

                if (trimmed === 'statement ok' || trimmed === 'statement error') {
                    const expectErr = trimmed === 'statement error';
                    i++;
                    const sqlLines = [];
                    while (i < lines.length && lines[i].trim() !== '') {
                        sqlLines.push(lines[i]);
                        i++;
                    }
                    const sql = sqlLines.join('\n');
                    if (expectErr) {
                        await expect(execProxy(sql, session)).rejects.toThrow();
                    } else {
                        await execProxy(sql, session);
                    }
                    continue;
                }

                if (trimmed.startsWith('query ')) {
                    const isRowSort = trimmed.includes('rowsort');
                    i++;
                    const sqlLines = [];
                    while (i < lines.length && lines[i].trim() !== '----') {
                        sqlLines.push(lines[i]);
                        i++;
                    }
                    i++; // skip '----'
                    const expectedRows = [];
                    while (i < lines.length && lines[i].trim() !== '') {
                        expectedRows.push(lines[i].trim());
                        i++;
                    }
                    const sql = sqlLines.join('\n');
                    const res = await execProxy(sql, session);
                    const actualRows = (res.rows || []).map(row =>
                        row.map(v => (v === null ? 'NULL' : String(v))).join('\t')
                    );
                    if (isRowSort) {
                        expect([...actualRows].sort()).toEqual([...expectedRows].sort());
                    } else {
                        expect(actualRows).toEqual(expectedRows);
                    }
                    continue;
                }

                i++;
            }
        });
    });
});
