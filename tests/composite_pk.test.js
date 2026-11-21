import fs from 'fs';
import os from 'os';
import path from 'path';
import parseSql from '../parser/index.js';
import { Catalog } from '../catalog/index.js';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import {
    COMPOSITE_PK_SEP,
    COMPOSITE_PK_SEP_NEXT,
    Decimal,
    DateValue,
    TimeValue,
    TimestampValue,
    TimestampTZValue,
    encodePrimaryKey,
    encodeCompositePrimaryKey,
    encodeCompositePrimaryKeyPrefix
} from '../execution-engine/ValueUtils.js';

/**
 * Yields to the macrotask queue so concurrent async queries reach their lock wait point.
 * @param {number} [ms=15]
 * @returns {Promise<void>}
 */
function tick(ms = 15) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

describe('PR 9 (#196): Composite PRIMARY KEY and Composite PhysicalPkScan Point/Prefix Scans', () => {
    let tempDir;
    let executeSql;
    let getDatabaseManager;
    let shutdown;
    let QueryProxy;

    /**
     * Execute a SQL statement directly against executeSql and parse its JSON response.
     * @param {string} sql
     * @param {Object} [session={ transaction: null }]
     * @param {Array<*>|null} [params=null]
     * @returns {Promise<Object>}
     */
    async function runSql(sql, session = { transaction: null }, params = null) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session, params);
        return JSON.parse(raw.replace(/\0$/, ''));
    }

    /**
     * Execute a SQL statement through QueryProxy so PgWire SQLSTATE classification is exercised.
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

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-composite-pk-'));
        process.env.DATA_DIR = tempDir;

        const engine = await import('../execution-engine/index.js');
        executeSql = engine.default;
        getDatabaseManager = engine.getDatabaseManager;
        shutdown = engine.shutdown;
        const proxyMod = await import('../networking/pgwire/QueryProxy.js');
        QueryProxy = proxyMod.QueryProxy;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('1. Order-Preserving Composite Primary Key Encoding Unit Tests', () => {
        test('single-column encodeCompositePrimaryKey delegates byte-for-byte to encodePrimaryKey', () => {
            expect(encodeCompositePrimaryKey([42], [{ dataType: 'INTEGER' }])).toBe(encodePrimaryKey(42, 'INTEGER'));
            expect(encodeCompositePrimaryKey([-7], [{ dataType: 'SMALLINT' }])).toBe(encodePrimaryKey(-7, 'SMALLINT'));
            expect(encodeCompositePrimaryKey([9007199254740993n], [{ dataType: 'BIGINT' }])).toBe(encodePrimaryKey(9007199254740993n, 'BIGINT'));
            expect(encodeCompositePrimaryKey(['abc:123'], [{ dataType: 'TEXT' }])).toBe(encodePrimaryKey('abc:123', 'TEXT'));
        });

        test('variable-length string composite PKs preserve exact order and isolate prefix scans', () => {
            const colDefs = [{ dataType: 'VARCHAR' }, { dataType: 'INTEGER' }];
            const orderedTuples = [
                ['', 1],
                ['a', -10],
                ['a', 1],
                ['a', 2],
                ['a0', 1],
                ['ab', 1],
                ['b', 0]
            ];
            const encodedKeys = orderedTuples.map(vals => encodeCompositePrimaryKey(vals, colDefs));
            for (let i = 1; i < encodedKeys.length; i++) {
                expect(encodedKeys[i - 1] < encodedKeys[i]).toBe(true);
            }

            // Prefix range [enc('a') + '-', enc('a') + '.') captures ONLY col1 = 'a'
            const prefixA = encodeCompositePrimaryKeyPrefix(['a'], colDefs, 2);
            const lo = `${prefixA}${COMPOSITE_PK_SEP}`;
            const hi = `${prefixA}${COMPOSITE_PK_SEP_NEXT}`;
            const matched = orderedTuples.filter((_, idx) => encodedKeys[idx] >= lo && encodedKeys[idx] < hi);
            expect(matched).toEqual([['a', -10], ['a', 1], ['a', 2]]);
        });

        test('composite encoders preserve ordering for NUMERIC, REAL, DOUBLE, BOOLEAN, and temporal types without forbidden separators', () => {
            const numDefs = [{ dataType: 'NUMERIC' }, { dataType: 'INTEGER' }];
            const numVals = [new Decimal('-100'), new Decimal('-1.23'), new Decimal('-1.2'), new Decimal('0'), new Decimal('1.2'), new Decimal('1.23'), new Decimal('100')];
            const numKeys = numVals.map(v => encodeCompositePrimaryKey([v, 1], numDefs));
            for (let i = 1; i < numKeys.length; i++) {
                expect(numKeys[i - 1] < numKeys[i]).toBe(true);
            }
            // Canonical zero & scale equivalence
            expect(encodeCompositePrimaryKey([new Decimal('20'), 1], numDefs))
                .toBe(encodeCompositePrimaryKey([new Decimal('20.00'), 1], numDefs));
            expect(encodeCompositePrimaryKey([new Decimal('-0'), 1], numDefs))
                .toBe(encodeCompositePrimaryKey([new Decimal('0.0'), 1], numDefs));

            const dblDefs = [{ dataType: 'DOUBLE PRECISION' }, { dataType: 'REAL' }];
            const dblKeys = [
                [-1e10, -2.5],
                [-1.5, 0],
                [0, -1],
                [0, 1],
                [1.5, 2.5],
                [1e10, 3.5]
            ].map(pair => encodeCompositePrimaryKey(pair, dblDefs));
            for (let i = 1; i < dblKeys.length; i++) {
                expect(dblKeys[i - 1] < dblKeys[i]).toBe(true);
            }
            expect(encodeCompositePrimaryKey([-0, -0], dblDefs))
                .toBe(encodeCompositePrimaryKey([0, 0], dblDefs));

            const miscDefs = [
                { dataType: 'BOOLEAN' },
                { dataType: 'DATE' },
                { dataType: 'TIME' },
                { dataType: 'TIMESTAMP' },
                { dataType: 'TIMESTAMPTZ' }
            ];
            const k1 = encodeCompositePrimaryKey([
                false,
                new DateValue('2026-01-01'),
                new TimeValue('08:00:00'),
                new TimestampValue('2026-01-01T08:00:00'),
                new TimestampTZValue('2026-01-01T08:00:00.000Z')
            ], miscDefs);
            const k2 = encodeCompositePrimaryKey([
                true,
                new DateValue('2026-01-02'),
                new TimeValue('08:00:00.500000'),
                new TimestampValue('2026-01-01T08:00:00.500000'),
                new TimestampTZValue('2026-01-01T09:00:00.000Z')
            ], miscDefs);
            expect(k1 < k2).toBe(true);
            // SecondaryIndex PK_SEP ('$') must never appear in any encoded composite key
            for (const key of [...numKeys, ...dblKeys, k1, k2]) {
                expect(key.includes('$')).toBe(false);
            }
        });
    });

    describe('2. DDL SQLSTATE Validation (42701, 42703, 42P16, 42830, 23502, 23505, 23503)', () => {
        test('enforces exact PostgreSQL SQLSTATE codes for composite PK & composite FK errors', async () => {
            const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

            // 42701: duplicate column name in composite PK
            await expect(
                execProxy('CREATE TABLE bad_dup_col (a INT, b INT, PRIMARY KEY (a, a));', session)
            ).rejects.toMatchObject({ code: '42701' });

            // 42703: unknown column name in composite PK
            await expect(
                execProxy('CREATE TABLE bad_unk_col (a INT, b INT, PRIMARY KEY (a, missing_col));', session)
            ).rejects.toMatchObject({ code: '42703' });

            // 42P16: multiple PRIMARY KEY clauses
            await expect(
                execProxy('CREATE TABLE bad_multi_pk (a INT, b INT, PRIMARY KEY (a), PRIMARY KEY (a, b));', session)
            ).rejects.toMatchObject({ code: '42P16' });

            await execProxy('CREATE TABLE cpk_p (p1 INT, p2 INT, PRIMARY KEY (p1, p2));', session);

            // 42830: FK referencing only a partial prefix of composite PK (not a full unique key)
            await expect(
                execProxy('CREATE TABLE bad_partial_fk (x INT, FOREIGN KEY (x) REFERENCES cpk_p (p1));', session)
            ).rejects.toMatchObject({ code: '42830' });

            // 42830: FK referencing composite PK with mismatched column count (omitted refColumns)
            await expect(
                execProxy('CREATE TABLE bad_count_fk (x INT, FOREIGN KEY (x) REFERENCES cpk_p);', session)
            ).rejects.toMatchObject({ code: '42830' });

            await execProxy('CREATE TABLE cpk_c (c1 INT, c2 INT, seq INT, PRIMARY KEY (c1, c2, seq), FOREIGN KEY (c1, c2) REFERENCES cpk_p (p1, p2));', session);
            await execProxy('INSERT INTO cpk_p VALUES (1, 10);', session);
            await execProxy('INSERT INTO cpk_c VALUES (1, 10, 1);', session);

            // 23502: NULL in composite PK column
            await expect(
                execProxy('INSERT INTO cpk_p VALUES (1, NULL);', session)
            ).rejects.toMatchObject({ code: '23502' });

            // 23505: duplicate composite PK on INSERT
            await expect(
                execProxy('INSERT INTO cpk_p VALUES (1, 10);', session)
            ).rejects.toMatchObject({ code: '23505' });

            // 23503: composite FK violation on INSERT and parent DELETE
            await expect(
                execProxy('INSERT INTO cpk_c VALUES (1, 99, 1);', session)
            ).rejects.toMatchObject({ code: '23503' });

            await expect(
                execProxy('DELETE FROM cpk_p WHERE p1 = 1 AND p2 = 10;', session)
            ).rejects.toMatchObject({ code: '23503' });

            await execProxy('DROP TABLE cpk_c;', session);
            await execProxy('DROP TABLE cpk_p;', session);
        });
    });

    describe('3. MANIFEST Persistence, Compaction & Legacy Single-Column Compatibility', () => {
        test('persists composite PKs across DatabaseManager close/reopen and compactManifest, and loads legacy manifests', async () => {
            const persistDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-cpk-persist-'));
            try {
                // Phase A: Write a legacy pre-PR9 MANIFEST (only scalar primaryKey, no primaryKeyColumns)
                const dbDir = persistDir;
                const legacyManifest = [
                    JSON.stringify({ type: 'CREATE_SCHEMA', name: 'public', oid: 2200 }),
                    JSON.stringify({
                        type: 'CREATE_TABLE',
                        schema: 'public',
                        name: 'legacy_users',
                        oid: 16384,
                        columns: [
                            { name: 'id', dataType: 'INTEGER', notNull: true, primaryKey: true },
                            { name: 'name', dataType: 'TEXT', notNull: false, primaryKey: false }
                        ],
                        primaryKey: 'id'
                    })
                ].join('\n') + '\n';
                fs.writeFileSync(path.join(dbDir, 'MANIFEST'), legacyManifest, 'utf8');

                // Open DatabaseManager -> verify legacy table loaded with primaryKey='id' and primaryKeyColumns=['id']
                const mgr1 = new DatabaseManager(persistDir);
                await mgr1.open();
                const db1 = mgr1.getDatabase(DEFAULT_DATABASE);
                const legacyTable = db1.catalog.resolveTable('public', 'legacy_users');
                expect(legacyTable).not.toBeNull();
                expect(legacyTable.primaryKey).toBe('id');
                expect(legacyTable.getPrimaryKeyColumns()).toEqual(['id']);
                expect(legacyTable.getPKColumn()?.name).toBe('id');

                // Create a composite PK table with reordered PK columns (order_id, item_no) and persist real LSM rows
                const compTable = await db1.catalog.createTable(
                    'public',
                    'order_items',
                    [
                        { name: 'item_no', dataType: 'INTEGER', primaryKey: true, notNull: true },
                        { name: 'order_id', dataType: 'INTEGER', primaryKey: true, notNull: true },
                        { name: 'qty', dataType: 'INTEGER', notNull: true }
                    ],
                    {
                        primaryKeyColumns: ['order_id', 'item_no'],
                        primaryKeyConstraintName: 'pk_order_items'
                    }
                );
                const compPkCols = compTable.getPKColumns();
                const legacyKey = `row:public.legacy_users:${encodePrimaryKey(7, 'INTEGER')}`;
                const compKey1 = `row:public.order_items:${encodeCompositePrimaryKey([10, 1], compPkCols)}`;
                const compKey2 = `row:public.order_items:${encodeCompositePrimaryKey([10, 2], compPkCols)}`;
                await db1.lsm.put(legacyKey, [7, 'LegacyAlice']);
                await db1.lsm.put(compKey1, [1, 10, 50]);
                await db1.lsm.put(compKey2, [2, 10, 75]);
                await mgr1.closeAll();

                // Reopen DatabaseManager -> verify composite PK column order, legacy table, and LSM rows survived
                const mgr2 = new DatabaseManager(persistDir);
                await mgr2.open();
                const db2 = mgr2.getDatabase(DEFAULT_DATABASE);
                const reopenedComp = db2.catalog.resolveTable('public', 'order_items');
                expect(reopenedComp.primaryKey).toBeNull();
                expect(reopenedComp.getPrimaryKeyColumns()).toEqual(['order_id', 'item_no']);
                expect(reopenedComp.primaryKeyConstraintName).toBe('pk_order_items');

                // Execute real SQL queries via PlanExecutor over PhysicalPkScan on both tables after reopen
                const { Binder } = await import('../query-processor/binder/Binder.js');
                const binder2 = new Binder(db2.catalog, ['public']);
                const legacySel = await db2.planExecutor.executeSelect(
                    binder2.bind(parseSql('SELECT name FROM legacy_users WHERE id = 7;')),
                    { transaction: null },
                    Infinity
                );
                expect(JSON.parse(legacySel.replace(/\0$/, '')).rows).toEqual([['LegacyAlice']]);

                const compSel = await db2.planExecutor.executeSelect(
                    binder2.bind(parseSql('SELECT item_no, qty FROM order_items WHERE order_id = 10 ORDER BY item_no ASC;')),
                    { transaction: null },
                    Infinity
                );
                expect(JSON.parse(compSel.replace(/\0$/, '')).rows).toEqual([[1, 50], [2, 75]]);

                // Compact MANIFEST and reopen a third time
                await db2.catalog.compactManifest();
                await mgr2.closeAll();

                const cat3 = new Catalog(dbDir);
                await cat3.open();
                const compactedComp = cat3.resolveTable('public', 'order_items');
                expect(compactedComp.primaryKey).toBeNull();
                expect(compactedComp.getPrimaryKeyColumns()).toEqual(['order_id', 'item_no']);
                expect(compactedComp.primaryKeyConstraintName).toBe('pk_order_items');
                const compactedLegacy = cat3.resolveTable('public', 'legacy_users');
                expect(compactedLegacy.primaryKey).toBe('id');
                expect(compactedLegacy.getPrimaryKeyColumns()).toEqual(['id']);
                await cat3.close();
            } finally {
                fs.rmSync(persistDir, { recursive: true, force: true });
            }
        });
    });

    describe('4. Parameterized $1..$N Composite PkScan, FOR UPDATE Locking & EvalPlanQual', () => {
        beforeEach(async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            for (const txId of [...db.lockManager.txLocks.keys()]) {
                db.lockManager.releaseAll(txId);
            }
            db.ssiManager.activeSxacts.clear();
            db.ssiManager.committedSxacts.clear();
            for (const s of [...db.txManager.activeSnapshots]) {
                db.txManager.releaseSnapshot(s);
            }

            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS cpk_stock;', admin);
            await runSql(
                'CREATE TABLE cpk_stock (w_id INTEGER NOT NULL, i_id INTEGER NOT NULL, qty INTEGER NOT NULL, PRIMARY KEY (w_id, i_id));',
                admin
            );
            await runSql(
                'INSERT INTO cpk_stock VALUES (1, 1, 100), (1, 2, 200), (1, 3, 300), (2, 1, 400), (2, 2, 500);',
                admin
            );
        });

        afterEach(async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            for (const txId of [...db.lockManager.txLocks.keys()]) {
                db.lockManager.releaseAll(txId);
            }
            db.ssiManager.activeSxacts.clear();
            db.ssiManager.committedSxacts.clear();
            for (const s of [...db.txManager.activeSnapshots]) {
                db.txManager.releaseSnapshot(s);
            }
            await runSql('DROP TABLE IF EXISTS cpk_stock;', { transaction: null });
        });

        test('executes parameterized point lookup, prefix scan, range scan, NULL bounds, UPDATE, DELETE via PkScan', async () => {
            const sess = { transaction: null };

            // EXPLAIN with unbound $1, $2 in reversed PK order
            const explainPoint = await runSql(
                'EXPLAIN SELECT qty FROM cpk_stock WHERE i_id = $2 AND w_id = $1;',
                sess,
                null
            );
            const pointPlan = explainPoint.rows.map(r => r[0]).join('\n');
            expect(pointPlan).toContain('PkScan [cpk_stock (w_id, i_id)]');
            expect(pointPlan).not.toContain('Filter');

            const pointRes = await runSql(
                'SELECT qty FROM cpk_stock WHERE i_id = $2 AND w_id = $1;',
                sess,
                ['1', '2']
            );
            expect(pointRes.rows).toEqual([[200]]);

            // Parameterized prefix scan + sort elimination
            const explainPrefix = await runSql(
                'EXPLAIN SELECT i_id, qty FROM cpk_stock WHERE w_id = $1 ORDER BY i_id ASC;',
                sess,
                [1]
            );
            const prefixPlan = explainPrefix.rows.map(r => r[0]).join('\n');
            expect(prefixPlan).toContain('PkScan [cpk_stock (w_id, i_id)]');
            expect(prefixPlan).not.toContain('Sort');

            const prefixRes = await runSql(
                'SELECT i_id, qty FROM cpk_stock WHERE w_id = $1 ORDER BY i_id ASC;',
                sess,
                [1]
            );
            expect(prefixRes.rows).toEqual([[1, 100], [2, 200], [3, 300]]);

            // Parameterized prefix + trailing range scan
            const rangeRes = await runSql(
                'SELECT i_id, qty FROM cpk_stock WHERE w_id = $1 AND i_id >= $2 AND i_id < $3;',
                sess,
                [1, 1, 3]
            );
            expect(rangeRes.rows).toEqual([[1, 100], [2, 200]]);

            // NULL parameters return 0 rows cleanly
            expect((await runSql('SELECT qty FROM cpk_stock WHERE w_id = $1 AND i_id = $2;', sess, [1, null])).rows).toEqual([]);
            expect((await runSql('SELECT qty FROM cpk_stock WHERE w_id = $1;', sess, [null])).rows).toEqual([]);

            // Parameterized UPDATE and DELETE use PkScan
            const explainUpd = await runSql('EXPLAIN UPDATE cpk_stock SET qty = $3 WHERE w_id = $1 AND i_id = $2;', sess, [1, 2, 250]);
            expect(explainUpd.rows.map(r => r[0]).join('\n')).toContain('PkScan [cpk_stock (w_id, i_id)]');
            expect((await runSql('UPDATE cpk_stock SET qty = $3 WHERE w_id = $1 AND i_id = $2 RETURNING w_id, i_id, qty;', sess, [1, 2, 250])).rows)
                .toEqual([[1, 2, 250]]);

            const explainDel = await runSql('EXPLAIN DELETE FROM cpk_stock WHERE w_id = $1 AND i_id = $2;', sess, [2, 2]);
            expect(explainDel.rows.map(r => r[0]).join('\n')).toContain('PkScan [cpk_stock (w_id, i_id)]');
            expect((await runSql('DELETE FROM cpk_stock WHERE w_id = $1 AND i_id = $2 RETURNING w_id, i_id;', sess, [2, 2])).rows)
                .toEqual([[2, 2]]);
        });

        test('FOR UPDATE, NOWAIT, SKIP LOCKED, and EvalPlanQual operate at tuple granularity over composite PkScan', async () => {
            const s1 = { transaction: null };
            const s2 = { transaction: null };

            await runSql('BEGIN;', s1);
            expect((await runSql('SELECT w_id, i_id, qty FROM cpk_stock WHERE w_id = $1 AND i_id = $2 FOR UPDATE;', s1, [1, 1])).rows)
                .toEqual([[1, 1, 100]]);

            // Locking (1, 1) blocks NOWAIT on (1, 1) with 55P03, while (1, 2) remains unlocked!
            await runSql('BEGIN;', s2);
            await expect(
                runSql('SELECT qty FROM cpk_stock WHERE w_id = $1 AND i_id = $2 FOR UPDATE NOWAIT;', s2, [1, 1])
            ).rejects.toMatchObject({ sqlState: '55P03' });

            await runSql('BEGIN;', s2);
            expect((await runSql('SELECT qty FROM cpk_stock WHERE w_id = $1 AND i_id = $2 FOR UPDATE NOWAIT;', s2, [1, 2])).rows)
                .toEqual([[200]]);
            await runSql('ROLLBACK;', s2);

            // SKIP LOCKED over composite PK prefix scan skips locked (1, 1) and returns (1, 2)
            await runSql('BEGIN;', s2);
            const skipped = await runSql(
                'SELECT i_id, qty FROM cpk_stock WHERE w_id = $1 ORDER BY i_id ASC LIMIT 1 FOR UPDATE SKIP LOCKED;',
                s2,
                [1]
            );
            expect(skipped.rows).toEqual([[2, 200]]);
            await runSql('ROLLBACK;', s2);

            // EvalPlanQual under READ COMMITTED on composite PK row (1, 1)
            const s2Update = runSql(
                'UPDATE cpk_stock SET qty = qty + 50 WHERE w_id = $1 AND i_id = $2 RETURNING qty;',
                s2,
                [1, 1]
            );
            await tick();

            await runSql('UPDATE cpk_stock SET qty = 125 WHERE w_id = 1 AND i_id = 1;', s1);
            await runSql('COMMIT;', s1);

            const epqRes = await s2Update;
            expect(epqRes.rows).toEqual([[175]]);
        });
    });

    describe('5. SERIALIZABLE Concurrency on Composite Primary Keys', () => {
        beforeEach(async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            for (const txId of [...db.lockManager.txLocks.keys()]) {
                db.lockManager.releaseAll(txId);
            }
            db.ssiManager.activeSxacts.clear();
            db.ssiManager.committedSxacts.clear();
            for (const s of [...db.txManager.activeSnapshots]) {
                db.txManager.releaseSnapshot(s);
            }

            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS ssi_cpk;', admin);
            await runSql(
                'CREATE TABLE ssi_cpk (k1 INTEGER NOT NULL, k2 INTEGER NOT NULL, val INTEGER NOT NULL, PRIMARY KEY (k1, k2));',
                admin
            );
            await runSql('INSERT INTO ssi_cpk VALUES (1, 1, 100), (1, 2, 200), (2, 1, 300);', admin);
        });

        afterEach(async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            for (const txId of [...db.lockManager.txLocks.keys()]) {
                db.lockManager.releaseAll(txId);
            }
            db.ssiManager.activeSxacts.clear();
            db.ssiManager.committedSxacts.clear();
            for (const s of [...db.txManager.activeSnapshots]) {
                db.txManager.releaseSnapshot(s);
            }
            await runSql('DROP TABLE IF EXISTS ssi_cpk;', { transaction: null });
        });

        test('disjoint composite PK point updates (1,1) vs (1,2) BOTH commit in SERIALIZABLE with zero false-positive 40001 aborts', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            expect((await runSql('SELECT val FROM ssi_cpk WHERE k1 = $1 AND k2 = $2;', t1, [1, 1])).rows).toEqual([[100]]);
            expect((await runSql('SELECT val FROM ssi_cpk WHERE k1 = $1 AND k2 = $2;', t2, [1, 2])).rows).toEqual([[200]]);

            await runSql('UPDATE ssi_cpk SET val = 111 WHERE k1 = $1 AND k2 = $2;', t1, [1, 1]);
            await runSql('UPDATE ssi_cpk SET val = 222 WHERE k1 = $1 AND k2 = $2;', t2, [1, 2]);

            await runSql('COMMIT;', t1);
            await runSql('COMMIT;', t2);

            expect((await runSql('SELECT k1, k2, val FROM ssi_cpk WHERE k1 = 1 ORDER BY k2 ASC;', { transaction: null })).rows)
                .toEqual([[1, 1, 111], [1, 2, 222]]);
        });

        test('disjoint composite PK prefix scans (k1=1 vs k1=2) BOTH commit in SERIALIZABLE', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            expect((await runSql('SELECT k2, val FROM ssi_cpk WHERE k1 = 1 ORDER BY k2 ASC;', t1)).rows)
                .toEqual([[1, 100], [2, 200]]);
            expect((await runSql('SELECT k2, val FROM ssi_cpk WHERE k1 = 2 ORDER BY k2 ASC;', t2)).rows)
                .toEqual([[1, 300]]);

            await runSql('INSERT INTO ssi_cpk VALUES (1, 3, 150);', t1);
            await runSql('INSERT INTO ssi_cpk VALUES (2, 2, 350);', t2);

            await runSql('COMMIT;', t1);
            await runSql('COMMIT;', t2);

            expect((await runSql('SELECT k1, k2, val FROM ssi_cpk ORDER BY k1 ASC, k2 ASC;', { transaction: null })).rows)
                .toEqual([[1, 1, 100], [1, 2, 200], [1, 3, 150], [2, 1, 300], [2, 2, 350]]);
        });

        test('conflicting composite PK write-skew cycle and prefix phantom insert both abort with SQLSTATE 40001', async () => {
            // Case A: 2-row write skew across (1,1) and (1,2)
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            expect((await runSql('SELECT val FROM ssi_cpk WHERE k1 = 1 AND k2 = 1;', t1)).rows).toEqual([[100]]);
            expect((await runSql('SELECT val FROM ssi_cpk WHERE k1 = 1 AND k2 = 2;', t1)).rows).toEqual([[200]]);
            expect((await runSql('SELECT val FROM ssi_cpk WHERE k1 = 1 AND k2 = 1;', t2)).rows).toEqual([[100]]);
            expect((await runSql('SELECT val FROM ssi_cpk WHERE k1 = 1 AND k2 = 2;', t2)).rows).toEqual([[200]]);

            await runSql('UPDATE ssi_cpk SET val = 50 WHERE k1 = 1 AND k2 = 1;', t1);
            await runSql('UPDATE ssi_cpk SET val = 150 WHERE k1 = 1 AND k2 = 2;', t2);

            await runSql('COMMIT;', t1);
            await expect(runSql('COMMIT;', t2)).rejects.toMatchObject({ sqlState: '40001' });

            // Case B: Phantom write-skew on composite PK prefix scan (both scan k1 = 99 and insert into k1 = 99)
            const p1 = { transaction: null };
            const p2 = { transaction: null };

            await runSql('BEGIN;', p1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', p1);
            await runSql('BEGIN;', p2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', p2);

            expect((await runSql('SELECT k2 FROM ssi_cpk WHERE k1 = 99;', p1)).rows).toEqual([]);
            expect((await runSql('SELECT k2 FROM ssi_cpk WHERE k1 = 99;', p2)).rows).toEqual([]);

            await runSql('INSERT INTO ssi_cpk VALUES (99, 1, 10);', p1);
            await runSql('INSERT INTO ssi_cpk VALUES (99, 2, 20);', p2);

            await runSql('COMMIT;', p1);
            await expect(runSql('COMMIT;', p2)).rejects.toMatchObject({ sqlState: '40001' });
        });
    });

    describe('6. SQL Logic Test Suite (composite_pk.slt) In-Process Verification', () => {
        test('executes all statements and queries in tests/sqllogictest/composite_pk.slt cleanly', async () => {
            const sltPath = path.join(process.cwd(), 'tests', 'sqllogictest', 'composite_pk.slt');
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
                        expectedRows.push(lines[i].replace(/\r$/, ''));
                        i++;
                    }
                    const sql = sqlLines.join('\n');
                    const res = await execProxy(sql, session);
                    const actualRows = (res.rows || []).map(row =>
                        row.map(v => (v === null ? 'NULL' : (v === '' ? '(empty)' : String(v)))).join('\t')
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
