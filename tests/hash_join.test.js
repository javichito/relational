import fs from 'fs';
import os from 'os';
import path from 'path';
import parseSql from '../parser/index.js';
import { DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { parseWorkMemBytes, DEFAULT_WORK_MEM_BYTES } from '../execution-engine/GucRegistry.js';
import { PhysicalHashJoin } from '../query-processor/physical-plan/PhysicalHashJoin.js';
import { PhysicalSeqScan } from '../query-processor/physical-plan/PhysicalSeqScan.js';
import { LogicalPlanner } from '../query-processor/planner/LogicalPlanner.js';
import { PredicatePushdown } from '../query-processor/optimizer/PredicatePushdown.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { Decimal, TimestampValue } from '../execution-engine/ValueUtils.js';

/**
 * Recursively finds the first plan node matching a predicate.
 * @param {Object} node - Plan tree root
 * @param {Function} pred - Node matcher
 * @returns {Object|null}
 */
function findPlanNode(node, pred) {
    if (!node) return null;
    if (pred(node)) return node;
    for (const child of node.children || []) {
        const hit = findPlanNode(child, pred);
        if (hit) return hit;
    }
    return null;
}

/**
 * Lists any lingering relational hash-join spill directories in os.tmpdir().
 * @returns {string[]}
 */
function listSpillDirs() {
    return fs.readdirSync(os.tmpdir()).filter(name => name.startsWith('relational-hashjoin-'));
}

describe('PR 11 (#197): Cost-Based PhysicalHashJoin, work_mem Grace Spill, and Cross-Join Promotion', () => {
    let tempDir;
    let executeSql;
    let getDatabaseManager;
    let shutdown;

    async function runSql(sql, session = { transaction: null }, params = null) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session, params);
        return JSON.parse(raw.replace(/\0$/, ''));
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-hj-test-'));
        process.env.DATA_DIR = tempDir;

        const engine = await import('../execution-engine/index.js');
        executeSql = engine.default;
        getDatabaseManager = engine.getDatabaseManager;
        shutdown = engine.shutdown;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    afterEach(() => {
        const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
        for (const txId of [...db.lockManager.txLocks.keys()]) {
            db.lockManager.releaseAll(txId);
        }
        db.ssiManager.activeSxacts.clear();
        db.ssiManager.committedSxacts.clear();
        for (const s of [...db.txManager.activeSnapshots]) {
            db.txManager.releaseSnapshot(s);
        }
    });

    describe('1. work_mem GUC parsing and SQL SET/SHOW support', () => {
        test('parseWorkMemBytes handles units, plain bytes, numbers, and fallback defaults', () => {
            expect(parseWorkMemBytes(null)).toBe(DEFAULT_WORK_MEM_BYTES);
            expect(parseWorkMemBytes(undefined)).toBe(DEFAULT_WORK_MEM_BYTES);
            expect(parseWorkMemBytes('')).toBe(DEFAULT_WORK_MEM_BYTES);
            expect(parseWorkMemBytes('invalid')).toBe(DEFAULT_WORK_MEM_BYTES);
            expect(parseWorkMemBytes('4MB')).toBe(4 * 1024 * 1024);
            expect(parseWorkMemBytes('64kB')).toBe(64 * 1024);
            expect(parseWorkMemBytes('1gb')).toBe(1024 * 1024 * 1024);
            expect(parseWorkMemBytes('512B')).toBe(512);
            expect(parseWorkMemBytes('4096')).toBe(4096);
            expect(parseWorkMemBytes(8192)).toBe(8192);
            expect(parseWorkMemBytes(0)).toBe(DEFAULT_WORK_MEM_BYTES);
            expect(parseWorkMemBytes(-10)).toBe(DEFAULT_WORK_MEM_BYTES);
        });

        test('SET work_mem / SHOW work_mem validates inputs and isolates per session', async () => {
            const s1 = { transaction: null };
            const s2 = { transaction: null };

            expect((await runSql('SHOW work_mem;', s1)).rows).toEqual([['4MB']]);

            await runSql("SET work_mem = '64kB';", s1);
            expect((await runSql('SHOW work_mem;', s1)).rows).toEqual([['64kB']]);
            expect((await runSql('SHOW work_mem;', s2)).rows).toEqual([['4MB']]);

            await runSql('SET work_mem = 128kB;', s1);
            expect((await runSql('SHOW work_mem;', s1)).rows).toEqual([['128kB']]);

            await runSql('SET work_mem TO DEFAULT;', s1);
            expect((await runSql('SHOW work_mem;', s1)).rows).toEqual([['4MB']]);

            await expect(runSql("SET work_mem = '0';", s1)).rejects.toMatchObject({ sqlState: '22023' });
            await expect(runSql("SET work_mem = 'fast';", s1)).rejects.toMatchObject({ sqlState: '22023' });
        });
    });

    describe('2. Grace Hash Join Spill-to-Disk Correctness & Cleanup', () => {
        beforeAll(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS spill_a;', admin);
            await runSql('DROP TABLE IF EXISTS spill_b;', admin);
            await runSql(`
                CREATE TABLE spill_a (
                    id INTEGER PRIMARY KEY,
                    join_k INTEGER,
                    big_v BIGINT,
                    dec_v NUMERIC,
                    ts_v TIMESTAMP,
                    amt INTEGER,
                    payload TEXT
                );
            `, admin);
            await runSql(`
                CREATE TABLE spill_b (
                    id INTEGER PRIMARY KEY,
                    join_k INTEGER,
                    big_v BIGINT,
                    dec_v NUMERIC,
                    ts_v TIMESTAMP,
                    min_amt INTEGER,
                    payload TEXT
                );
            `, admin);

            const padA = 'A'.repeat(110);
            const padB = 'B'.repeat(110);
            const aValues = [];
            const bValues = [];

            // 520 rows per side: overlapping keys (including duplicates), unmatched keys, and NULL keys
            for (let i = 1; i <= 520; i++) {
                let keyA;
                if (i <= 20) {
                    keyA = 'NULL';
                } else if (i <= 60) {
                    // Duplicate cluster: 40 rows share keys 1..10
                    keyA = String(((i - 21) % 10) + 1);
                } else if (i <= 420) {
                    keyA = String(i);
                } else {
                    // Left-only unmatched keys 1001..1100
                    keyA = String(1000 + (i - 420));
                }
                const bigA = `${9007199254740000n + BigInt(i)}`;
                const decA = `${i}.${String(i % 100).padStart(2, '0')}`;
                const dayA = String(((i - 1) % 28) + 1).padStart(2, '0');
                const tsA = `2025-06-${dayA} 10:20:30`;
                aValues.push(`(${i}, ${keyA}, ${bigA}, ${decA}, '${tsA}', ${i % 50}, '${padA}_${i}')`);

                let keyB;
                if (i <= 20) {
                    keyB = 'NULL';
                } else if (i <= 50) {
                    // Duplicate cluster on right: 30 rows share keys 1..10
                    keyB = String(((i - 21) % 10) + 1);
                } else if (i <= 420) {
                    keyB = String(i);
                } else {
                    // Right-only unmatched keys 2001..2100
                    keyB = String(2000 + (i - 420));
                }
                const bigB = `${9007199254745000n + BigInt(i)}`;
                const decB = `${i + 1000}.${String((i * 3) % 100).padStart(2, '0')}`;
                const dayB = String(((i - 1) % 28) + 1).padStart(2, '0');
                const tsB = `2025-07-${dayB} 15:45:00`;
                bValues.push(`(${i}, ${keyB}, ${bigB}, ${decB}, '${tsB}', ${(i % 50) - 5}, '${padB}_${i}')`);
            }

            // Insert in batches to keep SQL statements compact
            for (let start = 0; start < aValues.length; start += 100) {
                await runSql(`INSERT INTO spill_a VALUES ${aValues.slice(start, start + 100).join(', ')};`, admin);
                await runSql(`INSERT INTO spill_b VALUES ${bValues.slice(start, start + 100).join(', ')};`, admin);
            }
            await runSql('ANALYZE spill_a;', admin);
            await runSql('ANALYZE spill_b;', admin);
        });

        afterAll(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS spill_a;', admin);
            await runSql('DROP TABLE IF EXISTS spill_b;', admin);
        });

        test('Grace Hash Join with work_mem=64kB produces 100% identical rows to in-memory across INNER, LEFT, RIGHT, FULL (with residual & types)', async () => {
            const memSession = { transaction: null };
            const spillSession = { transaction: null };
            await runSql("SET work_mem = '16MB';", memSession);
            await runSql("SET work_mem = '64kB';", spillSession);

            const queries = [
                `SELECT spill_a.id, spill_b.id, spill_a.big_v, spill_b.dec_v, spill_a.ts_v, spill_b.ts_v
                 FROM spill_a INNER JOIN spill_b ON spill_a.join_k = spill_b.join_k`,
                `SELECT spill_a.id, spill_b.id, spill_a.big_v, spill_b.dec_v, spill_a.ts_v
                 FROM spill_a LEFT JOIN spill_b ON spill_a.join_k = spill_b.join_k`,
                `SELECT spill_a.id, spill_b.id, spill_a.dec_v, spill_b.big_v, spill_b.ts_v
                 FROM spill_a RIGHT JOIN spill_b ON spill_a.join_k = spill_b.join_k`,
                `SELECT spill_a.id, spill_b.id, spill_a.big_v, spill_b.big_v, spill_a.dec_v, spill_b.dec_v
                 FROM spill_a FULL JOIN spill_b ON spill_a.join_k = spill_b.join_k`,
                `SELECT spill_a.id, spill_b.id, spill_a.amt, spill_b.min_amt
                 FROM spill_a INNER JOIN spill_b ON spill_a.join_k = spill_b.join_k AND spill_a.amt > spill_b.min_amt`,
                `SELECT spill_a.id, spill_b.id, spill_a.amt, spill_b.min_amt
                 FROM spill_a LEFT JOIN spill_b ON spill_a.join_k = spill_b.join_k AND spill_a.amt > spill_b.min_amt`,
                `SELECT spill_a.id, spill_b.id, spill_a.amt, spill_b.min_amt
                 FROM spill_a FULL JOIN spill_b ON spill_a.join_k = spill_b.join_k AND spill_a.amt > spill_b.min_amt`
            ];

            const sortRows = (rows) => [...rows].map(r => JSON.stringify(r)).sort();
            const beforeDirs = listSpillDirs();

            for (const sql of queries) {
                const plan = (await runSql(`EXPLAIN ${sql};`, spillSession)).rows.map(r => r[0]).join('\n');
                expect(plan).toContain('HashJoin');

                const inMemRes = await runSql(`${sql};`, memSession);
                const spillRes = await runSql(`${sql};`, spillSession);

                expect(spillRes.rows.length).toBeGreaterThan(300);
                expect(sortRows(spillRes.rows)).toEqual(sortRows(inMemRes.rows));
            }

            // Confirm zero leaked spill directories
            expect(listSpillDirs()).toEqual(beforeDirs);
        });

        test('White-box verification confirms Grace Hash Join actually spilled to disk and cleaned up even on early LIMIT termination', async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const binder = new Binder(db.catalog);
            const planner = new LogicalPlanner();
            const pushdown = new PredicatePushdown();
            const optimizer = new Optimizer(db.catalog);

            const sql = 'SELECT spill_a.id, spill_b.id, spill_a.big_v, spill_b.dec_v, spill_b.ts_v FROM spill_a FULL JOIN spill_b ON spill_a.join_k = spill_b.join_k;';
            const bound = binder.bind(parseSql(sql));
            const physical = optimizer.optimize(pushdown.optimize(planner.plan(bound)));
            const hashJoinNode = findPlanNode(physical, n => n.type === 'PhysicalHashJoin');
            expect(hashJoinNode).not.toBeNull();

            const leftDesc = db.catalog.resolveTable('public', 'spill_a');
            const rightDesc = db.catalog.resolveTable('public', 'spill_b');
            const columns = [
                ...leftDesc.columns.map(c => ({ ...c, schemaName: 'public', tableName: 'spill_a', tableAlias: null })),
                ...rightDesc.columns.map(c => ({ ...c, schemaName: 'public', tableName: 'spill_b', tableAlias: null }))
            ];
            const ctx = {
                catalog: db.catalog,
                lsm: db.lsm,
                tables: db.tables,
                indexManager: db.indexManager,
                txManager: db.txManager,
                lockManager: db.lockManager,
                ssiManager: db.ssiManager,
                readTs: Infinity,
                columns,
                selectExpressions: bound.selectList,
                fromClause: bound,
                workMem: '16kB',
                leftColumnCount: leftDesc.columns.length,
                rightColumnCount: rightDesc.columns.length
            };

            // Full drain verifies spill happened, value types preserved, and spillDir deleted
            const beforeDirs = listSpillDirs();
            const fullRows = [];
            for await (const row of hashJoinNode.execute(ctx)) {
                fullRows.push(row);
            }
            expect(hashJoinNode.lastExecutionStats.spilled).toBe(true);
            expect(hashJoinNode.lastExecutionStats.partitions).toBe(16);
            expect(fs.existsSync(hashJoinNode.lastExecutionStats.spillDir)).toBe(false);
            expect(listSpillDirs()).toEqual(beforeDirs);

            // Verify BigInt, Decimal, TimestampValue, and _meta survived spill round-trip losslessly
            const matchedRow = fullRows.find(r => r['public.spill_a']?.[0] === 100 && r['public.spill_b']?.[0] === 100);
            expect(matchedRow).toBeDefined();
            expect(typeof matchedRow['public.spill_a'][2]).toBe('bigint');
            expect(matchedRow['public.spill_a'][2]).toBe(9007199254740100n);
            expect(matchedRow['public.spill_b'][3]).toBeInstanceOf(Decimal);
            expect(matchedRow['public.spill_b'][4]).toBeInstanceOf(TimestampValue);
            expect(matchedRow['public.spill_a']._meta?.key).toMatch(/^row:public\.spill_a:/);
            expect(matchedRow['public.spill_b']._meta?.key).toMatch(/^row:public\.spill_b:/);

            // Early LIMIT termination while streaming spilled partitions must still remove spillDir
            const limitSession = { transaction: null };
            await runSql("SET work_mem = '16kB';", limitSession);
            const limitedRes = await runSql(
                'SELECT spill_a.id, spill_b.id FROM spill_a INNER JOIN spill_b ON spill_a.join_k = spill_b.join_k LIMIT 5;',
                limitSession
            );
            expect(limitedRes.rows.length).toBe(5);
            expect(listSpillDirs()).toEqual(beforeDirs);
        });

        test('PhysicalHashJoin handles empty build and empty probe inputs across all join types', async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS hj_empty_l;', admin);
            await runSql('DROP TABLE IF EXISTS hj_empty_r;', admin);
            await runSql('CREATE TABLE hj_empty_l (id INTEGER PRIMARY KEY, val TEXT);', admin);
            await runSql('CREATE TABLE hj_empty_r (id INTEGER PRIMARY KEY, val TEXT);', admin);
            await runSql("INSERT INTO hj_empty_l VALUES (1, 'one'), (2, 'two');", admin);

            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const leftDesc = db.catalog.resolveTable('public', 'hj_empty_l');
            const rightDesc = db.catalog.resolveTable('public', 'hj_empty_r');
            const columns = [
                ...leftDesc.columns.map(c => ({ ...c, schemaName: 'public', tableName: 'hj_empty_l', tableAlias: null })),
                ...rightDesc.columns.map(c => ({ ...c, schemaName: 'public', tableName: 'hj_empty_r', tableAlias: null }))
            ];
            const leftKey = { type: 'BoundColumn', column: 'id', table: 'hj_empty_l', schema: 'public', dataType: 'INTEGER' };
            const rightKey = { type: 'BoundColumn', column: 'id', table: 'hj_empty_r', schema: 'public', dataType: 'INTEGER' };
            const ctx = {
                catalog: db.catalog,
                lsm: db.lsm,
                tables: db.tables,
                readTs: Infinity,
                columns,
                selectExpressions: [],
                fromClause: { type: 'BoundJoin' },
                leftColumnCount: 2,
                rightColumnCount: 2
            };

            const drain = async (joinType, swap = false) => {
                const hj = new PhysicalHashJoin(
                    new PhysicalSeqScan('hj_empty_l', null, leftDesc),
                    new PhysicalSeqScan('hj_empty_r', null, rightDesc),
                    [leftKey],
                    [rightKey],
                    joinType,
                    null,
                    swap
                );
                const out = [];
                for await (const row of hj.execute(ctx)) out.push(row);
                return out;
            };

            // Right table is empty, left has 2 rows
            expect((await drain('INNER', false)).length).toBe(0);
            expect((await drain('INNER', true)).length).toBe(0);
            expect((await drain('LEFT')).length).toBe(2);
            expect((await drain('RIGHT')).length).toBe(0);
            expect((await drain('FULL')).length).toBe(2);

            // Swap emptiness: left empty, right has 2 rows
            await runSql('DELETE FROM hj_empty_l;', admin);
            await runSql("INSERT INTO hj_empty_r VALUES (10, 'ten'), (20, 'twenty');", admin);
            expect((await drain('INNER', false)).length).toBe(0);
            expect((await drain('INNER', true)).length).toBe(0);
            expect((await drain('LEFT')).length).toBe(0);
            expect((await drain('RIGHT')).length).toBe(2);
            expect((await drain('FULL')).length).toBe(2);

            await runSql('DROP TABLE IF EXISTS hj_empty_l;', admin);
            await runSql('DROP TABLE IF EXISTS hj_empty_r;', admin);
        });
    });

    describe('3. Cost-Based Selection, Cross-Join Promotion, and TPC-C StockLevel Performance', () => {
        afterEach(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS hj_tiny_a;', admin);
            await runSql('DROP TABLE IF EXISTS hj_tiny_b;', admin);
            await runSql('DROP TABLE IF EXISTS hj_ol;', admin);
            await runSql('DROP TABLE IF EXISTS hj_stock;', admin);
            await runSql('DROP TABLE IF EXISTS hj_chain_c;', admin);
            await runSql('DROP SCHEMA IF EXISTS hj_s1 CASCADE;', admin).catch(() => {});
            await runSql('DROP SCHEMA IF EXISTS hj_s2 CASCADE;', admin).catch(() => {});
        });

        test('Tiny 3x3 join selects NestedLoopJoin, while 200x500 join selects HashJoin (with build-side swap) and runs in <50ms', async () => {
            const admin = { transaction: null };

            await runSql('CREATE TABLE hj_tiny_a (id INTEGER PRIMARY KEY, val INTEGER);', admin);
            await runSql('CREATE TABLE hj_tiny_b (id INTEGER PRIMARY KEY, val INTEGER);', admin);
            await runSql('INSERT INTO hj_tiny_a VALUES (1, 10), (2, 20), (3, 30);', admin);
            await runSql('INSERT INTO hj_tiny_b VALUES (1, 100), (2, 200), (3, 300);', admin);
            await runSql('ANALYZE hj_tiny_a;', admin);
            await runSql('ANALYZE hj_tiny_b;', admin);

            const tinyPlan = (await runSql('EXPLAIN SELECT * FROM hj_tiny_a JOIN hj_tiny_b ON hj_tiny_a.id = hj_tiny_b.id;', admin))
                .rows.map(r => r[0]).join('\n');
            expect(tinyPlan).toContain('NestedLoopJoin (INNER)');
            expect(tinyPlan).not.toContain('HashJoin');

            // TPC-C StockLevel-style tables: 200 order-line items x 500 stock rows
            await runSql('CREATE TABLE hj_ol (ol_id INTEGER PRIMARY KEY, ol_i_id INTEGER, ol_qty INTEGER);', admin);
            await runSql('CREATE TABLE hj_stock (s_i_id INTEGER PRIMARY KEY, s_qty INTEGER);', admin);

            const olVals = [];
            for (let i = 1; i <= 200; i++) {
                olVals.push(`(${i}, ${(i * 2) % 500 + 1}, ${i % 10 + 1})`);
            }
            const stockVals = [];
            for (let i = 1; i <= 500; i++) {
                stockVals.push(`(${i}, ${i % 25})`);
            }
            await runSql(`INSERT INTO hj_ol VALUES ${olVals.join(', ')};`, admin);
            for (let start = 0; start < stockVals.length; start += 250) {
                await runSql(`INSERT INTO hj_stock VALUES ${stockVals.slice(start, start + 250).join(', ')};`, admin);
            }
            await runSql('ANALYZE hj_ol;', admin);
            await runSql('ANALYZE hj_stock;', admin);

            // Verify EXPLAIN selects HashJoin for both explicit INNER JOIN and promoted CROSS JOIN
            const innerPlan = (await runSql(
                'EXPLAIN SELECT hj_ol.ol_id, hj_stock.s_qty FROM hj_ol JOIN hj_stock ON hj_ol.ol_i_id = hj_stock.s_i_id;',
                admin
            )).rows.map(r => r[0]).join('\n');
            expect(innerPlan).toContain('HashJoin (INNER)');

            const crossPlan = (await runSql(
                'EXPLAIN SELECT hj_ol.ol_id, hj_stock.s_qty FROM hj_ol CROSS JOIN hj_stock WHERE hj_ol.ol_i_id = hj_stock.s_i_id AND hj_stock.s_qty < 20;',
                admin
            )).rows.map(r => r[0]).join('\n');
            expect(crossPlan).toContain('HashJoin (INNER)');
            expect(crossPlan).not.toContain('CROSS');

            // Non-equi join must still select NestedLoopJoin
            const nonEquiPlan = (await runSql(
                'EXPLAIN SELECT hj_ol.ol_id, hj_stock.s_qty FROM hj_ol JOIN hj_stock ON hj_ol.ol_i_id < hj_stock.s_i_id;',
                admin
            )).rows.map(r => r[0]).join('\n');
            expect(nonEquiPlan).toContain('NestedLoopJoin (INNER)');

            // Verify build-side swap: hj_ol (200 rows) < hj_stock (500 rows) -> swapBuildSide = true
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const binder = new Binder(db.catalog);
            const planner = new LogicalPlanner();
            const pushdown = new PredicatePushdown();
            const optimizer = new Optimizer(db.catalog);
            const bound = binder.bind(parseSql(
                'SELECT hj_ol.ol_id, hj_stock.s_qty FROM hj_ol JOIN hj_stock ON hj_ol.ol_i_id = hj_stock.s_i_id;'
            ));
            const physical = optimizer.optimize(pushdown.optimize(planner.plan(bound)));
            const hjNode = findPlanNode(physical, n => n.type === 'PhysicalHashJoin');
            expect(hjNode).not.toBeNull();
            expect(hjNode.swapBuildSide).toBe(true);

            // Measure execution latency: 200 x 500 HashJoin must finish well under 50ms
            const startMs = performance.now();
            const res = await runSql(
                'SELECT hj_ol.ol_id, hj_stock.s_qty FROM hj_ol CROSS JOIN hj_stock WHERE hj_ol.ol_i_id = hj_stock.s_i_id AND hj_stock.s_qty < 20;',
                admin
            );
            const elapsedMs = performance.now() - startMs;
            expect(res.rows.length).toBeGreaterThan(0);
            expect(elapsedMs).toBeLessThan(50);
        });

        test('3-way CROSS JOIN chain with multi-column WHERE predicates promotes all cross joins into HashJoin (INNER)', async () => {
            const admin = { transaction: null };
            await runSql('CREATE TABLE hj_ol (k1 INTEGER, k2 INTEGER, v INTEGER);', admin);
            await runSql('CREATE TABLE hj_stock (k1 INTEGER, k2 INTEGER, cid INTEGER);', admin);
            await runSql('CREATE TABLE hj_chain_c (cid INTEGER PRIMARY KEY, label TEXT);', admin);

            const olVals = [];
            const stockVals = [];
            const cVals = [];
            for (let i = 1; i <= 300; i++) {
                const v = i <= 60 ? i * 10 : 10;
                olVals.push(`(${i}, ${i % 5}, ${v})`);
                stockVals.push(`(${i}, ${i % 5}, ${i})`);
                cVals.push(`(${i}, 'lbl_${i}')`);
            }
            await runSql(`INSERT INTO hj_ol VALUES ${olVals.join(', ')};`, admin);
            await runSql(`INSERT INTO hj_stock VALUES ${stockVals.join(', ')};`, admin);
            await runSql(`INSERT INTO hj_chain_c VALUES ${cVals.join(', ')};`, admin);
            await runSql('ANALYZE hj_ol;', admin);
            await runSql('ANALYZE hj_stock;', admin);
            await runSql('ANALYZE hj_chain_c;', admin);

            const sql = `
                SELECT hj_ol.k1, hj_chain_c.label
                FROM hj_ol CROSS JOIN hj_stock CROSS JOIN hj_chain_c
                WHERE hj_ol.k1 = hj_stock.k1
                  AND hj_ol.k2 = hj_stock.k2
                  AND hj_stock.cid = hj_chain_c.cid
                  AND hj_ol.v >= 550
                ORDER BY hj_ol.k1 ASC;
            `;
            const plan = (await runSql(`EXPLAIN ${sql}`, admin)).rows.map(r => r[0]).join('\n');
            expect(plan).not.toContain('CROSS');
            expect(plan.match(/HashJoin \(INNER\)/g)?.length).toBeGreaterThanOrEqual(1);

            const res = await runSql(sql, admin);
            expect(res.rows).toEqual([
                [55, 'lbl_55'],
                [56, 'lbl_56'],
                [57, 'lbl_57'],
                [58, 'lbl_58'],
                [59, 'lbl_59'],
                [60, 'lbl_60']
            ]);
        });

        test('Cross-schema HashJoin on identically named unaliased tables disambiguates schemas accurately', async () => {
            const admin = { transaction: null };
            await runSql('CREATE SCHEMA hj_s1;', admin);
            await runSql('CREATE SCHEMA hj_s2;', admin);
            await runSql('CREATE TABLE hj_s1.items (id INTEGER PRIMARY KEY, k INTEGER, a TEXT);', admin);
            await runSql('CREATE TABLE hj_s2.items (id INTEGER PRIMARY KEY, k INTEGER, b TEXT);', admin);

            const v1 = [];
            const v2 = [];
            for (let i = 1; i <= 50; i++) {
                v1.push(`(${i}, ${i}, 's1_${i}')`);
                v2.push(`(${i}, ${i}, 's2_${i}')`);
            }
            await runSql(`INSERT INTO hj_s1.items VALUES ${v1.join(', ')};`, admin);
            await runSql(`INSERT INTO hj_s2.items VALUES ${v2.join(', ')};`, admin);
            await runSql('ANALYZE hj_s1.items;', admin);
            await runSql('ANALYZE hj_s2.items;', admin);

            const sql = 'SELECT hj_s1.items.id, hj_s1.items.a, hj_s2.items.b FROM hj_s1.items JOIN hj_s2.items ON hj_s1.items.k = hj_s2.items.k WHERE hj_s1.items.id = 25;';
            const res = await runSql(sql, admin);
            expect(res.rows).toEqual([[25, 's1_25', 's2_25']]);

            const fullJoinPlan = (await runSql(
                'EXPLAIN SELECT hj_s1.items.id, hj_s2.items.b FROM hj_s1.items JOIN hj_s2.items ON hj_s1.items.k = hj_s2.items.k;',
                admin
            )).rows.map(r => r[0]).join('\n');
            expect(fullJoinPlan).toContain('HashJoin (INNER)');

            await runSql('DROP TABLE hj_s1.items;', admin);
            await runSql('DROP TABLE hj_s2.items;', admin);
            await runSql('DROP SCHEMA hj_s1;', admin);
            await runSql('DROP SCHEMA hj_s2;', admin);
        });
    });

    describe('4. FOR UPDATE Row Locking Over PhysicalHashJoin (In-Memory & Spilled)', () => {
        beforeEach(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS hj_lock_l;', admin);
            await runSql('DROP TABLE IF EXISTS hj_lock_r;', admin);
            await runSql('CREATE TABLE hj_lock_l (id INTEGER PRIMARY KEY, k INTEGER, pad TEXT);', admin);
            await runSql('CREATE TABLE hj_lock_r (id INTEGER PRIMARY KEY, k INTEGER, pad TEXT);', admin);

            const pad = 'L'.repeat(120);
            const lv = [];
            const rv = [];
            for (let i = 1; i <= 80; i++) {
                lv.push(`(${i}, ${i}, '${pad}_${i}')`);
                rv.push(`(${i}, ${i}, '${pad}_${i}')`);
            }
            await runSql(`INSERT INTO hj_lock_l VALUES ${lv.join(', ')};`, admin);
            await runSql(`INSERT INTO hj_lock_r VALUES ${rv.join(', ')};`, admin);
            await runSql('ANALYZE hj_lock_l;', admin);
            await runSql('ANALYZE hj_lock_r;', admin);
        });

        afterEach(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS hj_lock_l;', admin);
            await runSql('DROP TABLE IF EXISTS hj_lock_r;', admin);
        });

        test.each([
            ['in-memory (4MB)', '4MB'],
            ['spilled to disk (4kB)', '4kB']
        ])('FOR UPDATE over PhysicalHashJoin (%s) acquires row locks on both joined base tables', async (_label, workMem) => {
            const s1 = { transaction: null };
            const s2 = { transaction: null };
            await runSql(`SET work_mem = '${workMem}';`, s1);

            const explainRes = await runSql(
                'EXPLAIN SELECT hj_lock_l.id, hj_lock_r.id FROM hj_lock_l JOIN hj_lock_r ON hj_lock_l.k = hj_lock_r.k FOR UPDATE;',
                s1
            );
            const plan = explainRes.rows.map(r => r[0]).join('\n');
            expect(plan).toContain('LockRows [FOR UPDATE]');
            expect(plan).toContain('HashJoin (INNER)');

            await runSql('BEGIN;', s1);
            const locked = await runSql(
                'SELECT hj_lock_l.id, hj_lock_r.id FROM hj_lock_l JOIN hj_lock_r ON hj_lock_l.k = hj_lock_r.k FOR UPDATE;',
                s1
            );
            expect(locked.rows.length).toBe(80);

            // Session 2 must fail NOWAIT on BOTH left and right base tables
            await runSql('BEGIN;', s2);
            await expect(
                runSql('SELECT id FROM hj_lock_l WHERE id = 10 FOR UPDATE NOWAIT;', s2)
            ).rejects.toMatchObject({ sqlState: '55P03' });

            await runSql('BEGIN;', s2);
            await expect(
                runSql('SELECT id FROM hj_lock_r WHERE id = 10 FOR UPDATE NOWAIT;', s2)
            ).rejects.toMatchObject({ sqlState: '55P03' });

            await runSql('COMMIT;', s1);

            // After commit, session 2 acquires the locks cleanly
            await runSql('BEGIN;', s2);
            expect((await runSql('SELECT id FROM hj_lock_l WHERE id = 10 FOR UPDATE NOWAIT;', s2)).rows).toEqual([[10]]);
            expect((await runSql('SELECT id FROM hj_lock_r WHERE id = 10 FOR UPDATE NOWAIT;', s2)).rows).toEqual([[10]]);
            await runSql('COMMIT;', s2);
        });
    });

    describe('5. Nested Outer HashJoins, Parameterized Residual Predicates, and Equi-Key Extraction', () => {
        afterEach(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS hj_n1;', admin);
            await runSql('DROP TABLE IF EXISTS hj_n2;', admin);
            await runSql('DROP TABLE IF EXISTS hj_n3;', admin);
        });

        test('Nested 3-way outer join ((a INNER JOIN b) RIGHT JOIN c) preserves per-table NULL padding in memory and when spilled', async () => {
            const admin = { transaction: null };
            await runSql('CREATE TABLE hj_n1 (id INTEGER PRIMARY KEY, k INTEGER, a_val TEXT);', admin);
            await runSql('CREATE TABLE hj_n2 (id INTEGER PRIMARY KEY, k INTEGER, b_val TEXT);', admin);
            await runSql('CREATE TABLE hj_n3 (id INTEGER PRIMARY KEY, k INTEGER, c_val TEXT);', admin);

            const pad = 'P'.repeat(80);
            const v1 = [];
            const v2 = [];
            const v3 = [];
            for (let i = 1; i <= 60; i++) {
                v1.push(`(${i}, ${i}, 'a_${i}_${pad}')`);
                v2.push(`(${i}, ${i}, 'b_${i}_${pad}')`);
                // Rows 51..60 in hj_n3 have keys 101..110 so they have no match in (hj_n1 JOIN hj_n2)
                const cId = i <= 50 ? i : 100 + (i - 50);
                v3.push(`(${cId}, ${cId}, 'c_${cId}_${pad}')`);
            }
            await runSql(`INSERT INTO hj_n1 VALUES ${v1.join(', ')};`, admin);
            await runSql(`INSERT INTO hj_n2 VALUES ${v2.join(', ')};`, admin);
            await runSql(`INSERT INTO hj_n3 VALUES ${v3.join(', ')};`, admin);
            await runSql('ANALYZE hj_n1;', admin);
            await runSql('ANALYZE hj_n2;', admin);
            await runSql('ANALYZE hj_n3;', admin);

            const sql = `
                SELECT hj_n1.id, hj_n2.id, hj_n3.id
                FROM hj_n1
                INNER JOIN hj_n2 ON hj_n1.k = hj_n2.k
                RIGHT JOIN hj_n3 ON hj_n2.k = hj_n3.k
                ORDER BY hj_n3.id ASC;
            `;
            const plan = (await runSql(`EXPLAIN ${sql}`, admin)).rows.map(r => r[0]).join('\n');
            expect(plan).toContain('HashJoin (RIGHT)');
            expect(plan).toContain('HashJoin (INNER)');

            const memSession = { transaction: null };
            const spillSession = { transaction: null };
            await runSql("SET work_mem = '8MB';", memSession);
            await runSql("SET work_mem = '4kB';", spillSession);

            const memRes = await runSql(sql, memSession);
            const spillRes = await runSql(sql, spillSession);
            expect(memRes.rows.length).toBe(60);
            expect(spillRes.rows).toEqual(memRes.rows);
            // Unmatched right rows must produce NULL for both hj_n1.id and hj_n2.id
            expect(spillRes.rows.slice(50)).toEqual([
                [null, null, 101],
                [null, null, 102],
                [null, null, 103],
                [null, null, 104],
                [null, null, 105],
                [null, null, 106],
                [null, null, 107],
                [null, null, 108],
                [null, null, 109],
                [null, null, 110]
            ]);
        });

        test('Parameterized residual predicate ($1) evaluates cleanly inside PhysicalHashJoin', async () => {
            const admin = { transaction: null };
            await runSql('CREATE TABLE hj_n1 (id INTEGER PRIMARY KEY, k INTEGER, score INTEGER);', admin);
            await runSql('CREATE TABLE hj_n2 (id INTEGER PRIMARY KEY, k INTEGER, bonus INTEGER);', admin);
            const v1 = [];
            const v2 = [];
            for (let i = 1; i <= 50; i++) {
                v1.push(`(${i}, ${i}, ${i * 10})`);
                v2.push(`(${i}, ${i}, ${i})`);
            }
            await runSql(`INSERT INTO hj_n1 VALUES ${v1.join(', ')};`, admin);
            await runSql(`INSERT INTO hj_n2 VALUES ${v2.join(', ')};`, admin);
            await runSql('ANALYZE hj_n1;', admin);
            await runSql('ANALYZE hj_n2;', admin);

            const sql = 'SELECT hj_n1.id, hj_n1.score, hj_n2.bonus FROM hj_n1 INNER JOIN hj_n2 ON hj_n1.k = hj_n2.k AND hj_n1.score >= $1 ORDER BY hj_n1.id ASC;';
            const plan = (await runSql(`EXPLAIN ${sql}`, admin, [480])).rows.map(r => r[0]).join('\n');
            expect(plan).toContain('HashJoin (INNER)');

            const res = await runSql(sql, admin, [480]);
            expect(res.rows).toEqual([
                [48, 480, 48],
                [49, 490, 49],
                [50, 500, 50]
            ]);
        });

        test('Optimizer.extractEquiJoinKeys handles flipped operands, constants, cross-category types, and residuals', () => {
            const optimizer = new Optimizer(null);
            const colA = (name, dataType = 'INTEGER') => ({ type: 'BoundColumn', table: 'a', column: name, dataType });
            const colB = (name, dataType = 'INTEGER') => ({ type: 'BoundColumn', table: 'b', column: name, dataType });
            const bin = (op, left, right, dataType = 'BOOLEAN') => ({ type: 'BoundBinaryExpression', operator: op, left, right, dataType });
            const lit = (value, dataType = 'INTEGER') => ({ type: 'BoundLiteral', value, dataType });

            // Flipped key (b.k1 = a.k1) + constant (1 = 1) + non-equi (a.v > b.v) + mixed-side sum (a.x + b.y = 40)
            const cond = bin(
                'AND',
                bin('AND', bin('=', colB('k1'), colA('k1')), bin('=', lit(1), lit(1))),
                bin('AND', bin('>', colA('v'), colB('v')), bin('=', bin('+', colA('x'), colB('y'), 'INTEGER'), lit(40)))
            );

            const extracted = optimizer.extractEquiJoinKeys(cond, new Set(['a']), new Set(['b']));
            expect(extracted.leftKeys).toHaveLength(1);
            expect(extracted.leftKeys[0].table).toBe('a');
            expect(extracted.leftKeys[0].column).toBe('k1');
            expect(extracted.rightKeys).toHaveLength(1);
            expect(extracted.rightKeys[0].table).toBe('b');
            expect(extracted.rightKeys[0].column).toBe('k1');
            expect(extracted.residualCondition).not.toBeNull();

            // Cross-category INT = TEXT is kept in residual rather than hashed so runtime type errors match NLJ
            const badTypeCond = bin('=', colA('id', 'INTEGER'), colB('code', 'TEXT'));
            const badExtracted = optimizer.extractEquiJoinKeys(badTypeCond, new Set(['a']), new Set(['b']));
            expect(badExtracted.leftKeys).toHaveLength(0);
            expect(badExtracted.residualCondition).toBe(badTypeCond);
        });
    });
});
