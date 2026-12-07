import fs from 'node:fs/promises';
import fsSync from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { jest } from '@jest/globals';
import parseSql from '../parser/index.js';
import { DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { GucRegistry } from '../execution-engine/GucRegistry.js';
import { createUserCancelError } from '../execution-engine/QueryCancellation.js';
import { PhysicalHashSemiJoin } from '../query-processor/physical-plan/PhysicalHashSemiJoin.js';
import { PhysicalHashAntiJoin } from '../query-processor/physical-plan/PhysicalHashAntiJoin.js';
import { LogicalPlanner } from '../query-processor/planner/LogicalPlanner.js';
import { PredicatePushdown } from '../query-processor/optimizer/PredicatePushdown.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { hashPartitionIndex, SPILL_DIR_PREFIXES } from '../query-processor/physical-plan/SpillUtils.js';

/**
 * Recursively finds the first physical plan node matching `pred`.
 * @param {Object|null} node - Root plan node
 * @param {(n: Object) => boolean} pred - Matcher predicate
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
 * Lists any lingering semi/anti-join or general spill directories in `os.tmpdir()`.
 * @returns {Promise<string[]>}
 */
async function listActiveSpillDirs() {
    const entries = await fs.readdir(os.tmpdir());
    return entries.filter(name => SPILL_DIR_PREFIXES.some(prefix => name.startsWith(prefix)));
}

describe('Hash Semi-Join & Anti-Join Operators (#106)', () => {
    let tempDir;
    let executeSql;
    let getDatabaseManager;
    let shutdown;

    const newSession = () => ({
        transaction: null,
        searchPath: ['public'],
        gucs: new GucRegistry()
    });

    const runSql = async (sql, session = newSession(), params = null) => {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session, params);
        if (typeof raw === 'string' && raw.endsWith('\0')) {
            return JSON.parse(raw.slice(0, -1));
        }
        return raw;
    };

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-106-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engine = await import('../execution-engine/index.js');
        executeSql = engine.default;
        getDatabaseManager = engine.getDatabaseManager;
        shutdown = engine.shutdown;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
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

    describe('1. work_mem Spill-to-Disk, Skew Re-partitioning, and Early LIMIT Cleanup', () => {
        beforeAll(async () => {
            const admin = newSession();
            await runSql('DROP TABLE IF EXISTS sa_spill_l;', admin);
            await runSql('DROP TABLE IF EXISTS sa_spill_r;', admin);
            await runSql('DROP TABLE IF EXISTS sa_spill_r_nonull;', admin);

            await runSql('CREATE TABLE sa_spill_l (id INTEGER PRIMARY KEY, k INTEGER, amt INTEGER, pad TEXT);', admin);
            await runSql('CREATE TABLE sa_spill_r (id INTEGER PRIMARY KEY, k INTEGER, min_amt INTEGER, pad TEXT);', admin);
            await runSql('CREATE TABLE sa_spill_r_nonull (id INTEGER PRIMARY KEY, k INTEGER, min_amt INTEGER, pad TEXT);', admin);

            const padL = 'L'.repeat(120);
            const padR = 'R'.repeat(120);
            const lVals = [];
            const rVals = [];
            const rNoNullVals = [];

            for (let i = 1; i <= 500; i++) {
                let lk;
                if (i <= 20) lk = 'NULL';
                else if (i <= 60) lk = String(((i - 21) % 10) + 1);
                else if (i <= 380) lk = String(i);
                else lk = String(1000 + i);
                lVals.push(`(${i}, ${lk}, ${i % 100}, '${padL}_${i}')`);

                let rk;
                if (i <= 10) rk = 'NULL';
                else if (i <= 50) rk = String(((i - 11) % 10) + 1);
                else if (i <= 380) rk = String(i);
                else rk = String(2000 + i);
                rVals.push(`(${i}, ${rk}, ${(i % 100) - 10}, '${padR}_${i}')`);

                const rkNonNull = rk === 'NULL' ? String(3000 + i) : rk;
                rNoNullVals.push(`(${i}, ${rkNonNull}, ${(i % 100) - 10}, '${padR}_${i}')`);
            }

            for (let start = 0; start < lVals.length; start += 100) {
                await runSql(`INSERT INTO sa_spill_l VALUES ${lVals.slice(start, start + 100).join(', ')};`, admin);
                await runSql(`INSERT INTO sa_spill_r VALUES ${rVals.slice(start, start + 100).join(', ')};`, admin);
                await runSql(`INSERT INTO sa_spill_r_nonull VALUES ${rNoNullVals.slice(start, start + 100).join(', ')};`, admin);
            }
            await runSql('ANALYZE sa_spill_l;', admin);
            await runSql('ANALYZE sa_spill_r;', admin);
            await runSql('ANALYZE sa_spill_r_nonull;', admin);
        });

        afterAll(async () => {
            const admin = newSession();
            await runSql('DROP TABLE IF EXISTS sa_spill_l;', admin);
            await runSql('DROP TABLE IF EXISTS sa_spill_r;', admin);
            await runSql('DROP TABLE IF EXISTS sa_spill_r_nonull;', admin);
        });

        test('Spilled Hash Semi/Anti Join under work_mem=64kB matches in-memory results and cleans up spill dirs', async () => {
            const memSession = newSession();
            const spillSession = newSession();
            await runSql("SET work_mem = '16MB';", memSession);
            await runSql("SET work_mem = '64kB';", spillSession);

            const queries = [
                'SELECT id FROM sa_spill_l WHERE k IN (SELECT k FROM sa_spill_r) ORDER BY id',
                'SELECT id FROM sa_spill_l WHERE k NOT IN (SELECT k FROM sa_spill_r_nonull) ORDER BY id',
                'SELECT id FROM sa_spill_l WHERE k NOT IN (SELECT k FROM sa_spill_r) ORDER BY id',
                'SELECT id FROM sa_spill_l l WHERE EXISTS (SELECT 1 FROM sa_spill_r r WHERE r.k = l.k) ORDER BY id',
                'SELECT id FROM sa_spill_l l WHERE NOT EXISTS (SELECT 1 FROM sa_spill_r r WHERE r.k = l.k) ORDER BY id',
                'SELECT id FROM sa_spill_l l WHERE EXISTS (SELECT 1 FROM sa_spill_r r WHERE r.k = l.k AND r.min_amt < l.amt) ORDER BY id',
                'SELECT id FROM sa_spill_l l WHERE NOT EXISTS (SELECT 1 FROM sa_spill_r r WHERE r.k = l.k AND r.min_amt < l.amt) ORDER BY id'
            ];

            const beforeDirs = await listActiveSpillDirs();
            for (const sql of queries) {
                const memRes = await runSql(sql, memSession);
                const spillRes = await runSql(sql, spillSession);
                expect(spillRes.rows).toEqual(memRes.rows);
            }

            // EXPLAIN ANALYZE confirms Hash Semi Join / Hash Anti Join execution
            const eaSemi = (await runSql(
                'EXPLAIN ANALYZE SELECT id FROM sa_spill_l WHERE k IN (SELECT k FROM sa_spill_r)',
                spillSession
            )).rows.map(r => r[0]).join('\n');
            expect(eaSemi).toContain('Hash Semi Join');
            expect(eaSemi).toContain('actual rows=');

            const eaAnti = (await runSql(
                'EXPLAIN ANALYZE SELECT id FROM sa_spill_l WHERE k NOT IN (SELECT k FROM sa_spill_r_nonull)',
                spillSession
            )).rows.map(r => r[0]).join('\n');
            expect(eaAnti).toContain('Hash Anti Join (NOT_IN)');
            expect(eaAnti).toContain('actual rows=');

            // Early LIMIT termination while streaming spilled partitions cleans up spillDir
            const limitRes = await runSql(
                'SELECT id FROM sa_spill_l WHERE k IN (SELECT k FROM sa_spill_r) LIMIT 5',
                spillSession
            );
            expect(limitRes.rows.length).toBe(5);

            const afterDirs = await listActiveSpillDirs();
            expect(afterDirs).toEqual(beforeDirs);
        });

        test('White-box verification confirms spill stats, recursive repartitioning on skewed keys, and single-key skew fallback', async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const binder = new Binder(db.catalog);
            const planner = new LogicalPlanner();
            const pushdown = new PredicatePushdown();
            const optimizer = new Optimizer(db.catalog);

            // Verify real SQL query triggers spill in PhysicalHashSemiJoin and PhysicalHashAntiJoin
            for (const { sql, nodeType } of [
                { sql: 'SELECT id FROM sa_spill_l WHERE k IN (SELECT k FROM sa_spill_r_nonull);', nodeType: 'PhysicalHashSemiJoin' },
                { sql: 'SELECT id FROM sa_spill_l WHERE k NOT IN (SELECT k FROM sa_spill_r_nonull);', nodeType: 'PhysicalHashAntiJoin' }
            ]) {
                const bound = binder.bind(parseSql(sql));
                const physical = optimizer.optimize(pushdown.optimize(planner.plan(bound)));
                const opNode = findPlanNode(physical, n => n.type === nodeType);
                expect(opNode).not.toBeNull();

                const leftDesc = db.catalog.resolveTable('public', 'sa_spill_l');
                const ctx = {
                    catalog: db.catalog,
                    lsm: db.lsm,
                    tables: db.tables,
                    indexManager: db.indexManager,
                    txManager: db.txManager,
                    lockManager: db.lockManager,
                    ssiManager: db.ssiManager,
                    readTs: Infinity,
                    columns: leftDesc.columns.map(c => ({ ...c, schemaName: 'public', tableName: 'sa_spill_l', tableAlias: null })),
                    selectExpressions: bound.selectList,
                    fromClause: bound,
                    workMem: '8kB'
                };

                const rows = [];
                for await (const r of opNode.execute(ctx)) {
                    rows.push(r);
                }
                expect(opNode.lastExecutionStats.spilled).toBe(true);
                expect(opNode.lastExecutionStats.partitions).toBe(16);
                expect(fsSync.existsSync(opNode.lastExecutionStats.spillDir)).toBe(false);
                expect(rows.length).toBeGreaterThan(50);
            }

            // Recursive repartitioning test: 48 distinct keys all hashing to partition 0 at depth 0
            const skewedKeys = [];
            for (let cand = 0; skewedKeys.length < 48 && cand < 10000; cand++) {
                const k = `skew_${cand}_${'x'.repeat(20)}`;
                if (hashPartitionIndex(`str:${JSON.stringify(k)}`, 16, 0) === 0) {
                    skewedKeys.push(k);
                }
            }
            expect(skewedKeys.length).toBe(48);

            const leftRows = skewedKeys.map((k, idx) => [idx, k]);
            leftRows.push([999, 'unmatched_key']);
            const rightRows = skewedKeys.slice(0, 30).map((k, idx) => [idx, k]);

            const makeStream = (rows, tblName) => ({
                tableName: tblName,
                alias: null,
                tableDescriptor: { columns: [{ name: 'id' }, { name: 'k' }] },
                async *execute() {
                    for (const r of rows) yield r;
                }
            });

            const leftKey = { type: 'BoundColumn', column: 'k', table: 'l' };
            const rightKey = { type: 'BoundColumn', column: 'k', table: 'r' };
            const ctx = {
                tables: new Map([
                    ['l', { columns: [{ name: 'id' }, { name: 'k' }] }],
                    ['r', { columns: [{ name: 'id' }, { name: 'k' }] }]
                ]),
                columns: [
                    { name: 'id', tableName: 'l' },
                    { name: 'k', tableName: 'l' },
                    { name: 'id', tableName: 'r' },
                    { name: 'k', tableName: 'r' }
                ],
                workMem: 1024
            };

            const semi = new PhysicalHashSemiJoin(
                makeStream(leftRows, 'l'),
                makeStream(rightRows, 'r'),
                [leftKey],
                [rightKey],
                null,
                null,
                false
            );
            const semiOut = [];
            for await (const r of semi.execute(ctx)) semiOut.push(r[0]);
            expect(semi.lastExecutionStats.spilled).toBe(true);
            expect(semi.lastExecutionStats.repartitions).toBeGreaterThan(0);
            expect(semiOut.sort((a, b) => a - b)).toEqual(Array.from({ length: 30 }, (_, i) => i));

            const anti = new PhysicalHashAntiJoin(
                makeStream(leftRows, 'l'),
                makeStream(rightRows, 'r'),
                [leftKey],
                [rightKey],
                'NOT_IN',
                null,
                null,
                false
            );
            const antiOut = [];
            for await (const r of anti.execute(ctx)) antiOut.push(r[0]);
            expect(anti.lastExecutionStats.spilled).toBe(true);
            expect(anti.lastExecutionStats.repartitions).toBeGreaterThan(0);
            const expectedAnti = [...Array.from({ length: 18 }, (_, i) => i + 30), 999];
            expect(antiOut.sort((a, b) => a - b)).toEqual(expectedAnti);

            // Pure single-key skew (all identical keys): falls back cleanly without infinite repartitioning
            const hotLeft = [[1, 'hot'], [2, 'hot'], [3, 'cold']];
            const hotRight = Array.from({ length: 20 }, (_, i) => [i, 'hot']);
            const hotSemi = new PhysicalHashSemiJoin(
                makeStream(hotLeft, 'l'),
                makeStream(hotRight, 'r'),
                [leftKey],
                [rightKey],
                { type: 'BoundBinaryExpression', operator: 'GREATER_THAN_OR_EQUAL', left: { type: 'BoundColumn', column: 'id', table: 'l' }, right: { type: 'BoundLiteral', value: 2 } },
                null,
                false
            );
            const hotOut = [];
            for await (const r of hotSemi.execute({ ...ctx, workMem: 256 })) hotOut.push(r[0]);
            expect(hotOut).toEqual([2]);
            expect(hotSemi.lastExecutionStats.spilled).toBe(true);
        });
    });

    describe('2. PlanCache Freshness & MVCC Snapshot Isolation (No Plan-Time Literal Folding)', () => {
        beforeEach(async () => {
            const admin = newSession();
            await runSql('DROP TABLE IF EXISTS pc_outer;', admin);
            await runSql('DROP TABLE IF EXISTS pc_inner;', admin);
            await runSql('CREATE TABLE pc_outer (id INTEGER PRIMARY KEY, k INTEGER);', admin);
            await runSql('CREATE TABLE pc_inner (id INTEGER PRIMARY KEY, k INTEGER);', admin);
            await runSql('INSERT INTO pc_outer VALUES (1, 10), (2, 20), (3, 30);', admin);
            await runSql('INSERT INTO pc_inner VALUES (1, 10);', admin);
        });

        afterEach(async () => {
            const admin = newSession();
            await runSql('DROP TABLE IF EXISTS pc_outer;', admin);
            await runSql('DROP TABLE IF EXISTS pc_inner;', admin);
        });

        test('PlanCache hits reflect subsequent INSERT/DELETE/NULL mutations on inner table immediately', async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const cache = db.planCache;
            cache.resetStats();

            const sess = newSession();
            const planSpy = jest.spyOn(db.planExecutor.logicalPlanner, 'plan');
            try {
                // First run compiles and caches the semi-join and anti-join plans
                expect((await runSql('SELECT id FROM pc_outer WHERE k IN (SELECT k FROM pc_inner) ORDER BY id', sess)).rows).toEqual([[1]]);
                expect((await runSql('SELECT id FROM pc_outer WHERE k NOT IN (SELECT k FROM pc_inner) ORDER BY id', sess)).rows).toEqual([[2], [3]]);
                expect((await runSql('SELECT id FROM pc_outer o WHERE EXISTS (SELECT 1 FROM pc_inner i WHERE i.k = o.k) ORDER BY id', sess)).rows).toEqual([[1]]);
                expect((await runSql('SELECT id FROM pc_outer o WHERE NOT EXISTS (SELECT 1 FROM pc_inner i WHERE i.k = o.k) ORDER BY id', sess)).rows).toEqual([[2], [3]]);
                const callsAfterFirst = planSpy.mock.calls.length;

                // Insert k=20 into pc_inner: cached plans MUST see 20 immediately without re-planning
                await runSql('INSERT INTO pc_inner VALUES (2, 20);', sess);
                expect((await runSql('SELECT id FROM pc_outer WHERE k IN (SELECT k FROM pc_inner) ORDER BY id', sess)).rows).toEqual([[1], [2]]);
                expect((await runSql('SELECT id FROM pc_outer WHERE k NOT IN (SELECT k FROM pc_inner) ORDER BY id', sess)).rows).toEqual([[3]]);
                expect((await runSql('SELECT id FROM pc_outer o WHERE EXISTS (SELECT 1 FROM pc_inner i WHERE i.k = o.k) ORDER BY id', sess)).rows).toEqual([[1], [2]]);
                expect((await runSql('SELECT id FROM pc_outer o WHERE NOT EXISTS (SELECT 1 FROM pc_inner i WHERE i.k = o.k) ORDER BY id', sess)).rows).toEqual([[3]]);
                expect(planSpy).toHaveBeenCalledTimes(callsAfterFirst);
                expect(cache.getStats().hits).toBeGreaterThanOrEqual(4);

                // Insert NULL into pc_inner: NOT IN flips to 0 rows while NOT EXISTS still returns [3]
                await runSql('INSERT INTO pc_inner VALUES (3, NULL);', sess);
                expect((await runSql('SELECT id FROM pc_outer WHERE k NOT IN (SELECT k FROM pc_inner) ORDER BY id', sess)).rows).toEqual([]);
                expect((await runSql('SELECT id FROM pc_outer o WHERE NOT EXISTS (SELECT 1 FROM pc_inner i WHERE i.k = o.k) ORDER BY id', sess)).rows).toEqual([[3]]);
                expect(planSpy).toHaveBeenCalledTimes(callsAfterFirst);
            } finally {
                planSpy.mockRestore();
            }
        });

        test('REPEATABLE READ snapshot isolation and RYOW uncommitted overlay are respected across PlanCache hits', async () => {
            const s1 = newSession();
            const s2 = newSession();

            // Warm PlanCache
            expect((await runSql('SELECT id FROM pc_outer WHERE k IN (SELECT k FROM pc_inner) ORDER BY id', s1)).rows).toEqual([[1]]);
            expect((await runSql('SELECT id FROM pc_outer WHERE k NOT IN (SELECT k FROM pc_inner) ORDER BY id', s1)).rows).toEqual([[2], [3]]);

            // Start REPEATABLE READ transaction in s1 before s2 inserts (2, 20) and (3, NULL)
            await runSql('BEGIN;', s1);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s1);
            // Force snapshot acquisition on s1
            expect((await runSql('SELECT id FROM pc_outer WHERE k IN (SELECT k FROM pc_inner) ORDER BY id', s1)).rows).toEqual([[1]]);

            // s2 commits (2, 20) and (3, NULL)
            await runSql('INSERT INTO pc_inner VALUES (2, 20), (3, NULL);', s2);

            // s1 MUST still see its pre-s2 snapshot (10 only, no NULL!)
            expect((await runSql('SELECT id FROM pc_outer WHERE k IN (SELECT k FROM pc_inner) ORDER BY id', s1)).rows).toEqual([[1]]);
            expect((await runSql('SELECT id FROM pc_outer WHERE k NOT IN (SELECT k FROM pc_inner) ORDER BY id', s1)).rows).toEqual([[2], [3]]);

            // s1 inserts (4, 30) into its own uncommitted writeOverlay -> RYOW must see 30 immediately
            await runSql('INSERT INTO pc_inner VALUES (4, 30);', s1);
            expect((await runSql('SELECT id FROM pc_outer WHERE k IN (SELECT k FROM pc_inner) ORDER BY id', s1)).rows).toEqual([[1], [3]]);

            await runSql('COMMIT;', s1);

            // s2 sees both s2's committed rows (20, NULL) and s1's committed row (30)
            expect((await runSql('SELECT id FROM pc_outer WHERE k IN (SELECT k FROM pc_inner) ORDER BY id', s2)).rows).toEqual([[1], [2], [3]]);
            expect((await runSql('SELECT id FROM pc_outer WHERE k NOT IN (SELECT k FROM pc_inner) ORDER BY id', s2)).rows).toEqual([]);
        });
    });

    describe('3. temp_file_limit (53400) and Cooperative Cancellation (57014)', () => {
        beforeAll(async () => {
            const admin = newSession();
            await runSql('DROP TABLE IF EXISTS sa_res_l;', admin);
            await runSql('DROP TABLE IF EXISTS sa_res_r;', admin);
            await runSql('CREATE TABLE sa_res_l (id INTEGER PRIMARY KEY, k TEXT, payload TEXT);', admin);
            await runSql('CREATE TABLE sa_res_r (id INTEGER PRIMARY KEY, k TEXT, payload TEXT);', admin);

            const pad = 'P'.repeat(240);
            const vals = [];
            for (let i = 1; i <= 500; i++) {
                const key = `k_${String(i).padStart(4, '0')}_${'K'.repeat(80)}`;
                vals.push(`(${i}, '${key}', '${pad}_${i}')`);
            }
            for (let start = 0; start < vals.length; start += 100) {
                await runSql(`INSERT INTO sa_res_l VALUES ${vals.slice(start, start + 100).join(', ')};`, admin);
                await runSql(`INSERT INTO sa_res_r VALUES ${vals.slice(start, start + 100).join(', ')};`, admin);
            }
            await runSql('ANALYZE sa_res_l;', admin);
            await runSql('ANALYZE sa_res_r;', admin);
        });

        afterAll(async () => {
            const admin = newSession();
            await runSql('DROP TABLE IF EXISTS sa_res_l;', admin);
            await runSql('DROP TABLE IF EXISTS sa_res_r;', admin);
        });

        test('temp_file_limit enforces SQLSTATE 53400 on spilled semi/anti-joins and cleans up spill directories', async () => {
            const sess = newSession();
            const beforeDirs = new Set(await listActiveSpillDirs());

            await runSql("SET work_mem = '64kB';", sess);
            await runSql("SET temp_file_limit = '1kB';", sess);

            const queries = [
                'SELECT id FROM sa_res_l WHERE k IN (SELECT k FROM sa_res_r)',
                'SELECT id FROM sa_res_l WHERE k NOT IN (SELECT k FROM sa_res_r)',
                'SELECT id FROM sa_res_l l WHERE EXISTS (SELECT 1 FROM sa_res_r r WHERE r.k = l.k)',
                'SELECT id FROM sa_res_l l WHERE NOT EXISTS (SELECT 1 FROM sa_res_r r WHERE r.k = l.k)'
            ];

            for (const sql of queries) {
                await expect(runSql(sql, sess)).rejects.toMatchObject({ sqlState: '53400' });
            }

            await runSql("SET temp_file_limit = '-1';", sess);
            await runSql("SET work_mem = '4MB';", sess);

            const afterDirs = await listActiveSpillDirs();
            const leaked = afterDirs.filter(d => !beforeDirs.has(d));
            expect(leaked).toEqual([]);
        });

        test('Cooperative cancellation aborts PhysicalHashSemiJoin and PhysicalHashAntiJoin with SQLSTATE 57014', async () => {
            const beforeDirs = new Set(await listActiveSpillDirs());
            const makeAbortStream = (count, controller, abortAt) => ({
                tableName: 't',
                alias: null,
                tableDescriptor: { columns: [{ name: 'id' }, { name: 'k' }, { name: 'pad' }] },
                async *execute() {
                    for (let i = 1; i <= count; i++) {
                        if (i === abortAt && !controller.signal.aborted) {
                            controller.abort(createUserCancelError());
                        }
                        yield [i, i, 'X'.repeat(120)];
                    }
                }
            });

            const leftKey = { type: 'BoundColumn', column: 'k', table: 't' };
            const rightKey = { type: 'BoundColumn', column: 'k', table: 't' };
            const baseCtx = {
                tables: new Map([['t', { columns: [{ name: 'id' }, { name: 'k' }, { name: 'pad' }] }]]),
                columns: [
                    { name: 'id', tableName: 't' },
                    { name: 'k', tableName: 't' },
                    { name: 'pad', tableName: 't' }
                ]
            };

            // 1. Cancel during build phase (spilled path)
            for (const NodeCtor of [PhysicalHashSemiJoin, PhysicalHashAntiJoin]) {
                const sess = newSession();
                const ctrl = new AbortController();
                sess.activeQueryController = ctrl;

                const node = NodeCtor === PhysicalHashSemiJoin
                    ? new PhysicalHashSemiJoin(
                        makeAbortStream(100, ctrl, 999),
                        makeAbortStream(600, ctrl, 300),
                        [leftKey],
                        [rightKey],
                        null,
                        null,
                        false
                    )
                    : new PhysicalHashAntiJoin(
                        makeAbortStream(100, ctrl, 999),
                        makeAbortStream(600, ctrl, 300),
                        [leftKey],
                        [rightKey],
                        'NOT_IN',
                        null,
                        null,
                        false
                    );

                await expect(async () => {
                    for await (const row of node.execute({ ...baseCtx, session: sess, workMem: '4kB' })) {
                        void row;
                    }
                }).rejects.toMatchObject({ sqlState: '57014' });
            }

            // 2. Cancel during probe phase (in-memory path)
            for (const NodeCtor of [PhysicalHashSemiJoin, PhysicalHashAntiJoin]) {
                const sess = newSession();
                const ctrl = new AbortController();
                sess.activeQueryController = ctrl;

                const node = NodeCtor === PhysicalHashSemiJoin
                    ? new PhysicalHashSemiJoin(
                        makeAbortStream(600, ctrl, 300),
                        makeAbortStream(50, ctrl, 999),
                        [leftKey],
                        [rightKey],
                        null,
                        null,
                        false
                    )
                    : new PhysicalHashAntiJoin(
                        makeAbortStream(600, ctrl, 300),
                        makeAbortStream(50, ctrl, 999),
                        [leftKey],
                        [rightKey],
                        'NOT_EXISTS',
                        null,
                        null,
                        false
                    );

                await expect(async () => {
                    for await (const row of node.execute({ ...baseCtx, session: sess, workMem: '4MB' })) {
                        void row;
                    }
                }).rejects.toMatchObject({ sqlState: '57014' });
            }

            // 3. End-to-end SQL cancellation via LSM scan hook
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const origScan = db.lsm.scanVersioned.bind(db.lsm);
            const sess = newSession();
            let reads = 0;
            db.lsm.scanVersioned = async function* wrappedScan(...args) {
                for await (const entry of origScan(...args)) {
                    reads += 1;
                    if (reads >= 270 && sess.activeQueryController && !sess.activeQueryController.signal.aborted) {
                        sess.activeQueryController.abort(createUserCancelError());
                    }
                    yield entry;
                }
            };
            try {
                await expect(
                    runSql('SELECT id FROM sa_res_l WHERE k IN (SELECT k FROM sa_res_r)', sess)
                ).rejects.toMatchObject({ sqlState: '57014' });
            } finally {
                db.lsm.scanVersioned = origScan;
            }

            const afterDirs = await listActiveSpillDirs();
            const leaked = afterDirs.filter(d => !beforeDirs.has(d));
            expect(leaked).toEqual([]);
        });
    });
});
