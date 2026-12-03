import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { jest } from '@jest/globals';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import executeSql, { runWithDatabaseManager, shutdown } from '../execution-engine/index.js';
import parseSql from '../parser/index.js';
import { QueryProxy } from '../networking/pgwire/QueryProxy.js';
import { analyzeAndKeyBoundNode } from '../query-processor/optimizer/PlanCache.js';

describe('Common Table Expressions (WITH / CTEs) — PlanCache, Params, RBAC, Locks & QueryProxy (#137)', () => {
    let tmpDir;
    let dbMgr;

    beforeEach(async () => {
        tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-cte-test-'));
        dbMgr = new DatabaseManager(tmpDir);
        await dbMgr.open();
    });

    afterEach(async () => {
        await dbMgr.closeAll().catch(() => {});
        await fs.rm(tmpDir, { recursive: true, force: true });
    });

    afterAll(async () => {
        await shutdown();
    });

    async function runQuery(sql, session = { transaction: null, user: 'postgres' }, params = null) {
        return runWithDatabaseManager(dbMgr, async () => {
            const ast = parseSql(sql);
            const raw = await executeSql(ast, session, params);
            return JSON.parse(raw.slice(0, -1));
        });
    }

    function runProxy(sql, session = { transaction: null, user: 'postgres' }, options = {}) {
        return runWithDatabaseManager(dbMgr, () => new Promise((resolve, reject) => {
            QueryProxy.execute(sql, session, (err, res) => (err ? reject(err) : resolve(res)), options);
        }));
    }

    test('PlanCache caches CTE plans, tracks underlying base tables, and invalidates on DDL/ANALYZE/TRUNCATE', async () => {
        await runQuery('CREATE TABLE cte_items (id INTEGER PRIMARY KEY, grp INTEGER, label TEXT)');
        await runQuery("INSERT INTO cte_items VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 20, 'c')");
        await runQuery('CREATE TABLE cte_unrelated (id INTEGER PRIMARY KEY, v TEXT)');
        await runQuery("INSERT INTO cte_unrelated VALUES (1, 'keep')");

        const db = dbMgr.getDatabase(DEFAULT_DATABASE);
        const cache = db.planCache;
        cache.resetStats();

        const sql = 'WITH filtered AS (SELECT id, label FROM cte_items WHERE grp = 20) SELECT id, label FROM filtered ORDER BY id';

        const optSpy = jest.spyOn(db.planExecutor.optimizer, 'optimize');
        const planSpy = jest.spyOn(db.planExecutor.logicalPlanner, 'plan');
        try {
            const r1 = await runQuery(sql);
            expect(r1.rows).toEqual([[2, 'b'], [3, 'c']]);
            const optAfterFirst = optSpy.mock.calls.length;
            const planAfterFirst = planSpy.mock.calls.length;
            expect(planAfterFirst).toBeGreaterThanOrEqual(1);

            // Repeat executions hit PlanCache for both outer query and CTE body
            for (let i = 0; i < 3; i++) {
                const r = await runQuery(sql);
                expect(r.rows).toEqual([[2, 'b'], [3, 'c']]);
            }
            expect(optSpy).toHaveBeenCalledTimes(optAfterFirst);
            expect(planSpy).toHaveBeenCalledTimes(planAfterFirst);
            expect(cache.getStats().hits).toBeGreaterThanOrEqual(6);
        } finally {
            optSpy.mockRestore();
            planSpy.mockRestore();
        }

        // Also cache an unrelated query to verify targeted invalidation
        await runQuery('SELECT v FROM cte_unrelated WHERE id = 1');
        const sizeBeforeDdl = cache.getStats().size;
        expect(sizeBeforeDdl).toBeGreaterThanOrEqual(3);

        // CREATE INDEX on underlying table referenced only inside the CTE invalidates CTE plans, keeping cte_unrelated
        await runQuery('CREATE INDEX idx_cte_items_grp ON cte_items (grp)');
        expect(cache.getStats().size).toBe(1);

        // Re-cache CTE query and verify ANALYZE invalidates it
        await runQuery(sql);
        expect(cache.getStats().size).toBeGreaterThanOrEqual(3);
        await runQuery('ANALYZE cte_items');
        expect(cache.getStats().size).toBe(1);

        // Re-cache CTE query and verify TRUNCATE invalidates it
        await runQuery(sql);
        expect(cache.getStats().size).toBeGreaterThanOrEqual(3);
        await runQuery('TRUNCATE cte_items');
        expect(cache.getStats().size).toBe(1);
    });

    test('Chained/reused CTEs execute once per query (O(1) per CTE) and avoid exponential AST key blowup', async () => {
        await runQuery('CREATE TABLE cte_base (id INTEGER PRIMARY KEY, val INTEGER)');
        await runQuery('INSERT INTO cte_base VALUES (1, 10), (2, 20)');

        const db = dbMgr.getDatabase(DEFAULT_DATABASE);
        const collectSpy = jest.spyOn(db.planExecutor, '_executeSelectAsProjectedRows');
        try {
            const sql = `
                WITH
                    a AS (SELECT id, val FROM cte_base),
                    b AS (SELECT a1.id, a1.val + a2.val AS val FROM a a1 JOIN a a2 ON a1.id = a2.id),
                    c AS (SELECT b1.id, b1.val + b2.val AS val FROM b b1 JOIN b b2 ON b1.id = b2.id)
                SELECT c1.id, c1.val + c2.val AS total
                FROM c c1 JOIN c c2 ON c1.id = c2.id
                ORDER BY c1.id
            `;
            const res = await runQuery(sql);
            expect(res.rows).toEqual([[1, 80], [2, 160]]);
            // 3 distinct CTEs (a, b, c) -> each must execute exactly once despite 2^3 = 8 leaf paths
            expect(collectSpy).toHaveBeenCalledTimes(3);
        } finally {
            collectSpy.mockRestore();
        }

        // Verify analyzeAndKeyBoundNode deduplicates CTE subtrees and captures public.cte_base cleanly
        const { Binder } = await import('../query-processor/binder/Binder.js');
        const binder = new Binder(db.catalog, ['public']);
        const bound = binder.bind(parseSql(`
            WITH
                a AS (SELECT id, val FROM cte_base),
                b AS (SELECT a1.id, a2.val FROM a a1 JOIN a a2 ON a1.id = a2.id)
            SELECT b1.id, b2.val FROM b b1 JOIN b b2 ON b1.id = b2.id
        `));
        const { key, tables } = analyzeAndKeyBoundNode(bound);
        expect(Array.from(tables)).toEqual(['public.cte_base']);
        expect(key).toContain('cteRef:');
    });

    test('Parameterized CTEs ($1, $2) work across Describe, Execution, and PlanCache', async () => {
        await runQuery('CREATE TABLE cte_orders (id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER)');
        await runQuery('INSERT INTO cte_orders VALUES (1, 100, 50), (2, 100, 75), (3, 200, 120)');

        const sql = `
            WITH cust_orders AS (
                SELECT id, amount FROM cte_orders WHERE customer_id = $1
            )
            SELECT id, amount FROM cust_orders WHERE amount >= $2 ORDER BY id
        `;

        const session = { transaction: null, user: 'postgres' };
        const desc = runWithDatabaseManager(dbMgr, () => QueryProxy.describeStatement(sql, session, []));
        expect(desc.isEmpty).toBe(false);
        expect(desc.inferredParamTypes).toEqual(['INTEGER', 'INTEGER']);
        expect(desc.resultFields.map(f => f.name)).toEqual(['id', 'amount']);

        const r1 = await runProxy(sql, session, { params: [100, 60] });
        expect(r1.rows).toEqual([[2, 75]]);
        expect(r1.command).toBe('SELECT 1');

        const r2 = await runProxy(sql, session, { params: [200, 100] });
        expect(r2.rows).toEqual([[3, 120]]);
        expect(r2.command).toBe('SELECT 1');
    });

    test('RBAC enforces SELECT privileges on tables referenced inside CTEs', async () => {
        await runQuery('CREATE TABLE cte_secret (id INTEGER PRIMARY KEY, secret TEXT)');
        await runQuery("INSERT INTO cte_secret VALUES (1, 'top-secret')");
        await runQuery('CREATE TABLE cte_public_target (id INTEGER PRIMARY KEY, val TEXT)');
        await runQuery('CREATE ROLE cte_reader LOGIN');
        await runQuery('GRANT INSERT ON cte_public_target TO cte_reader');

        const readerSession = { transaction: null, user: 'cte_reader' };

        // Unprivileged role cannot read cte_secret via a CTE
        await expect(
            runProxy('WITH s AS (SELECT id, secret FROM cte_secret) SELECT id, secret FROM s', readerSession)
        ).rejects.toMatchObject({ code: '42501' });

        // Even an unused CTE referencing cte_secret enforces SELECT privilege at bind time
        await expect(
            runProxy('WITH s AS (SELECT id FROM cte_secret) SELECT 1', readerSession)
        ).rejects.toMatchObject({ code: '42501' });

        // WITH ... INSERT INTO target SELECT FROM secret_cte fails without SELECT on cte_secret
        await expect(
            runProxy('WITH s AS (SELECT id, secret FROM cte_secret) INSERT INTO cte_public_target SELECT id, secret FROM s', readerSession)
        ).rejects.toMatchObject({ code: '42501' });

        // Grant SELECT on cte_secret -> now both SELECT and WITH ... INSERT succeed
        await runQuery('GRANT SELECT ON cte_secret TO cte_reader');

        const selRes = await runProxy('WITH s AS (SELECT id, secret FROM cte_secret) SELECT id, secret FROM s', readerSession);
        expect(selRes.rows).toEqual([[1, 'top-secret']]);

        const insRes = await runProxy(
            'WITH s AS (SELECT id, secret FROM cte_secret) INSERT INTO cte_public_target SELECT id, secret FROM s',
            readerSession
        );
        expect(insRes.command).toBe('INSERT 0 1');
    });

    test('QueryProxy emits accurate command tags and SQLSTATE codes for WITH statements', async () => {
        await runQuery('CREATE TABLE cte_dml (id INTEGER PRIMARY KEY, val INTEGER)');
        await runQuery('INSERT INTO cte_dml VALUES (1, 10), (2, 20), (3, 30)');

        const session = { transaction: null, user: 'postgres' };

        const sel = await runProxy('WITH c AS (SELECT id, val FROM cte_dml WHERE id <= 2) SELECT id, val FROM c ORDER BY id', session);
        expect(sel.command).toBe('SELECT 2');
        expect(sel.rows).toEqual([[1, 10], [2, 20]]);

        const setOp = await runProxy('WITH c AS (SELECT id FROM cte_dml) SELECT id FROM c WHERE id = 1 UNION SELECT id FROM c WHERE id = 3', session);
        expect(setOp.command).toBe('SELECT 2');

        const ins = await runProxy('WITH src AS (SELECT 4 AS id, 40 AS val UNION ALL SELECT 5, 50) INSERT INTO cte_dml SELECT id, val FROM src', session);
        expect(ins.command).toBe('INSERT 0 2');

        const upd = await runProxy('WITH bump AS (SELECT id, val + 5 AS next_val FROM cte_dml WHERE id IN (1, 2)) UPDATE cte_dml SET val = bump.next_val FROM bump WHERE cte_dml.id = bump.id', session);
        expect(upd.command).toBe('UPDATE 2');

        const del = await runProxy('WITH drop_ids AS (SELECT id FROM cte_dml WHERE id >= 4) DELETE FROM cte_dml USING drop_ids WHERE cte_dml.id = drop_ids.id', session);
        expect(del.command).toBe('DELETE 2');

        // EXPLAIN shows CTE Scan cleanly
        const exp = await runProxy('EXPLAIN WITH c AS (SELECT id, val FROM cte_dml WHERE id = 1) SELECT id, val FROM c', session);
        const planText = exp.rows.map(r => r[0]).join('\n');
        expect(planText).toContain('CTE Scan on c');

        // SQLSTATE verification for CTE errors
        await expect(
            runProxy('WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r', session)
        ).rejects.toMatchObject({ code: '0A000' });

        await expect(
            runProxy('WITH a AS (SELECT 1), a AS (SELECT 2) SELECT * FROM a', session)
        ).rejects.toMatchObject({ code: '42P07' });

        await expect(
            runProxy('WITH a AS (SELECT * FROM b_missing), b_missing AS (SELECT 1) SELECT * FROM a', session)
        ).rejects.toMatchObject({ code: '42P01' });

        await expect(
            runProxy('WITH a(x, y) AS (SELECT 1) SELECT x FROM a', session)
        ).rejects.toMatchObject({ code: '42601' });
    });

    test('WITH ... SELECT acquires ACCESS SHARE table locks on underlying real tables inside CTEs', async () => {
        await runQuery('CREATE TABLE cte_locked (id INTEGER PRIMARY KEY, val INTEGER)');
        await runQuery('INSERT INTO cte_locked VALUES (1, 100)');

        const sessA = { transaction: null, user: 'postgres' };
        const sessB = { transaction: null, user: 'postgres' };

        await runProxy('BEGIN', sessA);
        await runProxy('LOCK TABLE cte_locked IN ACCESS EXCLUSIVE MODE', sessA);

        // Session B sets a short lock_timeout and queries cte_locked through a CTE -> must block and hit 55P03
        await runProxy("SET lock_timeout = '50ms'", sessB);
        await expect(
            runProxy('WITH c AS (SELECT id, val FROM cte_locked) SELECT id, val FROM c', sessB)
        ).rejects.toMatchObject({ code: '55P03' });

        await runProxy('ROLLBACK', sessA);
        const afterUnlock = await runProxy('WITH c AS (SELECT id, val FROM cte_locked) SELECT id, val FROM c', sessB);
        expect(afterUnlock.rows).toEqual([[1, 100]]);
    });
});
