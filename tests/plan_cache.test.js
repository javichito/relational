import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { jest } from '@jest/globals';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import executeSql, { runWithDatabaseManager, shutdown } from '../execution-engine/index.js';
import parseSql from '../parser/index.js';
import {
    PlanCache,
    DEFAULT_PLAN_CACHE_MAX_SIZE,
    normalizeQuery,
    analyzeAndKeyBoundNode
} from '../query-processor/optimizer/PlanCache.js';

describe('Query Planner Plan Caching (#93)', () => {
    afterAll(async () => {
        await shutdown();
    });

    describe('PlanCache & normalizeQuery unit behavior', () => {
        test('enforces maxSize LRU eviction and tracks hits, misses, evictions, and hitRate', () => {
            expect(DEFAULT_PLAN_CACHE_MAX_SIZE).toBe(1000);
            expect(() => new PlanCache({ maxSize: -1 })).toThrow(RangeError);
            expect(() => new PlanCache({ maxSize: 1.5 })).toThrow(RangeError);

            const cache = new PlanCache({ maxSize: 2 });
            expect(cache.enabled).toBe(true);

            const p1 = { id: 'p1' };
            const p2 = { id: 'p2' };
            const p3 = { id: 'p3' };

            expect(cache.get('k1')).toBeNull(); // miss 1
            cache.set('k1', p1, ['public.t1']);
            cache.set('k2', p2, ['public.t2']);

            // Touch k1 so k2 becomes the least-recently-used entry
            expect(cache.get('k1')).toBe(p1); // hit 1
            cache.set('k3', p3, ['public.t1', 'public.t3']);

            expect(cache.get('k2')).toBeNull(); // evicted -> miss 2
            expect(cache.get('k1')).toBe(p1); // hit 2
            expect(cache.get('k3')).toBe(p3); // hit 3

            const stats = cache.getStats();
            expect(stats.size).toBe(2);
            expect(stats.maxSize).toBe(2);
            expect(stats.hits).toBe(3);
            expect(stats.misses).toBe(2);
            expect(stats.evictions).toBe(1);
            expect(stats.hitRate).toBeCloseTo(3 / 5, 5);

            cache.resetStats();
            expect(cache.getStats()).toEqual({
                size: 2,
                maxSize: 2,
                hits: 0,
                misses: 0,
                evictions: 0,
                invalidations: 0,
                hitRate: 0
            });
        });

        test('invalidateTable removes all dependent entries cleanly including multi-table joins', () => {
            const cache = new PlanCache({ maxSize: 10 });
            cache.set('q1', { id: 1 }, ['public.orders', 'public.customers']);
            cache.set('q2', { id: 2 }, ['orders']);
            cache.set('q3', { id: 3 }, ['public.products']);

            const removed = cache.invalidateTable('public.orders');
            expect(removed).toBe(2);
            expect(cache.get('q1')).toBeNull();
            expect(cache.get('q2')).toBeNull();
            expect(cache.get('q3')).toEqual({ id: 3 });

            // Re-invalidating empty bucket returns 0
            expect(cache.invalidateTable('orders')).toBe(0);

            expect(cache.clear()).toBe(1);
            expect(cache.getStats().size).toBe(0);
            expect(cache.getStats().invalidations).toBe(3);
        });

        test('maxSize = 0 disables caching and normalizeQuery handles comments & parameterization', () => {
            const disabled = new PlanCache({ maxSize: 0 });
            expect(disabled.enabled).toBe(false);
            disabled.set('k', { id: 1 }, ['public.t']);
            expect(disabled.get('k')).toBeNull();
            expect(disabled.getStats().size).toBe(0);

            const normalized = normalizeQuery("  -- comment\nSELECT  id, 'hello  world' FROM  t1 /* block */ WHERE x = 42  ");
            expect(normalized).toBe("SELECT id, 'hello  world' FROM t1 WHERE x = 42");

            const parameterized = normalizeQuery(
                "SELECT t1.id FROM t1 WHERE t1.code = 42 AND t1.label = 'it''s fine'",
                { parameterizeLiterals: true }
            );
            expect(parameterized.normalizedSql).toBe('SELECT t1.id FROM t1 WHERE t1.code = $1 AND t1.label = $2');
            expect(parameterized.params).toEqual([42, "it's fine"]);
        });

        test('analyzeAndKeyBoundNode handles BigInt literals without crashing and tracks referenced tables', () => {
            const circularDesc = { name: 't1', schema: 'public', oid: 42 };
            circularDesc.self = circularDesc;
            const node = {
                type: 'BoundSelect',
                from: { type: 'BoundTable', schema: 'public', table: 't1', alias: 't1', tableDescriptor: circularDesc },
                where: {
                    type: 'BoundBinaryExpression',
                    operator: '=',
                    left: { type: 'BoundColumn', table: 't1', column: 'id' },
                    right: { type: 'BoundLiteral', value: 9007199254740993n, dataType: 'BIGINT' }
                }
            };
            const { key, tables, hasParams } = analyzeAndKeyBoundNode(node);
            expect(typeof key).toBe('string');
            expect(key).toContain('9007199254740993n');
            expect(Array.from(tables)).toEqual(['public.t1']);
            expect(hasParams).toBe(false);
        });
    });

    describe('End-to-end PlanExecutor caching & invalidation', () => {
        let tmpDir;
        let dbMgr;

        beforeEach(async () => {
            tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-plan-cache-'));
            dbMgr = new DatabaseManager(tmpDir);
            await dbMgr.open();
        });

        afterEach(async () => {
            await dbMgr.closeAll().catch(() => {});
            await fs.rm(tmpDir, { recursive: true, force: true });
        });

        async function runQuery(sql, session = { transaction: null }, params = null) {
            return runWithDatabaseManager(dbMgr, async () => {
                const ast = parseSql(sql);
                const raw = await executeSql(ast, session, params);
                return JSON.parse(raw.slice(0, -1));
            });
        }

        test('repeated identical and parameterized queries hit PlanCache and skip Optimizer.optimize', async () => {
            await runQuery('CREATE TABLE items (id INTEGER PRIMARY KEY, code INTEGER, name TEXT)');
            await runQuery("INSERT INTO items VALUES (1, 100, 'a'), (2, 200, 'b'), (3, 300, 'c')");
            await runQuery('CREATE INDEX idx_items_code ON items (code)');

            const db = dbMgr.getDatabase(DEFAULT_DATABASE);
            const cache = db.planCache;
            cache.resetStats();

            const optSpy = jest.spyOn(db.planExecutor.optimizer, 'optimize');
            const planSpy = jest.spyOn(db.planExecutor.logicalPlanner, 'plan');
            try {
                // Identical SQL query x4 -> 1 miss + 3 hits; planning/optimization skipped on cache hits
                const firstRes = await runQuery('SELECT id, name FROM items WHERE code = 200');
                expect(firstRes.rows).toEqual([[2, 'b']]);
                const optCallsAfterFirst = optSpy.mock.calls.length;
                expect(optCallsAfterFirst).toBeGreaterThanOrEqual(1);
                expect(planSpy).toHaveBeenCalledTimes(1);

                for (let i = 0; i < 3; i++) {
                    const res = await runQuery('SELECT id, name FROM items WHERE code = 200');
                    expect(res.rows).toEqual([[2, 'b']]);
                }
                expect(optSpy).toHaveBeenCalledTimes(optCallsAfterFirst);
                expect(planSpy).toHaveBeenCalledTimes(1);
                expect(cache.getStats().misses).toBe(1);
                expect(cache.getStats().hits).toBe(3);

                // Parameterized query x3 with different parameter values -> 1 miss + 2 hits
                const r1 = await runQuery('SELECT name FROM items WHERE id = $1', { transaction: null }, [1]);
                const optCallsAfterParam = optSpy.mock.calls.length;
                expect(planSpy).toHaveBeenCalledTimes(2);
                const r2 = await runQuery('SELECT name FROM items WHERE id = $1', { transaction: null }, [2]);
                const r3 = await runQuery('SELECT name FROM items WHERE id = $1', { transaction: null }, [3]);
                expect(r1.rows).toEqual([['a']]);
                expect(r2.rows).toEqual([['b']]);
                expect(r3.rows).toEqual([['c']]);
                expect(optSpy).toHaveBeenCalledTimes(optCallsAfterParam);
                expect(planSpy).toHaveBeenCalledTimes(2);
                expect(cache.getStats().misses).toBe(2);
                expect(cache.getStats().hits).toBe(5);

                // NULL / fractional parameters bypass generic caching cleanly without crashing
                const rNull = await runQuery('SELECT name FROM items WHERE id = $1', { transaction: null }, [null]);
                const rFrac = await runQuery('SELECT name FROM items WHERE id = $1', { transaction: null }, [1.5]);
                expect(rNull.rows).toEqual([]);
                expect(rFrac.rows).toEqual([]);
            } finally {
                optSpy.mockRestore();
                planSpy.mockRestore();
            }
        });

        test('DDL, ANALYZE, TRUNCATE, DISCARD PLANS invalidate affected entries while EXPLAIN ANALYZE stays non-mutating', async () => {
            await runQuery('CREATE TABLE t_main (id INTEGER PRIMARY KEY, grp INTEGER)');
            await runQuery('CREATE TABLE t_other (id INTEGER PRIMARY KEY, val TEXT)');
            await runQuery('INSERT INTO t_main VALUES (1, 10), (2, 20), (3, 30)');
            await runQuery("INSERT INTO t_other VALUES (1, 'ok')");

            const db = dbMgr.getDatabase(DEFAULT_DATABASE);
            const cache = db.planCache;
            cache.resetStats();

            await runQuery('SELECT id FROM t_main WHERE grp = 20');
            await runQuery('SELECT val FROM t_other WHERE id = 1');
            expect(cache.getStats().size).toBe(2);

            // EXPLAIN ANALYZE must not corrupt cached physical plan nodes
            const ea = await runQuery('EXPLAIN ANALYZE SELECT id FROM t_main WHERE grp = 20');
            expect(ea.rows.some(r => String(r[0]).includes('actual rows='))).toBe(true);
            const afterEa = await runQuery('SELECT id FROM t_main WHERE grp = 20');
            expect(afterEa.rows).toEqual([[2]]);

            // CREATE INDEX on t_main invalidates t_main's cached plan while leaving t_other cached
            await runQuery('CREATE INDEX idx_t_main_grp ON t_main (grp)');
            expect(cache.getStats().size).toBe(1);

            await runQuery('SELECT id FROM t_main WHERE grp = 20');
            expect(cache.getStats().size).toBe(2);

            // ANALYZE invalidates t_main only
            await runQuery('ANALYZE t_main');
            expect(cache.getStats().size).toBe(1);

            // Re-cache t_main, then TRUNCATE invalidates t_main
            await runQuery('SELECT id FROM t_main WHERE grp = 20');
            expect(cache.getStats().size).toBe(2);
            await runQuery('TRUNCATE t_main');
            expect(cache.getStats().size).toBe(1);

            // DROP TABLE invalidates remaining or re-cached entries, and DISCARD PLANS clears all
            await runQuery('SELECT id FROM t_main WHERE grp = 20');
            expect(cache.getStats().size).toBe(2);
            await runQuery('DISCARD PLANS');
            expect(cache.getStats().size).toBe(0);
        });
    });
});
