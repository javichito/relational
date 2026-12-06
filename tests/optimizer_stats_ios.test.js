import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { jest } from '@jest/globals';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import executeSql, { runWithDatabaseManager, shutdown } from '../execution-engine/index.js';
import parseSql from '../parser/index.js';
import { Catalog } from '../catalog/Catalog.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import { estimatePredicateSelectivity } from '../query-processor/optimizer/SelectivityEstimator.js';
import {
    estimateInputRows,
    estimateIndexScanCost
} from '../query-processor/optimizer/CostModel.js';
import {
    PhysicalIndexScan,
    PhysicalSeqScan
} from '../query-processor/physical-plan/index.js';
import { LogicalJoin } from '../query-processor/planner/LogicalPlan.js';
import {
    Decimal,
    DateValue,
    UuidValue,
    compareValues
} from '../execution-engine/ValueUtils.js';

describe('Issue #276: Optimizer Extensions, All-Column ANALYZE/MCVs, CostModel & Index-Only Scans', () => {
    let tmpDir;
    let dbMgr;

    beforeEach(async () => {
        tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-opt276-'));
        dbMgr = new DatabaseManager(tmpDir);
        await dbMgr.open();
    });

    afterEach(async () => {
        if (dbMgr) {
            await dbMgr.closeAll().catch(() => {});
            dbMgr = null;
        }
        if (tmpDir) {
            await fs.rm(tmpDir, { recursive: true, force: true });
            tmpDir = null;
        }
    });

    afterAll(async () => {
        await shutdown();
    });

    async function runQuery(sql, session = { transaction: null }, params = null) {
        return runWithDatabaseManager(dbMgr, async () => {
            const ast = parseSql(sql);
            const raw = await executeSql(ast, session, params);
            return JSON.parse(raw.slice(0, -1));
        });
    }

    test('MCV selectivity drives SeqScan for hot values and IndexScan for rare/NULL values, and survives persistence', async () => {
        await runQuery('CREATE TABLE skew_t (id INTEGER PRIMARY KEY, cat TEXT, payload TEXT)');
        await runQuery('CREATE INDEX idx_skew_cat ON skew_t (cat)');

        const values = [];
        let id = 1;
        for (let i = 0; i < 80; i++) {
            values.push(`(${id++}, 'hot', 'p_${i}')`);
        }
        for (let i = 0; i < 20; i++) {
            values.push(`(${id++}, 'rare_${i}', 'r_${i}')`);
        }
        for (let i = 0; i < 10; i++) {
            values.push(`(${id++}, NULL, 'n_${i}')`);
        }
        await runQuery(`INSERT INTO skew_t VALUES ${values.join(', ')}`);
        await runQuery('ANALYZE skew_t');

        const db = dbMgr.getDatabase(DEFAULT_DATABASE);
        const colStats = db.catalog.getColumnStats('public.skew_t');
        expect(colStats.has('id')).toBe(true);
        expect(colStats.has('cat')).toBe(true);
        expect(colStats.has('payload')).toBe(true);

        const catStats = colStats.get('cat');
        expect(catStats.nDistinct).toBe(21);
        expect(catStats.nullFrac).toBeCloseTo(10 / 110, 3);
        expect(catStats.mcvs.length).toBeGreaterThanOrEqual(1);
        expect(catStats.mcvs[0].value).toBe('hot');
        expect(catStats.mcvs[0].freq).toBeCloseTo(80 / 110, 4);

        const hotSel = estimatePredicateSelectivity({ column: 'cat', operator: 'EQ', value: 'hot', isParameter: false }, colStats);
        const rareSel = estimatePredicateSelectivity({ column: 'cat', operator: 'EQ', value: 'rare_5', isParameter: false }, colStats);
        const nullSel = estimatePredicateSelectivity({ column: 'cat', operator: 'IS_NULL', value: null, isParameter: false }, colStats);

        expect(hotSel).toBeCloseTo(80 / 110, 4);
        expect(rareSel).toBeCloseTo(1 / 110, 3);
        expect(nullSel).toBeCloseTo(10 / 110, 3);

        // Hot value (~73% of rows) chooses SeqScan; rare value (~0.9%) and IS NULL (~9%) choose IndexScan.
        const hotPlan = (await runQuery("EXPLAIN SELECT payload FROM skew_t WHERE cat = 'hot'")).rows.map(r => r[0]).join('\n');
        const rarePlan = (await runQuery("EXPLAIN SELECT payload FROM skew_t WHERE cat = 'rare_5'")).rows.map(r => r[0]).join('\n');
        const nullPlan = (await runQuery('EXPLAIN SELECT payload FROM skew_t WHERE cat IS NULL')).rows.map(r => r[0]).join('\n');

        expect(hotPlan).toContain('SeqScan [skew_t]');
        expect(rarePlan).toContain('IndexScan [skew_t USE INDEX idx_skew_cat (cat)]');
        expect(nullPlan).toContain('IndexScan [skew_t USE INDEX idx_skew_cat (cat)]');

        // Verify flushStats persists MCVs + histograms cleanly across catalog reopen
        await db.catalog.flushStats();
        const reloadedCatalog = new Catalog(db.dataDir);
        await reloadedCatalog.open();
        try {
            const reloadedCat = reloadedCatalog.getColumnStats('public.skew_t').get('cat');
            expect(reloadedCat.mcvs[0].value).toBe('hot');
            expect(reloadedCat.mcvs[0].freq).toBeCloseTo(80 / 110, 4);
        } finally {
            await reloadedCatalog.close();
        }
    });

    test('ANALYZE collects canonical stats on ALL columns including Decimal, temporal, UUID, and BigInt', async () => {
        await runQuery(`
            CREATE TABLE typed_t (
                id INTEGER PRIMARY KEY,
                amt NUMERIC(12, 2),
                d DATE,
                tm TIME,
                ts TIMESTAMP,
                tstz TIMESTAMPTZ,
                u UUID,
                big BIGINT
            )
        `);

        await runQuery(`
            INSERT INTO typed_t VALUES
                (1, 10.00, '2026-01-01', '08:00:00', '2026-01-01 08:00:00', '2026-01-01 08:00:00Z', '00000000-0000-0000-0000-000000000001', 1000000000001),
                (2, 10.0,  '2026-01-01', '08:00:00', '2026-01-01 08:00:00', '2026-01-01 08:00:00Z', '00000000-0000-0000-0000-000000000001', 1000000000001),
                (3, 5.50,  '2025-06-15', '12:30:00', '2025-06-15 12:30:00', '2025-06-15 12:30:00Z', '00000000-0000-0000-0000-000000000002', -5000000000000),
                (4, 250.75,'2027-12-31', '23:59:59', '2027-12-31 23:59:59', '2027-12-31 23:59:59Z', 'ffffffff-ffff-ffff-ffff-ffffffffffff', 9007199254740995)
        `);

        await runQuery('ANALYZE typed_t');

        const db = dbMgr.getDatabase(DEFAULT_DATABASE);
        const statsMap = db.catalog.getColumnStats('public.typed_t');
        for (const col of ['id', 'amt', 'd', 'tm', 'ts', 'tstz', 'u', 'big']) {
            expect(statsMap.has(col)).toBe(true);
        }

        // Canonical distinct counting deduplicates Decimal('10.00') and Decimal('10.0'), identical Dates/UUIDs/BigInts
        expect(statsMap.get('amt').nDistinct).toBe(3);
        expect(statsMap.get('d').nDistinct).toBe(3);
        expect(statsMap.get('tm').nDistinct).toBe(3);
        expect(statsMap.get('ts').nDistinct).toBe(3);
        expect(statsMap.get('tstz').nDistinct).toBe(3);
        expect(statsMap.get('u').nDistinct).toBe(3);
        expect(statsMap.get('big').nDistinct).toBe(3);

        // Histograms are sorted using canonical compareValues (not stringified objects)
        for (const col of ['amt', 'd', 'tm', 'ts', 'tstz', 'u', 'big']) {
            const hist = statsMap.get(col).histogram;
            expect(hist.length).toBe(3);
            for (let i = 0; i < hist.length - 1; i++) {
                expect(compareValues(hist[i], hist[i + 1])).toBeLessThan(0);
            }
        }

        // Verify range & equality selectivity on Decimal, DateValue, UUID, BigInt
        const decLt = estimatePredicateSelectivity({ column: 'amt', operator: 'LT', value: new Decimal('10'), isParameter: false }, statsMap);
        const decGt = estimatePredicateSelectivity({ column: 'amt', operator: 'GT', value: new Decimal('100'), isParameter: false }, statsMap);
        expect(decLt).toBeGreaterThan(0);
        expect(decLt).toBeLessThan(1);
        expect(decGt).toBeGreaterThan(0);
        expect(decGt).toBeLessThan(0.5);

        const dateBetween = estimatePredicateSelectivity({
            column: 'd',
            operator: 'BETWEEN',
            lowerValue: new DateValue('2025-06-15'),
            upperValue: new DateValue('2026-01-01'),
            isParameter: false
        }, statsMap);
        expect(dateBetween).toBeGreaterThan(0);
        expect(dateBetween).toBeLessThanOrEqual(1);

        const uuidEq = estimatePredicateSelectivity({
            column: 'u',
            operator: 'EQ',
            value: new UuidValue('00000000-0000-0000-0000-000000000001'),
            isParameter: false
        }, statsMap);
        expect(uuidEq).toBeCloseTo(0.5, 4);

        // SHOW COLUMN STATS formats BigInt / Decimal / temporal histograms cleanly without throwing
        const showStats = await runQuery('SHOW COLUMN STATS typed_t');
        expect(showStats.rows.length).toBe(8);

        // Persist and reload stats snapshot to confirm BigInt/Decimal/temporal JSON serialization
        await db.catalog.flushStats();
        const reloaded = new Catalog(db.dataDir);
        await reloaded.open();
        try {
            const reloadedAmt = reloaded.getColumnStats('public.typed_t').get('amt');
            expect(reloadedAmt.nDistinct).toBe(3);
            expect(reloadedAmt.mcvs[0].freq).toBeCloseTo(0.5, 4);
            const reloadedBig = reloaded.getColumnStats('public.typed_t').get('big');
            expect(reloadedBig.histogram[2]).toBe(9007199254740995n);
        } finally {
            await reloaded.close();
        }
    });

    test('CostModel.estimateInputRows applies estimatedSelectivity on PhysicalIndexScan and prices Index-Only cheaper', async () => {
        const mockCatalog = {
            getRowCount: () => 1000
        };
        const td = { schema: 'public', name: 't' };
        const idxDesc = { name: 'idx_v', columns: ['v'] };

        const idxScan = new PhysicalIndexScan('t', null, td, idxDesc, {});
        idxScan.estimatedSelectivity = 0.05;
        expect(estimateInputRows(idxScan, mockCatalog)).toBeCloseTo(50, 6);

        // Zero selectivity must not fall back to 0.1 via falsy ||
        const zeroScan = new PhysicalIndexScan('t', null, td, idxDesc, {});
        zeroScan.estimatedSelectivity = 0;
        expect(estimateInputRows(zeroScan, mockCatalog)).toBe(0);

        const regularCost = estimateIndexScanCost(1000, 0.1, false);
        const iosCost = estimateIndexScanCost(1000, 0.1, true);
        expect(iosCost).toBeLessThan(regularCost);
    });

    test('Index-Only Scan avoids primary LSM heap fetches (including INCLUDE columns, COUNT(*), and MVCC RYOW)', async () => {
        await runQuery('CREATE TABLE ios_orders (id INTEGER PRIMARY KEY, cust_id INTEGER, total INTEGER, notes TEXT)');
        await runQuery('CREATE INDEX idx_ios_cust ON ios_orders (cust_id) INCLUDE (total)');
        await runQuery(`
            INSERT INTO ios_orders VALUES
                (1, 10, 100, 'note_1'),
                (2, 10, 250, 'note_2'),
                (3, 20, 300, 'note_3'),
                (4, 30, 400, 'note_4')
        `);
        await runQuery('ANALYZE ios_orders');

        const db = dbMgr.getDatabase(DEFAULT_DATABASE);
        const heapSpy = jest.spyOn(db.lsm, 'getVersionedWithMeta');
        try {
            // 1. Covered query (PK + key + INCLUDE): Index Only Scan with 0 heap fetches
            const explainIos = (await runQuery('EXPLAIN SELECT id, cust_id, total FROM ios_orders WHERE cust_id = 10'))
                .rows.map(r => r[0]).join('\n');
            expect(explainIos).toContain('Index Only Scan using idx_ios_cust on ios_orders (cust_id)');

            heapSpy.mockClear();
            const resIos = await runQuery('SELECT id, cust_id, total FROM ios_orders WHERE cust_id = 10 ORDER BY id');
            expect(resIos.rows).toEqual([[1, 10, 100], [2, 10, 250]]);
            expect(heapSpy).toHaveBeenCalledTimes(0);

            // 2. COUNT(*) on indexed predicate: Index Only Scan with 0 heap fetches
            const explainCnt = (await runQuery('EXPLAIN SELECT COUNT(*) FROM ios_orders WHERE cust_id = 10'))
                .rows.map(r => r[0]).join('\n');
            expect(explainCnt).toContain('Index Only Scan using idx_ios_cust on ios_orders (cust_id)');

            heapSpy.mockClear();
            const resCnt = await runQuery('SELECT COUNT(*) FROM ios_orders WHERE cust_id = 10');
            expect(resCnt.rows).toEqual([[2]]);
            expect(heapSpy).toHaveBeenCalledTimes(0);

            // 3. Uncovered column (`notes`): regular IndexScan performs heap fetches
            const explainFull = (await runQuery('EXPLAIN SELECT id, notes FROM ios_orders WHERE cust_id = 10'))
                .rows.map(r => r[0]).join('\n');
            expect(explainFull).toContain('IndexScan [ios_orders USE INDEX idx_ios_cust (cust_id)]');
            expect(explainFull).not.toContain('Index Only Scan');

            heapSpy.mockClear();
            const resFull = await runQuery('SELECT id, notes FROM ios_orders WHERE cust_id = 10 ORDER BY id');
            expect(resFull.rows).toEqual([[1, 'note_1'], [2, 'note_2']]);
            expect(heapSpy.mock.calls.length).toBeGreaterThanOrEqual(2);

            // 4. Transactional RYOW visibility under Index-Only Scan without heap fetches for untouched committed rows
            const txSess = { transaction: null };
            await runQuery('BEGIN', txSess);
            await runQuery("INSERT INTO ios_orders VALUES (5, 10, 555, 'note_5')", txSess);
            await runQuery('UPDATE ios_orders SET total = 999 WHERE id = 2', txSess);
            await runQuery('DELETE FROM ios_orders WHERE id = 1', txSess);

            heapSpy.mockClear();
            const txRes = await runQuery('SELECT id, total FROM ios_orders WHERE cust_id = 10 ORDER BY id', txSess);
            expect(txRes.rows).toEqual([[2, 999], [5, 555]]);
            expect(heapSpy).toHaveBeenCalledTimes(0);

            await runQuery('ROLLBACK', txSess);

            // 5. UPDATE / DELETE never use Index-Only Scan
            const updExplain = (await runQuery('EXPLAIN UPDATE ios_orders SET total = 1 WHERE cust_id = 10'))
                .rows.map(r => r[0]).join('\n');
            expect(updExplain).not.toContain('Index Only Scan');
        } finally {
            heapSpy.mockRestore();
        }
    });

    test('Auto-ANALYZE triggers non-blocking stats refresh when mutations exceed max(50, 20% * rowCount)', async () => {
        await runQuery('CREATE TABLE auto_t (id INTEGER PRIMARY KEY, grp INTEGER, label TEXT)');
        const db = dbMgr.getDatabase(DEFAULT_DATABASE);

        // Below 50-mutation threshold: no auto-ANALYZE yet
        const smallBatch = [];
        for (let i = 1; i <= 20; i++) {
            smallBatch.push(`(${i}, ${i % 4}, 'lbl_${i}')`);
        }
        await runQuery(`INSERT INTO auto_t VALUES ${smallBatch.join(', ')}`);
        await db.waitForAutoAnalyze();
        expect(db.catalog.getColumnStats('public.auto_t').size).toBe(0);
        expect(db.catalog.stats.getMutationCount('public.auto_t')).toBe(20);

        // Cross 50-mutation threshold (total 60): deferred auto-ANALYZE populates all columns and resets counter
        const secondBatch = [];
        for (let i = 21; i <= 60; i++) {
            secondBatch.push(`(${i}, ${i % 4}, 'lbl_${i}')`);
        }
        await runQuery(`INSERT INTO auto_t VALUES ${secondBatch.join(', ')}`);
        await db.waitForAutoAnalyze();

        const stats = db.catalog.getColumnStats('public.auto_t');
        expect(stats.size).toBe(3);
        expect(stats.get('id').nDistinct).toBe(60);
        expect(stats.get('grp').nDistinct).toBe(4);
        expect(stats.get('label').nDistinct).toBe(60);
        expect(db.catalog.stats.getMutationCount('public.auto_t')).toBe(0);

        // Verify scale-factor threshold: with 500 analyzed rows, 20% = 100 mutations required
        db.catalog.stats.resetMutationCount('public.auto_t', 500);
        db.catalog.stats.recordMutation('public.auto_t', 99);
        expect(db.catalog.stats.needsAutoAnalyze('public.auto_t')).toBe(false);
        db.catalog.stats.recordMutation('public.auto_t', 1);
        expect(db.catalog.stats.needsAutoAnalyze('public.auto_t')).toBe(true);
    });

    test('Optimizer considers Sort + MergeJoin when cheaper than HashJoin on a large pre-ordered input', () => {
        const bigDesc = {
            name: 'big_ordered',
            schema: 'public',
            primaryKey: 'id',
            columns: [{ name: 'id', dataType: 'INTEGER' }, { name: 'v', dataType: 'INTEGER' }],
            getPrimaryKeyColumns: () => ['id']
        };
        const smallDesc = {
            name: 'small_unsorted',
            schema: 'public',
            primaryKey: 'pk',
            columns: [{ name: 'pk', dataType: 'INTEGER' }, { name: 'big_id', dataType: 'INTEGER' }],
            getPrimaryKeyColumns: () => ['pk']
        };
        const counts = new Map([
            ['public.big_ordered', 3000],
            ['public.small_unsorted', 80]
        ]);
        const mockCatalog = {
            getRowCount: (k) => counts.get(k) ?? 0,
            getColumnStats: () => new Map(),
            getIndexesForTable: () => []
        };
        const optimizer = new Optimizer(mockCatalog);

        const leftScan = new PhysicalSeqScan('big_ordered', 'big_ordered', bigDesc);
        const rightScan = new PhysicalSeqScan('small_unsorted', 'small_unsorted', smallDesc);
        const joinCond = {
            type: 'BoundBinaryExpression',
            operator: '=',
            left: { type: 'BoundColumn', table: 'big_ordered', column: 'id', dataType: 'INTEGER' },
            right: { type: 'BoundColumn', table: 'small_unsorted', column: 'big_id', dataType: 'INTEGER' },
            dataType: 'BOOLEAN'
        };
        const logicalJoin = new LogicalJoin(null, null, 'INNER', joinCond);

        const physJoin = optimizer.optimizeJoin(logicalJoin, [leftScan, rightScan]);
        expect(physJoin.type).toBe('PhysicalMergeJoin');
        expect(physJoin.children[0]).toBe(leftScan);
        expect(physJoin.children[1].type).toBe('PhysicalSort');
        expect(physJoin.children[1].children[0]).toBe(rightScan);
    });
});
