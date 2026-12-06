import fs from 'node:fs/promises';
import fsSync from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { LSMOptions } from '../storage/lsm/LSMOptions.js';
import { FdCache } from '../storage/lsm/FdCache.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { PhysicalAggregate } from '../query-processor/physical-plan/PhysicalAggregate.js';
import { PhysicalHashJoin } from '../query-processor/physical-plan/PhysicalHashJoin.js';
import { PhysicalSetOperation } from '../query-processor/physical-plan/PhysicalSetOperation.js';
import { PhysicalSort } from '../query-processor/physical-plan/PhysicalSort.js';
import { PhysicalFilter } from '../query-processor/physical-plan/PhysicalFilter.js';
import { PhysicalProject } from '../query-processor/physical-plan/PhysicalProject.js';
import { hashPartitionIndex, SPILL_DIR_PREFIXES } from '../query-processor/physical-plan/SpillUtils.js';
import {
    checkCancellationAndYield,
    createUserCancelError,
    EVENT_LOOP_YIELD_INTERVAL
} from '../execution-engine/QueryCancellation.js';
import { getCachedTransactionalCatalogView } from '../execution-engine/TransactionCatalogOverlay.js';

describe('Engine Perf & Bounds: FdCache, Spill Coverage, Cancellation, and commitMutex (#277)', () => {
    let tempDir;
    let executeSql;
    let getDatabaseManager;
    let shutdown;

    const runSql = async (sql, session) => {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session);
        if (typeof raw === 'string' && raw.endsWith('\0')) {
            return JSON.parse(raw.slice(0, -1));
        }
        return raw;
    };

    const newSession = () => ({
        transaction: null,
        searchPath: ['public'],
        currentDatabase: 'relational'
    });

    const listSpillDirsInTmp = async () => {
        const entries = await fs.readdir(os.tmpdir());
        return entries.filter(name => SPILL_DIR_PREFIXES.some(prefix => name.startsWith(prefix)));
    };

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-277-perf-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        executeSql = engineMod.default;
        getDatabaseManager = engineMod.getDatabaseManager;
        shutdown = engineMod.shutdown;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    // -------------------------------------------------------------------------
    // 1. Bounded LRU FD Cache + Shared RateLimiter
    // -------------------------------------------------------------------------
    test('FdCache evicts idle handles under maxOpenFiles=4 and transparently reopens >12 SSTables and BlobFiles without EBADF/EMFILE', async () => {
        const lsmDir = path.join(tempDir, 'lsm-fd-cache-test');
        const fdCache = new FdCache(4);
        const options = new LSMOptions({
            maxOpenFiles: 4,
            enableValueSeparation: true,
            minBlobSize: 32,
            enableBlobCompression: false,
            memtableSize: 64 * 1024,
            l0FileLimit: 1000,
            l0SlowdownTrigger: 1000,
            l0StopTrigger: 1000
        });
        const tree = new LSMTree(lsmDir, { ...options.toJSON(), fdCache });
        await tree.open();

        try {
            const expected = new Map();
            // Create 14 distinct SSTables and >= 14 distinct BlobFiles
            for (let batch = 0; batch < 14; batch++) {
                const smallKey = `small:${String(batch).padStart(3, '0')}`;
                const smallVal = `sv-${batch}`;
                const bigKey = `blob:${String(batch).padStart(3, '0')}`;
                const bigVal = `blob-payload-${batch}-${'X'.repeat(300)}`;
                await tree.put(smallKey, smallVal);
                await tree.put(bigKey, bigVal);
                expected.set(smallKey, smallVal);
                expected.set(bigKey, bigVal);
                // Force flush so each batch creates its own live SSTable (and BlobFile rotation)
                await tree.flush();
            }

            expect(tree.levels[0].length).toBeGreaterThanOrEqual(14);
            expect(tree.blobStore._blobs.size).toBeGreaterThanOrEqual(12);

            // Sequential reads across all keys (forces eviction + transparent re-open)
            for (const [k, v] of expected.entries()) {
                const got = await tree.get(k);
                expect(got).toBe(v);
                expect(fdCache.getStats().openCount).toBeLessThanOrEqual(4);
            }

            // Concurrent reads across all keys to exercise pin/unpin ref-counting under eviction pressure
            const concurrentEntries = [...expected.entries()];
            const concurrentResults = await Promise.all(
                concurrentEntries.map(([k]) => tree.get(k))
            );
            for (let i = 0; i < concurrentEntries.length; i++) {
                expect(concurrentResults[i]).toBe(concurrentEntries[i][1]);
            }

            const stats = tree.getFdCacheStats();
            expect(stats.maxOpenFiles).toBe(4);
            expect(stats.openCount).toBeLessThanOrEqual(4);
            expect(stats.pinnedCount).toBe(0);
            expect(stats.evictions).toBeGreaterThan(0);
            expect(stats.opens).toBeGreaterThan(stats.maxOpenFiles);
        } finally {
            await tree.close();
            await fdCache.closeAll();
        }
    });

    test('DatabaseManager shares one cluster-wide FdCache and one cluster-wide RateLimiter across primary and index LSMs', async () => {
        const dbMgrDir = path.join(tempDir, 'dbmgr-shared-resources');
        const dbMgr = new DatabaseManager(dbMgrDir, {
            maxOpenFiles: 8,
            rateLimiter: {
                bytesPerSecond: 10 * 1024 * 1024
            }
        });
        await dbMgr.open();
        try {
            const db = dbMgr.getDatabase('relational');
            expect(dbMgr.fdCache).toBeInstanceOf(FdCache);
            expect(dbMgr.fdCache.maxOpenFiles).toBe(8);
            expect(db.lsm.fdCache).toBe(dbMgr.fdCache);
            expect(dbMgr.rateLimiter).not.toBeNull();
            expect(db.lsm.rateLimiter).toBe(dbMgr.rateLimiter);

            const table = await db.catalog.createTable('public', 'shared_tbl', [
                { name: 'id', dataType: 'INT', primaryKey: true, notNull: true },
                { name: 'val', dataType: 'VARCHAR' }
            ]);
            const idxDef = {
                name: 'idx_shared_val',
                tableName: 'shared_tbl',
                schema: 'public',
                columns: ['val'],
                includeColumns: [],
                unique: false
            };
            const secIdx = await db.indexManager.createIndex(idxDef, table, db.lsm, { readTs: 0, commitTs: 1 });
            expect(secIdx.lsm.fdCache).toBe(dbMgr.fdCache);
            expect(secIdx.lsm.rateLimiter).toBe(dbMgr.rateLimiter);
        } finally {
            await dbMgr.closeAll();
        }
    });

    // -------------------------------------------------------------------------
    // 2. Spill Coverage & temp_file_limit (53400)
    // -------------------------------------------------------------------------
    test('Ungrouped COUNT/SUM/AVG(DISTINCT) spills under tight work_mem and matches in-memory results', async () => {
        const inputRows = [];
        for (let i = 0; i < 300; i++) {
            const grpVal = i % 10 === 0 ? null : `tag_${String(i % 75).padStart(3, '0')}`;
            const numVal = i % 15 === 0 ? null : (i % 60) + 1;
            inputRows.push([grpVal, numVal]);
        }

        const makeChild = () => ({
            async *execute() {
                for (const r of inputRows) {
                    yield r;
                }
            }
        });

        const baseCtx = {
            tables: new Map([['t', { columns: [{ name: 'tag' }, { name: 'num' }] }]]),
            columns: [
                { name: 'tag', tableName: 't' },
                { name: 'num', tableName: 't' }
            ],
            selectExpressions: [
                {
                    boundExpression: {
                        type: 'BoundFunction',
                        name: 'COUNT',
                        distinct: true,
                        args: [{ type: 'BoundColumn', column: 'tag', table: 't' }]
                    }
                },
                {
                    boundExpression: {
                        type: 'BoundFunction',
                        name: 'SUM',
                        distinct: true,
                        args: [{ type: 'BoundColumn', column: 'num', table: 't' }]
                    }
                },
                {
                    boundExpression: {
                        type: 'BoundFunction',
                        name: 'AVG',
                        distinct: true,
                        args: [{ type: 'BoundColumn', column: 'num', table: 't' }]
                    }
                }
            ],
            fromClause: null
        };

        const memAgg = new PhysicalAggregate(makeChild(), [], null, true);
        const memOut = [];
        for await (const g of memAgg.execute({ ...baseCtx, workMem: 16 * 1024 * 1024 })) {
            memOut.push(g._aggResults);
        }
        expect(memAgg.lastExecutionStats.spilled).toBe(false);

        const spillAgg = new PhysicalAggregate(makeChild(), [], null, true);
        const spillOut = [];
        for await (const g of spillAgg.execute({ ...baseCtx, workMem: 512 })) {
            spillOut.push(g._aggResults);
        }
        expect(spillAgg.lastExecutionStats.spilled).toBe(true);
        expect(spillAgg.lastExecutionStats.distinctSpilled).toBe(true);
        expect(fsSync.existsSync(spillAgg.lastExecutionStats.spillDir)).toBe(false);
        expect(spillOut).toEqual(memOut);

        // End-to-end SQL check with SET work_mem = '64kB'
        const sess = newSession();
        await runSql('CREATE TABLE dist_agg_t (id INT PRIMARY KEY, tag VARCHAR, num INT)', sess);
        const vals = [];
        for (let i = 1; i <= 400; i++) {
            const tag = `'v_${String(i % 120).padStart(3, '0')}_${'z'.repeat(24)}'`;
            const num = (i % 80) + 1;
            vals.push(`(${i}, ${tag}, ${num})`);
        }
        await runSql(`INSERT INTO dist_agg_t VALUES ${vals.join(', ')}`, sess);

        await runSql(`SET work_mem = '16MB'`, sess);
        const memSql = await runSql(
            'SELECT COUNT(DISTINCT tag) AS c, SUM(DISTINCT num) AS s, AVG(DISTINCT num) AS a FROM dist_agg_t',
            sess
        );
        await runSql(`SET work_mem = '64kB'`, sess);
        const spillSql = await runSql(
            'SELECT COUNT(DISTINCT tag) AS c, SUM(DISTINCT num) AS s, AVG(DISTINCT num) AS a FROM dist_agg_t',
            sess
        );
        await runSql(`SET work_mem = '4MB'`, sess);
        expect(spillSql.rows).toEqual(memSql.rows);
        expect(Number(spillSql.rows[0][0])).toBe(120);
        expect(Number(spillSql.rows[0][1])).toBe((80 * 81) / 2);
    });

    test('PhysicalHashJoin recursively re-partitions skewed partitions and cleanly falls back on pure identical-key skew', async () => {
        // Case A: Skewed partition with many distinct keys that all hash to partition 0 at depth 0
        const skewedKeys = [];
        for (let candidate = 0; skewedKeys.length < 48 && candidate < 10000; candidate++) {
            const k = `key_${candidate}`;
            if (hashPartitionIndex(`str:${k}`, 16, 0) === 0) {
                skewedKeys.push(k);
            }
        }
        expect(skewedKeys.length).toBe(48);

        const leftRowsA = skewedKeys.map((k, idx) => [idx, k, `L_${'a'.repeat(40)}_${idx}`]);
        const rightRowsA = skewedKeys.map((k, idx) => [idx, k, `R_${'b'.repeat(40)}_${idx}`]);
        // Add a few rows in other partitions too
        for (let i = 0; i < 20; i++) {
            leftRowsA.push([1000 + i, `other_${i}`, `L_${i}`]);
            rightRowsA.push([1000 + i, `other_${i}`, `R_${i}`]);
        }

        const makeStream = (rows, tblName) => ({
            tableName: tblName,
            alias: null,
            tableDescriptor: { columns: [{ name: 'id' }, { name: 'k' }, { name: 'pad' }] },
            async *execute() {
                for (const r of rows) {
                    yield r;
                }
            }
        });

        const leftCols = [
            { name: 'id', tableName: 'l' },
            { name: 'k', tableName: 'l' },
            { name: 'pad', tableName: 'l' }
        ];
        const rightCols = [
            { name: 'id', tableName: 'r' },
            { name: 'k', tableName: 'r' },
            { name: 'pad', tableName: 'r' }
        ];
        const leftKeyExpr = { type: 'BoundColumn', column: 'k', table: 'l' };
        const rightKeyExpr = { type: 'BoundColumn', column: 'k', table: 'r' };
        const ctx = {
            tables: new Map([
                ['l', { columns: leftCols }],
                ['r', { columns: rightCols }]
            ]),
            leftColumns: leftCols,
            rightColumns: rightCols,
            columns: [...leftCols, ...rightCols],
            leftTableKey: 'l',
            rightTableKey: 'r',
            workMem: 2048
        };

        const memJoin = new PhysicalHashJoin(
            makeStream(leftRowsA, 'l'), makeStream(rightRowsA, 'r'),
            [leftKeyExpr], [rightKeyExpr], 'INNER', null
        );
        const memResA = [];
        for await (const row of memJoin.execute({ ...ctx, workMem: 16 * 1024 * 1024 })) {
            memResA.push(`${row.l[1]}:${row.l[0]}=${row.r[0]}`);
        }
        memResA.sort();

        const spillJoin = new PhysicalHashJoin(
            makeStream(leftRowsA, 'l'), makeStream(rightRowsA, 'r'),
            [leftKeyExpr], [rightKeyExpr], 'INNER', null
        );
        const spillResA = [];
        for await (const row of spillJoin.execute(ctx)) {
            spillResA.push(`${row.l[1]}:${row.l[0]}=${row.r[0]}`);
        }
        spillResA.sort();

        expect(spillJoin.lastExecutionStats.spilled).toBe(true);
        expect(spillJoin.lastExecutionStats.repartitions).toBeGreaterThan(0);
        expect(fsSync.existsSync(spillJoin.lastExecutionStats.spillDir)).toBe(false);
        expect(spillResA).toEqual(memResA);

        // Case B: Pure identical-key skew (all rows have the exact same join key 'hot_key')
        const hotLeft = Array.from({ length: 12 }, (_, i) => [i, 'hot_key', 'X'.repeat(120)]);
        const hotRight = Array.from({ length: 5 }, (_, i) => [i, 'hot_key', 'Y'.repeat(120)]);
        const hotJoin = new PhysicalHashJoin(
            makeStream(hotLeft, 'l'), makeStream(hotRight, 'r'),
            [leftKeyExpr], [rightKeyExpr], 'INNER', null
        );
        const hotRes = [];
        for await (const row of hotJoin.execute({ ...ctx, workMem: 512 })) {
            hotRes.push([row.l[0], row.r[0]]);
        }
        expect(hotJoin.lastExecutionStats.spilled).toBe(true);
        expect(hotRes).toHaveLength(12 * 5);
        expect(fsSync.existsSync(hotJoin.lastExecutionStats.spillDir)).toBe(false);
    });

    test('PhysicalSetOperation and SQL UNION / INTERSECT / EXCEPT spill cleanly under small work_mem', async () => {
        const leftData = [];
        const rightData = [];
        for (let i = 0; i < 120; i++) {
            const payload = `row_${String(i).padStart(3, '0')}_${'p'.repeat(40)}`;
            leftData.push([i, payload]);
            if (i % 3 === 0) {
                // Duplicates on left for ALL vs DISTINCT verification
                leftData.push([i, payload]);
            }
        }
        for (let i = 60; i < 180; i++) {
            const payload = `row_${String(i).padStart(3, '0')}_${'p'.repeat(40)}`;
            rightData.push([i, payload]);
            if (i % 6 === 0) {
                rightData.push([i, payload]);
            }
        }

        const makeStream = (rows) => ({
            async *execute() {
                for (const r of rows) {
                    yield r;
                }
            }
        });

        for (const [op, all] of [
            ['UNION', false],
            ['INTERSECT', false],
            ['INTERSECT', true],
            ['EXCEPT', false],
            ['EXCEPT', true]
        ]) {
            const memNode = new PhysicalSetOperation(makeStream(leftData), makeStream(rightData), op, all);
            const memRows = [];
            for await (const r of memNode.execute({ workMem: 16 * 1024 * 1024 })) {
                memRows.push(JSON.stringify(r));
            }
            memRows.sort();

            const spillNode = new PhysicalSetOperation(makeStream(leftData), makeStream(rightData), op, all);
            const spillRows = [];
            for await (const r of spillNode.execute({ workMem: 1024 })) {
                spillRows.push(JSON.stringify(r));
            }
            spillRows.sort();

            expect(spillNode.lastExecutionStats.spilled).toBe(true);
            expect(fsSync.existsSync(spillNode.lastExecutionStats.spillDir)).toBe(false);
            expect(spillRows).toEqual(memRows);
        }

        // End-to-end SQL verification via PlanExecutor
        const sess = newSession();
        await runSql('CREATE TABLE set_a (id INT PRIMARY KEY, body VARCHAR)', sess);
        await runSql('CREATE TABLE set_b (id INT PRIMARY KEY, body VARCHAR)', sess);
        const valsA = [];
        const valsB = [];
        for (let i = 1; i <= 250; i++) {
            valsA.push(`(${i}, 'body_${String(i % 150).padStart(3, '0')}_${'a'.repeat(120)}')`);
        }
        for (let i = 1; i <= 250; i++) {
            valsB.push(`(${i}, 'body_${String((i + 75) % 150).padStart(3, '0')}_${'a'.repeat(120)}')`);
        }
        await runSql(`INSERT INTO set_a VALUES ${valsA.join(', ')}`, sess);
        await runSql(`INSERT INTO set_b VALUES ${valsB.join(', ')}`, sess);

        const queries = [
            'SELECT body FROM set_a UNION SELECT body FROM set_b ORDER BY body',
            'SELECT body FROM set_a INTERSECT SELECT body FROM set_b ORDER BY body',
            'SELECT body FROM set_a INTERSECT ALL SELECT body FROM set_b ORDER BY body',
            'SELECT body FROM set_a EXCEPT SELECT body FROM set_b ORDER BY body',
            'SELECT body FROM set_a EXCEPT ALL SELECT body FROM set_b ORDER BY body'
        ];
        for (const q of queries) {
            await runSql(`SET work_mem = '16MB'`, sess);
            const memRes = await runSql(q, sess);
            await runSql(`SET work_mem = '64kB'`, sess);
            const spillRes = await runSql(q, sess);
            expect(spillRes.rows).toEqual(memRes.rows);
        }
        await runSql(`SET work_mem = '4MB'`, sess);
    });

    test('temp_file_limit GUC enforces SQLSTATE 53400 on spilled operators and cleans up spill directories in finally', async () => {
        const sess = newSession();
        const defRes = await runSql('SHOW temp_file_limit', sess);
        expect(defRes.rows[0][0]).toBe('-1');

        await runSql('CREATE TABLE tfl_data (id INT PRIMARY KEY, grp VARCHAR, payload VARCHAR)', sess);
        const vals = [];
        for (let i = 1; i <= 350; i++) {
            vals.push(`(${i}, 'g_${String(i).padStart(3, '0')}', '${'P'.repeat(240)}_${i}')`);
        }
        await runSql(`INSERT INTO tfl_data VALUES ${vals.join(', ')}`, sess);

        const beforeDirs = new Set(await listSpillDirsInTmp());

        await runSql(`SET work_mem = '64kB'`, sess);
        await runSql(`SET temp_file_limit = '1kB'`, sess);

        const expectTempFileLimitError = async (sql) => {
            let caught = null;
            try {
                await runSql(sql, sess);
            } catch (err) {
                caught = err;
            }
            expect(caught).not.toBeNull();
            expect(caught.sqlState).toBe('53400');
            expect(caught.message).toMatch(/temporary file size exceeds temp_file_limit/i);
        };

        // 1. Spilled ORDER BY (PhysicalSort)
        await expectTempFileLimitError('SELECT id, payload FROM tfl_data ORDER BY payload DESC');
        // 2. Spilled GROUP BY (PhysicalAggregate)
        await expectTempFileLimitError('SELECT payload, COUNT(*) FROM tfl_data GROUP BY payload');
        // 3. Spilled UNION (PhysicalSetOperation)
        await expectTempFileLimitError('SELECT payload FROM tfl_data UNION SELECT payload FROM tfl_data');

        // Also verify direct PhysicalSort with tempFileLimit = 0 rejects any spill and cleans up
        const sortNode = new PhysicalSort(
            {
                async *execute() {
                    for (let i = 0; i < 60; i++) {
                        yield [i, 'Q'.repeat(120)];
                    }
                }
            },
            [{ expression: { type: 'BoundColumn', column: 'v', table: 't' }, order: 'ASC' }]
        );
        await expect(async () => {
            for await (const row of sortNode.execute({
                tables: new Map([['t', { columns: [{ name: 'id' }, { name: 'v' }] }]]),
                columns: [{ name: 'id', tableName: 't' }, { name: 'v', tableName: 't' }],
                workMem: 512,
                tempFileLimit: 0
            })) {
                void row;
            }
        }).rejects.toMatchObject({ sqlState: '53400' });

        await runSql(`SET temp_file_limit = '-1'`, sess);
        await runSql(`SET work_mem = '4MB'`, sess);

        const afterDirs = await listSpillDirsInTmp();
        const leaked = afterDirs.filter(d => !beforeDirs.has(d));
        expect(leaked).toEqual([]);
    });

    // -------------------------------------------------------------------------
    // 3. Complete Cooperative Cancellation & Periodic Event-Loop Yield
    // -------------------------------------------------------------------------
    test('checkCancellationAndYield yields to event loop periodically and throws 57014 when aborted', async () => {
        const sess = newSession();
        let timerFired = false;
        setImmediate(() => {
            timerFired = true;
        });

        for (let i = 1; i <= EVENT_LOOP_YIELD_INTERVAL + 10; i++) {
            await checkCancellationAndYield(sess, i);
        }
        expect(timerFired).toBe(true);

        const ctrl = new AbortController();
        ctrl.abort(createUserCancelError());
        sess.activeQueryController = ctrl;
        await expect(checkCancellationAndYield(sess, 1)).rejects.toMatchObject({ sqlState: '57014' });
    });

    test('Cooperative cancellation aborts PhysicalIndexScan, PhysicalPkScan, PhysicalFilter, PhysicalProject, PhysicalUpdate, PhysicalDelete, and CREATE INDEX backfill', async () => {
        const sess = newSession();
        await runSql('CREATE TABLE cancel_tbl (id INT PRIMARY KEY, k INT, payload VARCHAR)', sess);
        await runSql('CREATE INDEX idx_cancel_k ON cancel_tbl (k)', sess);

        const rows = [];
        for (let i = 1; i <= 600; i++) {
            rows.push(`(${i}, ${i}, 'val_${i}')`);
        }
        await runSql(`INSERT INTO cancel_tbl VALUES ${rows.join(', ')}`, sess);

        const db = getDatabaseManager().getDatabase('relational');

        // Helper: run a query and abort session.activeQueryController mid-scan
        const runCancelled = async (sql, abortAfterYields = 5) => {
            const s = newSession();
            const origScan = db.lsm.scanVersioned.bind(db.lsm);
            let reads = 0;
            db.lsm.scanVersioned = async function* wrappedScan(...args) {
                for await (const entry of origScan(...args)) {
                    reads += 1;
                    if (reads >= abortAfterYields && s.activeQueryController && !s.activeQueryController.signal.aborted) {
                        s.activeQueryController.abort(createUserCancelError());
                    }
                    yield entry;
                }
            };
            try {
                let caught = null;
                try {
                    await runSql(sql, s);
                } catch (err) {
                    caught = err;
                }
                return caught;
            } finally {
                db.lsm.scanVersioned = origScan;
            }
        };

        // 1. PhysicalPkScan (PK range scan)
        const pkErr = await runCancelled('SELECT id, payload FROM cancel_tbl WHERE id >= 1 AND id <= 600', 10);
        expect(pkErr).not.toBeNull();
        expect(pkErr.sqlState).toBe('57014');

        // 2. PhysicalIndexScan (secondary index scan)
        const secIdx = db.indexManager.getIndex('idx_cancel_k', 'public');
        const origIdxScan = secIdx.lsm.scanVersioned.bind(secIdx.lsm);
        {
            const s = newSession();
            let idxReads = 0;
            secIdx.lsm.scanVersioned = async function* wrappedIdxScan(...args) {
                for await (const entry of origIdxScan(...args)) {
                    idxReads += 1;
                    if (idxReads >= 10 && s.activeQueryController && !s.activeQueryController.signal.aborted) {
                        s.activeQueryController.abort(createUserCancelError());
                    }
                    yield entry;
                }
            };
            try {
                let idxErr = null;
                try {
                    await runSql('SELECT id, k FROM cancel_tbl WHERE k >= 1 AND k <= 600', s);
                } catch (err) {
                    idxErr = err;
                }
                expect(idxErr).not.toBeNull();
                expect(idxErr.sqlState).toBe('57014');
            } finally {
                secIdx.lsm.scanVersioned = origIdxScan;
            }
        }

        // 3. Direct PhysicalFilter & PhysicalProject cancellation
        {
            const s = newSession();
            const ctrl = new AbortController();
            s.activeQueryController = ctrl;
            const stream = {
                async *execute() {
                    for (let i = 1; i <= 600; i++) {
                        if (i === 200) ctrl.abort(createUserCancelError());
                        yield [i];
                    }
                }
            };
            const filterNode = new PhysicalFilter(stream, { type: 'LITERAL', value: true });
            await expect(async () => {
                for await (const row of filterNode.execute({
                    session: s,
                    tables: new Map(),
                    columns: [{ name: 'id', tableName: 't' }],
                    selectExpressions: []
                })) {
                    void row;
                }
            }).rejects.toMatchObject({ sqlState: '57014' });

            const ctrl2 = new AbortController();
            s.activeQueryController = ctrl2;
            const stream2 = {
                async *execute() {
                    for (let i = 1; i <= 600; i++) {
                        if (i === 200) ctrl2.abort(createUserCancelError());
                        yield [i];
                    }
                }
            };
            const projNode = new PhysicalProject(
                stream2,
                [{ type: 'SELECT_EXPRESSION', expression: { type: 'BoundColumn', column: 'id', table: 't' } }]
            );
            await expect(async () => {
                for await (const row of projNode.execute({
                    session: s,
                    tables: new Map([['t', { columns: [{ name: 'id' }] }]]),
                    columns: [{ name: 'id', tableName: 't' }],
                    selectExpressions: [],
                    fromClause: null
                })) {
                    void row;
                }
            }).rejects.toMatchObject({ sqlState: '57014' });
        }

        // 4. PhysicalUpdate cancellation (must leave rows unchanged)
        const updErr = await runCancelled(`UPDATE cancel_tbl SET payload = 'mutated'`, 10);
        expect(updErr).not.toBeNull();
        expect(updErr.sqlState).toBe('57014');
        const afterUpd = await runSql(`SELECT COUNT(*) FROM cancel_tbl WHERE payload = 'mutated'`, sess);
        expect(Number(afterUpd.rows[0][0])).toBe(0);

        // 5. PhysicalDelete cancellation (must leave all 600 rows intact)
        const delErr = await runCancelled('DELETE FROM cancel_tbl WHERE id > 0', 10);
        expect(delErr).not.toBeNull();
        expect(delErr.sqlState).toBe('57014');
        const afterDel = await runSql('SELECT COUNT(*) FROM cancel_tbl', sess);
        expect(Number(afterDel.rows[0][0])).toBe(600);

        // 6. CREATE INDEX backfill cancellation (must abort with 57014 and clean up index artifacts)
        const idxBackfillErr = await runCancelled('CREATE INDEX idx_cancel_payload ON cancel_tbl (payload)', 10);
        expect(idxBackfillErr).not.toBeNull();
        expect(idxBackfillErr.sqlState).toBe('57014');
        expect(db.catalog.hasIndex('idx_cancel_payload', 'public')).toBe(false);
        expect(db.indexManager.getIndex('idx_cancel_payload', 'public')).toBeUndefined();
    });

    // -------------------------------------------------------------------------
    // 4. Reduce commitMutex Contention, Autocommit FK Cascades & Catalog Caching
    // -------------------------------------------------------------------------
    test('UnifiedWal.waitForWriteCapacity runs outside commitMutex so LSM stalls do not freeze unrelated commits', async () => {
        const sess = newSession();
        await runSql('CREATE TABLE stall_tbl (id INT PRIMARY KEY, v VARCHAR)', sess);
        const db = getDatabaseManager().getDatabase('relational');

        let releaseCapacity;
        let capacityWaitEntered = false;
        const capacityGate = new Promise((resolve) => {
            releaseCapacity = resolve;
        });

        const origWait = db.lsm.waitForWriteCapacity.bind(db.lsm);
        db.lsm.waitForWriteCapacity = async () => {
            capacityWaitEntered = true;
            await capacityGate;
        };

        try {
            const insertPromise = runSql(`INSERT INTO stall_tbl VALUES (1, 'stalled')`, newSession());

            // Wait until the INSERT hits waitForWriteCapacity
            for (let i = 0; i < 50 && !capacityWaitEntered; i++) {
                await new Promise(r => setTimeout(r, 5));
            }
            expect(capacityWaitEntered).toBe(true);

            // While INSERT is stalled in waitForWriteCapacity, commitMutex MUST be free!
            let unrelatedAcquired = false;
            await db.commitMutex.runExclusive(async () => {
                unrelatedAcquired = true;
            });
            expect(unrelatedAcquired).toBe(true);

            releaseCapacity();
            await insertPromise;

            const check = await runSql('SELECT v FROM stall_tbl WHERE id = 1', sess);
            expect(check.rows).toEqual([['stalled']]);
        } finally {
            db.lsm.waitForWriteCapacity = origWait;
            if (releaseCapacity) releaseCapacity();
        }
    });

    test('Autocommit FK cascades acquire child row locks without ABBA deadlock and stage via group commit outside commitMutex', async () => {
        const sess = newSession();
        await runSql('CREATE TABLE fk277_parent (id INT PRIMARY KEY, name VARCHAR)', sess);
        await runSql(
            'CREATE TABLE fk277_child (id INT PRIMARY KEY, pid INT REFERENCES fk277_parent(id) ON DELETE CASCADE ON UPDATE CASCADE, note VARCHAR)',
            sess
        );
        await runSql(`INSERT INTO fk277_parent VALUES (1, 'p1'), (2, 'p2')`, sess);
        await runSql(`INSERT INTO fk277_child VALUES (10, 1, 'c10'), (20, 2, 'c20')`, sess);

        const db = getDatabaseManager().getDatabase('relational');

        // 1. Verify autocommit ON DELETE CASCADE blocks on a tx holding an EXCLUSIVE lock on child row 10,
        //    and does NOT deadlock when tx1 commits (which acquires commitMutex).
        const tx1 = newSession();
        await runSql('BEGIN', tx1);
        await runSql(`UPDATE fk277_child SET note = 'locked_by_tx1' WHERE id = 10`, tx1);

        let cascadeFinished = false;
        const cascadeDeletePromise = runSql('DELETE FROM fk277_parent WHERE id = 1', newSession()).then((res) => {
            cascadeFinished = true;
            return res;
        });

        // Give the autocommit cascade time to acquire parent lock and block on child row 10 lock
        await new Promise(r => setTimeout(r, 40));
        expect(cascadeFinished).toBe(false);

        // Committing tx1 requires commitMutex and releases child row 10 lock -> must NOT deadlock!
        await runSql('COMMIT', tx1);
        await cascadeDeletePromise;
        expect(cascadeFinished).toBe(true);

        const remaining = await runSql('SELECT id FROM fk277_child ORDER BY id', sess);
        expect(remaining.rows).toEqual([[20]]);

        // 2. Verify autocommit ON UPDATE CASCADE uses stageMultiLSMBatch with skipBackpressureWait=true
        //    and awaits durabilityPromise outside commitMutex.
        const origStage = db.unifiedWal.stageMultiLSMBatch.bind(db.unifiedWal);
        const stageCalls = [];
        let commitMutexLockedDuringDurability = null;
        db.unifiedWal.stageMultiLSMBatch = async (batches, opts) => {
            stageCalls.push({ lsmKeys: [...batches.keys()], opts });
            const res = await origStage(batches, opts);
            return {
                ...res,
                durabilityPromise: res.durabilityPromise.then(async () => {
                    // Check whether commitMutex is already released while durabilityPromise finishes
                    await new Promise(r => setImmediate(r));
                    commitMutexLockedDuringDurability = db.commitMutex.isLocked?.() ?? false;
                })
            };
        };

        try {
            await runSql('UPDATE fk277_parent SET id = 200 WHERE id = 2', newSession());
        } finally {
            db.unifiedWal.stageMultiLSMBatch = origStage;
        }

        expect(stageCalls.length).toBeGreaterThanOrEqual(1);
        expect(stageCalls[0].opts.skipBackpressureWait).toBe(true);
        expect(commitMutexLockedDuringDurability).toBe(false);

        const childAfterUpd = await runSql('SELECT id, pid FROM fk277_child WHERE id = 20', sess);
        expect(childAfterUpd.rows).toEqual([[20, 200]]);
    });

    test('createTransactionalCatalogView is cached per catalogOverlay.version and invalidates on DDL mutation or ROLLBACK TO SAVEPOINT', async () => {
        const db = getDatabaseManager().getDatabase('relational');
        const txSess = newSession();

        await runSql('BEGIN', txSess);
        try {
            await runSql('CREATE TABLE tx_cat_cache_1 (id INT PRIMARY KEY)', txSess);
            const tx = txSess.transaction;
            expect(tx.catalogOverlay.version).toBeGreaterThan(0);

            const v1 = getCachedTransactionalCatalogView(db.catalog, tx);
            const v2 = getCachedTransactionalCatalogView(db.catalog, tx);
            // Exact same cached view reference when overlay version is unchanged
            expect(v2.view).toBe(v1.view);
            expect(v2.tablesView).toBe(v1.tablesView);
            expect(v1.view.resolveTable('public', 'tx_cat_cache_1')).not.toBeNull();

            // Subsequent SELECT inside the same DDL tx must preserve the cached view
            await runSql('SELECT COUNT(*) FROM tx_cat_cache_1', txSess);
            const vAfterSelect = getCachedTransactionalCatalogView(db.catalog, tx);
            expect(vAfterSelect.view).toBe(v1.view);

            // Mutating DDL increments catalogOverlay.version and invalidates the cache
            const versionBefore = tx.catalogOverlay.version;
            await runSql('SAVEPOINT sp_cat', txSess);
            await runSql('CREATE TABLE tx_cat_cache_2 (id INT PRIMARY KEY)', txSess);
            expect(tx.catalogOverlay.version).toBeGreaterThan(versionBefore);

            const v3 = getCachedTransactionalCatalogView(db.catalog, tx);
            expect(v3.view).not.toBe(v1.view);
            expect(v3.view.resolveTable('public', 'tx_cat_cache_2')).not.toBeNull();

            // ROLLBACK TO SAVEPOINT invalidates the cached view so dropped overlay table vanishes
            await runSql('ROLLBACK TO SAVEPOINT sp_cat', txSess);
            const v4 = getCachedTransactionalCatalogView(db.catalog, tx);
            expect(v4.view).not.toBe(v3.view);
            expect(v4.view.resolveTable('public', 'tx_cat_cache_2')).toBeNull();
            expect(v4.view.resolveTable('public', 'tx_cat_cache_1')).not.toBeNull();
        } finally {
            await runSql('ROLLBACK', txSess);
        }
    });
});
