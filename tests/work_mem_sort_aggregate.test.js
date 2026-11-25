import fs from 'node:fs/promises';
import fsSync from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import parseSql, { TOKEN_TYPES } from '../parser/index.js';
import { PhysicalSort } from '../query-processor/physical-plan/PhysicalSort.js';
import { PhysicalAggregate } from '../query-processor/physical-plan/PhysicalAggregate.js';
import evaluateExpression from '../execution-engine/evaluateExpression.js';
import { Decimal } from '../execution-engine/ValueUtils.js';

describe('Streaming PhysicalAggregate and External Merge Sort under work_mem (#222)', () => {
    let tempDir;
    let executeSql;
    let shutdown;

    const runSql = async (sql, session) => {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session);
        if (typeof raw === 'string' && raw.endsWith('\0')) {
            return JSON.parse(raw.slice(0, -1));
        }
        return raw;
    };

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-wm-sort-agg-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        executeSql = engineMod.default;
        shutdown = engineMod.shutdown;

        const setupSession = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
        await runSql(
            'CREATE TABLE wm_items (id INT PRIMARY KEY, grp VARCHAR, num BIGINT, dec NUMERIC, tag VARCHAR)',
            setupSession
        );

        const values = [];
        for (let i = 1; i <= 200; i++) {
            const grpNum = i % 40;
            const grp = `'g_${String(grpNum).padStart(2, '0')}'`;
            const num = i % 10 === 0 ? 'NULL' : String(9007199254740000n + BigInt((i * 17) % 97));
            const dec = i % 7 === 0 ? 'NULL' : `${(i % 19) + 1}.${i % 10}`;
            const tag = i % 5 === 0 ? 'NULL' : `'t_${i % 6}'`;
            values.push(`(${i}, ${grp}, ${num}, ${dec}, ${tag})`);
        }
        await runSql(`INSERT INTO wm_items VALUES ${values.join(', ')}`, setupSession);
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    test('PhysicalSort external merge sort handles multi-key/types, multi-pass merge (>64 runs), early LIMIT, and cleanup', async () => {
        const inputRows = [];
        for (let i = 0; i < 160; i++) {
            const group = i % 8 === 0 ? null : `k_${(159 - i) % 11}`;
            const val = i % 5 === 0 ? null : new Decimal(`${(i * 37) % 101}.${i % 10}`);
            const big = 9007199254740992n + BigInt(160 - i);
            const arr = [group, val, big];
            arr._meta = { key: `row:public.t:${i}`, txId: i + 1 };
            inputRows.push(arr);
        }

        const makeChild = () => ({
            async *execute() {
                for (const r of inputRows) {
                    yield r;
                }
            }
        });

        const sortExprs = [
            { expression: { type: 'BoundColumn', column: 'grp', table: 't' }, order: 'DESC' },
            { expression: { type: 'BoundColumn', column: 'val', table: 't' }, order: 'ASC' },
            { expression: { type: 'BoundColumn', column: 'big', table: 't' }, order: 'ASC' }
        ];

        const baseCtx = {
            tables: new Map([['t', { columns: [{ name: 'grp' }, { name: 'val' }, { name: 'big' }] }]]),
            columns: [
                { name: 'grp', tableName: 't' },
                { name: 'val', tableName: 't' },
                { name: 'big', tableName: 't' }
            ],
            selectExpressions: [],
            fromClause: null
        };

        const memSort = new PhysicalSort(makeChild(), sortExprs);
        const memResults = [];
        for await (const r of memSort.execute({ ...baseCtx, workMem: 16 * 1024 * 1024 })) {
            memResults.push(r);
        }
        expect(memSort.lastExecutionStats.spilled).toBe(false);
        expect(memResults).toHaveLength(160);

        // Single-pass external merge (work_mem = 4KB)
        const spillSort = new PhysicalSort(makeChild(), sortExprs);
        const spillResults = [];
        for await (const r of spillSort.execute({ ...baseCtx, workMem: 4096 })) {
            spillResults.push(r);
        }
        expect(spillSort.lastExecutionStats.spilled).toBe(true);
        expect(spillSort.lastExecutionStats.runCount).toBeGreaterThanOrEqual(2);
        expect(fsSync.existsSync(spillSort.lastExecutionStats.spillDir)).toBe(false);
        expect(spillResults.map((r) => [r[0], r[1]?.toString() ?? null, r[2], r._meta])).toEqual(
            memResults.map((r) => [r[0], r[1]?.toString() ?? null, r[2], r._meta])
        );

        // Multi-pass external merge (>64 initial runs) and early consumer break (LIMIT 10)
        const multiPassSort = new PhysicalSort(makeChild(), sortExprs);
        const top10 = [];
        for await (const r of multiPassSort.execute({ ...baseCtx, workMem: 200 })) {
            top10.push(r);
            if (top10.length === 10) break;
        }
        expect(multiPassSort.lastExecutionStats.spilled).toBe(true);
        expect(multiPassSort.lastExecutionStats.runCount).toBeGreaterThan(64);
        expect(fsSync.existsSync(multiPassSort.lastExecutionStats.spillDir)).toBe(false);
        expect(top10.map((r) => [r[0], r[1]?.toString() ?? null, r[2]])).toEqual(
            memResults.slice(0, 10).map((r) => [r[0], r[1]?.toString() ?? null, r[2]])
        );
    });

    test('PhysicalAggregate streams O(1) rows per group and spills partitioned states identically under work_mem', async () => {
        const inputRows = [];
        for (let i = 0; i < 320; i++) {
            const grp = `grp_${String(i % 80).padStart(3, '0')}`;
            const val = i % 9 === 0 ? null : (i % 15) + 1;
            const dtag = i % 6 === 0 ? null : `tag_${i % 4}`;
            inputRows.push([grp, val, dtag]);
        }

        const makeChild = () => ({
            async *execute() {
                for (const r of inputRows) {
                    yield r;
                }
            }
        });

        const grpCol = { type: 'BoundColumn', column: 'grp', table: 't' };
        const valCol = { type: 'BoundColumn', column: 'val', table: 't' };
        const tagCol = { type: 'BoundColumn', column: 'tag', table: 't' };

        const countStarExpr = { type: 'BoundFunction', name: 'COUNT', args: [{ type: 'BoundStar' }] };
        const countValExpr = { type: 'BoundFunction', name: 'COUNT', args: [valCol] };
        const countDistExpr = { type: 'BoundFunction', name: 'COUNT', args: [tagCol], distinct: true };
        const sumExpr = { type: 'BoundFunction', name: 'SUM', args: [valCol] };
        const avgExpr = { type: 'BoundFunction', name: 'AVG', args: [valCol] };
        const minExpr = { type: 'BoundFunction', name: 'MIN', args: [valCol] };
        const maxExpr = { type: 'BoundFunction', name: 'MAX', args: [valCol] };

        const havingExpr = {
            type: 'BoundBinaryExpression',
            operator: TOKEN_TYPES.GREATER_THAN_OR_EQUAL,
            left: countStarExpr,
            right: { type: 'BoundLiteral', value: 4 }
        };

        const ctxBase = {
            tables: new Map([['t', { columns: [{ name: 'grp' }, { name: 'val' }, { name: 'tag' }] }]]),
            columns: [
                { name: 'grp', tableName: 't' },
                { name: 'val', tableName: 't' },
                { name: 'tag', tableName: 't' }
            ],
            selectExpressions: [
                { boundExpression: grpCol },
                { boundExpression: countStarExpr },
                { boundExpression: countValExpr },
                { boundExpression: countDistExpr },
                { boundExpression: sumExpr },
                { boundExpression: avgExpr },
                { boundExpression: minExpr },
                { boundExpression: maxExpr }
            ],
            fromClause: null
        };

        const projectGroup = (g) => [
            evaluateExpression(ctxBase.tables, grpCol, g, ctxBase.columns, ctxBase.selectExpressions, null),
            evaluateExpression(ctxBase.tables, countStarExpr, g, ctxBase.columns, ctxBase.selectExpressions, null),
            evaluateExpression(ctxBase.tables, countValExpr, g, ctxBase.columns, ctxBase.selectExpressions, null),
            evaluateExpression(ctxBase.tables, countDistExpr, g, ctxBase.columns, ctxBase.selectExpressions, null),
            evaluateExpression(ctxBase.tables, sumExpr, g, ctxBase.columns, ctxBase.selectExpressions, null).toString(),
            evaluateExpression(ctxBase.tables, avgExpr, g, ctxBase.columns, ctxBase.selectExpressions, null).toString(),
            evaluateExpression(ctxBase.tables, minExpr, g, ctxBase.columns, ctxBase.selectExpressions, null),
            evaluateExpression(ctxBase.tables, maxExpr, g, ctxBase.columns, ctxBase.selectExpressions, null)
        ];

        const memAgg = new PhysicalAggregate(makeChild(), [grpCol], havingExpr, true);
        const memOut = new Map();
        for await (const g of memAgg.execute({ ...ctxBase, workMem: 16 * 1024 * 1024 })) {
            expect(g.rows.length).toBeLessThanOrEqual(1);
            expect(g._aggResults).toBeInstanceOf(Map);
            const row = projectGroup(g);
            memOut.set(row[0], row);
        }
        expect(memAgg.lastExecutionStats.spilled).toBe(false);
        expect(memOut.size).toBe(80);

        const spillAgg = new PhysicalAggregate(makeChild(), [grpCol], havingExpr, true);
        const spillOut = new Map();
        for await (const g of spillAgg.execute({ ...ctxBase, workMem: 4096 })) {
            expect(g.rows.length).toBeLessThanOrEqual(1);
            const row = projectGroup(g);
            spillOut.set(row[0], row);
        }
        expect(spillAgg.lastExecutionStats.spilled).toBe(true);
        expect(spillAgg.lastExecutionStats.partitions).toBe(16);
        expect(fsSync.existsSync(spillAgg.lastExecutionStats.spillDir)).toBe(false);
        expect(spillOut).toEqual(memOut);

        // Empty table implicit aggregate
        const emptyChild = { async *execute() {} };
        const emptyAgg = new PhysicalAggregate(emptyChild, null, null, true);
        const emptyGroups = [];
        for await (const g of emptyAgg.execute({ ...ctxBase, workMem: 4096 })) {
            emptyGroups.push(g);
        }
        expect(emptyGroups).toHaveLength(1);
        expect(evaluateExpression(ctxBase.tables, countStarExpr, emptyGroups[0], ctxBase.columns, ctxBase.selectExpressions, null)).toBe(0);
        expect(evaluateExpression(ctxBase.tables, sumExpr, emptyGroups[0], ctxBase.columns, ctxBase.selectExpressions, null)).toBeNull();
    });

    test('end-to-end SQL GROUP BY + HAVING + ORDER BY + LIMIT produces identical results under 4kB vs 16MB work_mem', async () => {
        const memSession = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
        const spillSession = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

        await runSql("SET work_mem = '16MB'", memSession);
        await runSql("SET work_mem = '4kB'", spillSession);

        const queries = [
            `SELECT grp, COUNT(*), COUNT(dec), COUNT(DISTINCT tag), SUM(num), AVG(dec), MIN(num), MAX(tag)
             FROM wm_items
             GROUP BY grp
             HAVING COUNT(*) >= 5
             ORDER BY SUM(num) DESC, grp ASC
             LIMIT 15 OFFSET 3`,
            `SELECT id, grp, num, dec
             FROM wm_items
             ORDER BY tag ASC, dec DESC, id ASC
             LIMIT 35 OFFSET 10`,
            `SELECT COUNT(*), COUNT(dec), COUNT(DISTINCT tag), SUM(num), MIN(num), MAX(dec)
             FROM wm_items`
        ];

        for (const sql of queries) {
            const expected = await runSql(sql, memSession);
            const actual = await runSql(sql, spillSession);
            expect(actual.rows).toEqual(expected.rows);
        }
    });
});
