import fs from 'node:fs/promises';
import fsSync from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { analyzeAndKeyBoundNode } from '../query-processor/optimizer/PlanCache.js';
import { PhysicalSort } from '../query-processor/physical-plan/PhysicalSort.js';
import { PhysicalDistinctOn } from '../query-processor/physical-plan/PhysicalDistinctOn.js';
import { createUserCancelError } from '../execution-engine/QueryCancellation.js';
import {
    Decimal,
    DateValue,
    TimestampValue,
    UuidValue,
    JsonbValue,
    ArrayValue
} from '../execution-engine/ValueUtils.js';

describe('SELECT DISTINCT ON: SQLSTATE 42P10, PlanCache separation, and streaming O(1)-memory dedup (#139)', () => {
    let tempDir;
    let executeSql;
    let shutdown;
    let catalog;

    const runSql = async (sql, session) => {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session);
        if (typeof raw === 'string' && raw.endsWith('\0')) {
            return JSON.parse(raw.slice(0, -1));
        }
        return raw;
    };

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-distinct-on-139-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        executeSql = engineMod.default;
        shutdown = engineMod.shutdown;
        catalog = engineMod.getCatalogReader('relational');

        const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
        await runSql(`
            CREATE TABLE don_jest_emp (
                id INTEGER PRIMARY KEY,
                dept TEXT,
                role TEXT,
                salary INTEGER
            )
        `, session);
        await runSql(`
            INSERT INTO don_jest_emp VALUES
                (1, 'eng', 'sr', 150),
                (2, 'eng', 'jr', 100),
                (3, 'sales', 'sr', 130),
                (4, 'sales', 'jr', 110),
                (5, NULL, 'intern', 50),
                (6, NULL, 'intern', 80)
        `, session);
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    test('enforces SQLSTATE 42P10 on mismatched ORDER BY and invalid ordinals, 0A000 on FOR UPDATE, 42601 on empty list', async () => {
        const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };

        await expect(
            runSql('SELECT DISTINCT ON (dept) dept, salary FROM don_jest_emp ORDER BY salary DESC', session)
        ).rejects.toMatchObject({
            sqlState: '42P10',
            message: 'SELECT DISTINCT ON expressions must match initial ORDER BY expressions'
        });

        await expect(
            runSql('SELECT DISTINCT ON (dept, role) dept, role, salary FROM don_jest_emp ORDER BY dept, salary DESC, role', session)
        ).rejects.toMatchObject({
            sqlState: '42P10',
            message: 'SELECT DISTINCT ON expressions must match initial ORDER BY expressions'
        });

        await expect(
            runSql('SELECT DISTINCT ON (LOWER(dept)) dept FROM don_jest_emp ORDER BY dept', session)
        ).rejects.toMatchObject({
            sqlState: '42P10',
            message: 'SELECT DISTINCT ON expressions must match initial ORDER BY expressions'
        });

        await expect(
            runSql('SELECT DISTINCT ON (5) dept, salary FROM don_jest_emp ORDER BY 1', session)
        ).rejects.toMatchObject({ sqlState: '42P10' });

        await expect(
            runSql('SELECT DISTINCT ON (-1) dept, salary FROM don_jest_emp ORDER BY 1', session)
        ).rejects.toMatchObject({ sqlState: '42P10' });

        await expect(
            runSql('SELECT DISTINCT ON (dept) dept FROM don_jest_emp ORDER BY dept FOR UPDATE', session)
        ).rejects.toMatchObject({ sqlState: '0A000' });

        expect(() => parseSql('SELECT DISTINCT ON () dept FROM don_jest_emp')).toThrow(
            expect.objectContaining({ sqlState: '42601' })
        );
    });

    test('PlanCache separates plain SELECT, SELECT DISTINCT, and distinct SELECT DISTINCT ON keys', () => {
        const binder = new Binder(catalog, ['public']);

        const boundPlain = binder.bind(parseSql('SELECT dept, role FROM don_jest_emp ORDER BY dept, role'));
        const boundDistinct = binder.bind(parseSql('SELECT DISTINCT dept, role FROM don_jest_emp ORDER BY dept, role'));
        const boundDistinctOnOne = binder.bind(parseSql('SELECT DISTINCT ON (dept) dept, role FROM don_jest_emp ORDER BY dept, role'));
        const boundDistinctOnTwo = binder.bind(parseSql('SELECT DISTINCT ON (dept, role) dept, role FROM don_jest_emp ORDER BY dept, role'));
        const boundDistinctOnOther = binder.bind(parseSql('SELECT DISTINCT ON (role) dept, role FROM don_jest_emp ORDER BY role, dept'));

        const keys = [
            analyzeAndKeyBoundNode(boundPlain).key,
            analyzeAndKeyBoundNode(boundDistinct).key,
            analyzeAndKeyBoundNode(boundDistinctOnOne).key,
            analyzeAndKeyBoundNode(boundDistinctOnTwo).key,
            analyzeAndKeyBoundNode(boundDistinctOnOther).key
        ];

        expect(new Set(keys).size).toBe(5);
    });

    test('PhysicalDistinctOn streams O(1)-memory deduplication over spilled PhysicalSort with rich types, early stop, and cancellation', async () => {
        const columns = [
            { name: 'grp', tableName: 't', tableAlias: 't', dataType: 'INTEGER' },
            { name: 'score', tableName: 't', tableAlias: 't', dataType: 'INTEGER' },
            { name: 'dec_key', tableName: 't', tableAlias: 't', dataType: 'NUMERIC' },
            { name: 'tag', tableName: 't', tableAlias: 't', dataType: 'TEXT' }
        ];

        // 40 logical groups (including group 0 = NULL) x 6 rows each = 240 rows with unsorted scores
        const rows = [];
        for (let rep = 0; rep < 6; rep++) {
            for (let g = 39; g >= 0; g--) {
                const score = ((g * 7 + rep * 13) % 100);
                const grpVal = g === 0 ? null : g;
                const decVal = g === 0 ? null : new Decimal(rep % 2 === 0 ? `${g}.5` : `${g}.500`);
                rows.push([grpVal, score, decVal, `g${g}-r${rep}-s${score}`]);
            }
        }

        const makeChild = () => ({
            async *execute() {
                for (const r of rows) {
                    yield r;
                }
            }
        });

        const grpCol = { type: 'BoundColumn', column: 'grp', table: 't', dataType: 'INTEGER' };
        const decCol = { type: 'BoundColumn', column: 'dec_key', table: 't', dataType: 'NUMERIC' };
        const scoreCol = { type: 'BoundColumn', column: 'score', table: 't', dataType: 'INTEGER' };
        const sortExprs = [
            { expression: grpCol, direction: 'ASC', nullsOrder: 'LAST', isResolvedExpression: true },
            { expression: decCol, direction: 'ASC', nullsOrder: 'LAST', isResolvedExpression: true },
            { expression: scoreCol, direction: 'DESC', nullsOrder: 'FIRST', isResolvedExpression: true }
        ];

        const baseCtx = {
            tables: new Map(),
            columns,
            selectExpressions: [],
            fromClause: null,
            session: null,
            params: null
        };

        // 1. In-memory sort + streaming DISTINCT ON
        const memSort = new PhysicalSort(makeChild(), sortExprs);
        const memUnique = new PhysicalDistinctOn(memSort, [grpCol, decCol]);
        const memOut = [];
        for await (const r of memUnique.execute({ ...baseCtx, workMem: 16 * 1024 * 1024 })) {
            memOut.push(r);
        }
        expect(memSort.lastExecutionStats.spilled).toBe(false);
        expect(memUnique.lastExecutionStats).toEqual({ inputRows: 240, outputRows: 40, streaming: true });
        expect(memOut).toHaveLength(40);
        // Last group should be NULL (due to ASC NULLS LAST) with highest score in group 0
        expect(memOut[39][0]).toBeNull();
        expect(memOut[39][1]).toBe(65); // max of (0*7 + rep*13)%100 for rep=0..5 is 5*13=65

        // 2. Spilled sort under tight work_mem (2KB) + O(1) streaming DISTINCT ON matches exactly
        const spillSort = new PhysicalSort(makeChild(), sortExprs);
        const spillUnique = new PhysicalDistinctOn(spillSort, [grpCol, decCol]);
        const spillOut = [];
        for await (const r of spillUnique.execute({ ...baseCtx, workMem: 2048 })) {
            spillOut.push(r);
        }
        expect(spillSort.lastExecutionStats.spilled).toBe(true);
        expect(spillSort.lastExecutionStats.runCount).toBeGreaterThan(1);
        expect(fsSync.existsSync(spillSort.lastExecutionStats.spillDir)).toBe(false);
        expect(spillUnique.lastExecutionStats).toEqual({ inputRows: 240, outputRows: 40, streaming: true });
        expect(spillOut.map(r => [r[0], r[1], r[3]])).toEqual(memOut.map(r => [r[0], r[1], r[3]]));

        // 3. Early consumer stop (LIMIT 5) closes spilled sort stream and removes spill directory
        const earlySort = new PhysicalSort(makeChild(), sortExprs);
        const earlyUnique = new PhysicalDistinctOn(earlySort, [grpCol, decCol]);
        const first5 = [];
        for await (const r of earlyUnique.execute({ ...baseCtx, workMem: 2048 })) {
            first5.push(r);
            if (first5.length === 5) break;
        }
        expect(first5).toHaveLength(5);
        expect(earlySort.lastExecutionStats.spilled).toBe(true);
        expect(fsSync.existsSync(earlySort.lastExecutionStats.spillDir)).toBe(false);
        expect(earlyUnique.lastExecutionStats.outputRows).toBe(5);
        expect(earlyUnique.lastExecutionStats.inputRows).toBeLessThan(240);

        // 4. Rich-type canonical equality (Date, Timestamp, UUID, JSONB, Array)
        const richCols = [
            { name: 'd', tableName: 'r', tableAlias: 'r', dataType: 'DATE' },
            { name: 'ts', tableName: 'r', tableAlias: 'r', dataType: 'TIMESTAMP' },
            { name: 'u', tableName: 'r', tableAlias: 'r', dataType: 'UUID' },
            { name: 'j', tableName: 'r', tableAlias: 'r', dataType: 'JSONB' },
            { name: 'a', tableName: 'r', tableAlias: 'r', dataType: 'INTEGER[]' },
            { name: 'seq', tableName: 'r', tableAlias: 'r', dataType: 'INTEGER' }
        ];
        const richRows = [
            [
                new DateValue('2024-06-01'),
                new TimestampValue('2024-06-01T10:00:00'),
                new UuidValue('550e8400-e29b-41d4-a716-446655440001'),
                new JsonbValue({ a: 1, b: 'x' }),
                new ArrayValue([1, null, 2], 'INTEGER'),
                1
            ],
            [
                new DateValue('2024-06-01'),
                new TimestampValue('2024-06-01T10:00:00.000000'),
                new UuidValue('550e8400-e29b-41d4-a716-446655440001'),
                new JsonbValue({ b: 'x', a: 1 }),
                new ArrayValue([1, null, 2], 'INTEGER'),
                2
            ]
        ];
        const richUnique = new PhysicalDistinctOn(
            { async *execute() { for (const r of richRows) yield r; } },
            richCols.slice(0, 5).map(c => ({ type: 'BoundColumn', column: c.name, table: 'r', dataType: c.dataType }))
        );
        const richOut = [];
        for await (const r of richUnique.execute({ ...baseCtx, columns: richCols })) {
            richOut.push(r);
        }
        expect(richOut).toHaveLength(1);
        expect(richOut[0][5]).toBe(1);

        // 5. Query cancellation mid-stream throws SQLSTATE 57014
        const abortController = new AbortController();
        const cancelSession = { activeQueryController: abortController };
        const cancelUnique = new PhysicalDistinctOn(
            {
                async *execute() {
                    for (let idx = 0; idx < 600; idx++) {
                        if (idx === 300) abortController.abort(createUserCancelError());
                        yield [idx, idx, new Decimal(idx), `row-${idx}`];
                    }
                }
            },
            [grpCol]
        );
        await expect(async () => {
            for await (const _ of cancelUnique.execute({ ...baseCtx, session: cancelSession })) { // eslint-disable-line no-unused-vars
                // consume
            }
        }).rejects.toMatchObject({ sqlState: '57014' });
    });
});
