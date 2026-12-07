import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { BindingContext } from '../query-processor/binder/BindingContext.js';
import { collectWindowExpressions, groupWindowStages } from '../execution-engine/WindowUtils.js';
import { createUserCancelError } from '../execution-engine/QueryCancellation.js';
import { PhysicalSort } from '../query-processor/physical-plan/PhysicalSort.js';
import { PhysicalWindowAgg } from '../query-processor/physical-plan/PhysicalWindowAgg.js';
import { analyzeAndKeyBoundNode } from '../query-processor/optimizer/PlanCache.js';

function parseResult(raw) {
    return JSON.parse(raw.slice(0, -1));
}

describe('Window Functions (Issue #138)', () => {
    let tempDir;
    let executeSql;
    let shutdown;
    let getCatalogReader;
    let session;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-window-138-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        executeSql = engineMod.default;
        shutdown = engineMod.shutdown;
        getCatalogReader = engineMod.getCatalogReader;
        session = { currentDatabase: 'relational' };

        await executeSql(parseSql(`
            CREATE TABLE wf_emp (
                id INTEGER PRIMARY KEY,
                dept VARCHAR(32),
                salary INTEGER,
                bonus INTEGER
            )
        `), session);
        await executeSql(parseSql(`
            INSERT INTO wf_emp VALUES
                (1, 'eng', 100, 10),
                (2, 'eng', 120, 20),
                (3, 'eng', 120, 15),
                (4, 'eng', 150, 30),
                (5, 'sales', 80, 5),
                (6, 'sales', 90, 10),
                (7, 'sales', 90, NULL),
                (8, 'hr', 70, 5)
        `), session);
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        delete process.env.DATA_DIR;
        if (tempDir) {
            await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
        }
    });

    async function expectSqlError(sql, expectedCode, params = null, paramTypes = []) {
        let caught = null;
        try {
            await executeSql(parseSql(sql), session, params, paramTypes);
        } catch (err) {
            caught = err;
        }
        expect(caught).not.toBeNull();
        expect(caught.sqlState).toBe(expectedCode);
    }

    describe('SQLSTATE validations', () => {
        test('rejects window functions in disallowed clauses with 42803', async () => {
            await expectSqlError('SELECT id FROM wf_emp WHERE ROW_NUMBER() OVER () = 1', '42803');
            await expectSqlError('SELECT id FROM wf_emp GROUP BY ROW_NUMBER() OVER ()', '42803');
            await expectSqlError('SELECT dept FROM wf_emp GROUP BY dept HAVING SUM(salary) OVER () > 0', '42803');
            await expectSqlError(
                'SELECT a.id FROM wf_emp a JOIN wf_emp b ON ROW_NUMBER() OVER () = b.id',
                '42803'
            );
            await expectSqlError('SELECT id FROM wf_emp ORDER BY id LIMIT ROW_NUMBER() OVER ()', '42803');
            await expectSqlError('SELECT id FROM wf_emp ORDER BY id OFFSET ROW_NUMBER() OVER ()', '42803');
            await expectSqlError('SELECT SUM(ROW_NUMBER() OVER ()) FROM wf_emp', '42803');
            await expectSqlError('UPDATE wf_emp SET salary = ROW_NUMBER() OVER () WHERE id = 1', '42803');
            await expectSqlError('DELETE FROM wf_emp WHERE id = 999 RETURNING ROW_NUMBER() OVER ()', '42803');
            await expectSqlError("INSERT INTO wf_emp VALUES (9, 'x', ROW_NUMBER() OVER (), 1)", '42803');
            await expectSqlError(
                'CREATE TABLE wf_bad_check (x INTEGER CHECK (ROW_NUMBER() OVER () > 0))',
                '42803'
            );
            await expectSqlError(
                'CREATE TABLE wf_bad_default (x INTEGER DEFAULT (ROW_NUMBER() OVER ()))',
                '42803'
            );
        });

        test('rejects nested window functions and invalid window definitions with 42P20', async () => {
            await expectSqlError(
                'SELECT SUM(ROW_NUMBER() OVER (ORDER BY id)) OVER () FROM wf_emp',
                '42P20'
            );
            await expectSqlError(
                'SELECT ROW_NUMBER() OVER (PARTITION BY SUM(salary) OVER ()) FROM wf_emp',
                '42P20'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (ORDER BY dept, salary RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) FROM wf_emp',
                '42P20'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (ORDER BY id ROWS UNBOUNDED FOLLOWING) FROM wf_emp',
                '42P20'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED PRECEDING) FROM wf_emp',
                '42P20'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM wf_emp',
                '42P20'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (w1) FROM wf_emp WINDOW w1 AS (ORDER BY id), w1 AS (ORDER BY salary)',
                '42P20'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (w1 ORDER BY salary) FROM wf_emp WINDOW w1 AS (ORDER BY id)',
                '42P20'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (missing_win) FROM wf_emp',
                '42704'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (w1) FROM wf_emp WINDOW w1 AS (w2), w2 AS (w1)',
                '42704'
            );
        });

        test('rejects unsupported window features with 0A000 and wrong-context calls with 42809', async () => {
            await expectSqlError('SELECT SUM(DISTINCT salary) OVER () FROM wf_emp', '0A000');
            await expectSqlError(
                'SELECT ROW_NUMBER() FILTER (WHERE salary > 100) OVER (ORDER BY id) FROM wf_emp',
                '0A000'
            );
            await expectSqlError('SELECT ROW_NUMBER() OVER (ORDER BY id) FROM wf_emp FOR UPDATE', '0A000');
            await expectSqlError('SELECT ROW_NUMBER() FROM wf_emp', '42809');
            await expectSqlError('SELECT LAG(salary) FROM wf_emp', '42809');
            await expectSqlError('SELECT ABS(salary) OVER () FROM wf_emp', '42809');
        });

        test('rejects invalid numeric arguments and offsets with 22023', async () => {
            await expectSqlError('SELECT NTILE(0) OVER (ORDER BY id) FROM wf_emp', '22023');
            await expectSqlError('SELECT NTILE(-2) OVER (ORDER BY id) FROM wf_emp', '22023');
            await expectSqlError('SELECT NTH_VALUE(salary, 0) OVER (ORDER BY id) FROM wf_emp', '22023');
            await expectSqlError('SELECT NTH_VALUE(salary, -1) OVER (ORDER BY id) FROM wf_emp', '22023');
            await expectSqlError('SELECT LAG(salary, -1) OVER (ORDER BY id) FROM wf_emp', '22023');
            await expectSqlError('SELECT LEAD(salary, -3) OVER (ORDER BY id) FROM wf_emp', '22023');
            await expectSqlError(
                'SELECT SUM(salary) OVER (ORDER BY id ROWS -1 PRECEDING) FROM wf_emp',
                '22023'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (ORDER BY salary RANGE -5 PRECEDING) FROM wf_emp',
                '22023'
            );
            await expectSqlError(
                'SELECT SUM(salary) OVER (ORDER BY id ROWS NULL PRECEDING) FROM wf_emp',
                '22023'
            );
        });
    });

    describe('Return type metadata and stage planning', () => {
        test('infers PostgreSQL-compatible output column types for window functions', async () => {
            const res = parseResult(await executeSql(parseSql(`
                SELECT
                    ROW_NUMBER() OVER (ORDER BY id) AS rn,
                    RANK() OVER (ORDER BY salary) AS rnk,
                    DENSE_RANK() OVER (ORDER BY salary) AS drnk,
                    NTILE(3) OVER (ORDER BY id) AS tile,
                    COUNT(*) OVER () AS cnt,
                    SUM(salary) OVER () AS total_sal,
                    AVG(salary) OVER () AS avg_sal,
                    LAG(salary) OVER (ORDER BY id) AS prev_sal
                FROM wf_emp
                ORDER BY id
                LIMIT 1
            `), session));

            expect(res.column_types).toEqual([
                'BIGINT',
                'BIGINT',
                'BIGINT',
                'BIGINT',
                'BIGINT',
                'NUMERIC',
                'NUMERIC',
                'INTEGER'
            ]);
            expect(res.rows[0]).toEqual(['1', '5', '4', '1', '8', '820', '102.5', null]);
        });

        test('groupWindowStages shares compatible sort prefixes and aligns outer ORDER BY last', () => {
            const catalog = getCatalogReader('relational');
            const binder = new Binder(catalog);
            const ast = parseSql(`
                SELECT
                    id,
                    ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC, id ASC) AS r1,
                    SUM(salary) OVER (PARTITION BY dept) AS s1,
                    RANK() OVER (ORDER BY salary DESC) AS r2,
                    COUNT(*) OVER () AS c1
                FROM wf_emp
                ORDER BY salary DESC
            `);
            const bound = binder.bind(ast, new BindingContext());
            const windowSpecs = collectWindowExpressions(
                bound.selectList.map((s) => s.boundExpression)
            );
            const stages = groupWindowStages(windowSpecs, bound.orderBy);

            expect(stages.length).toBe(2);
            const deptStage = stages.find((st) => st.windowSpecs.some((sp) => sp.functionName === 'ROW_NUMBER'));
            expect(deptStage).toBeDefined();
            expect(deptStage.windowSpecs.map((sp) => sp.functionName).sort()).toEqual(['ROW_NUMBER', 'SUM']);
            expect(stages[stages.length - 1].windowSpecs.map((sp) => sp.functionName)).toContain('RANK');

            const ast3 = parseSql(`
                SELECT
                    ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC, id ASC) AS r1,
                    SUM(salary) OVER (PARTITION BY dept) AS s1,
                    LAG(salary) OVER (ORDER BY id ASC) AS l1,
                    RANK() OVER (ORDER BY salary DESC) AS r2
                FROM wf_emp
                ORDER BY salary DESC
            `);
            const bound3 = binder.bind(ast3, new BindingContext());
            const specs3 = collectWindowExpressions(bound3.selectList.map((s) => s.boundExpression));
            const stages3 = groupWindowStages(specs3, bound3.orderBy);
            expect(stages3.length).toBe(3);
            expect(stages3[stages3.length - 1].windowSpecs.map((sp) => sp.functionName)).toEqual(['RANK']);
        });
    });

    describe('PlanCache parameterized queries', () => {
        test('reuses cached plan while substituting runtime window parameters accurately', async () => {
            const sql = `
                SELECT
                    id,
                    NTILE($1) OVER (ORDER BY id) AS tile,
                    LAG(salary, $2, $3) OVER (ORDER BY id) AS prev_sal,
                    SUM(salary) OVER (ORDER BY id ROWS BETWEEN $2 PRECEDING AND CURRENT ROW) AS win_sum
                FROM wf_emp
                WHERE dept = 'eng'
                ORDER BY id
            `;
            const ast = parseSql(sql);

            const res1 = parseResult(await executeSql(ast, session, [2, 1, -1], ['INTEGER', 'INTEGER', 'INTEGER']));
            expect(res1.rows).toEqual([
                [1, '1', -1, '100'],
                [2, '1', 100, '220'],
                [3, '2', 120, '240'],
                [4, '2', 120, '270']
            ]);

            const res2 = parseResult(await executeSql(ast, session, [4, 2, -99], ['INTEGER', 'INTEGER', 'INTEGER']));
            expect(res2.rows).toEqual([
                [1, '1', -99, '100'],
                [2, '2', -99, '220'],
                [3, '3', 100, '340'],
                [4, '4', 120, '390']
            ]);
        });
    });

    describe('work_mem spill integration and _windowRow preservation', () => {
        test('preserves _windowRow and _windowResults across spilling PhysicalSort nodes', async () => {
            const rows = Array.from({ length: 120 }, (_, i) => [
                i + 1,
                i % 4,
                (i * 17) % 53
            ]);

            const catalog = getCatalogReader('relational');
            const ctx = {
                catalog,
                session: { currentDatabase: 'relational' },
                columns: [{ name: 'id' }, { name: 'grp' }, { name: 'val' }],
                tables: new Map(),
                workMem: 256
            };

            const sourcePlan = {
                async *execute() {
                    for (const r of rows) {
                        yield r;
                    }
                }
            };

            const sortForWin = new PhysicalSort(sourcePlan, [
                { expression: { type: 'IDENTIFIER', value: 'grp' }, direction: 'ASC', nulls: 'LAST' },
                { expression: { type: 'IDENTIFIER', value: 'val' }, direction: 'ASC', nulls: 'LAST' },
                { expression: { type: 'IDENTIFIER', value: 'id' }, direction: 'ASC', nulls: 'LAST' }
            ]);

            const windowSpec = {
                key: 'win_rn',
                functionName: 'ROW_NUMBER',
                args: [],
                isStar: false,
                filter: null,
                partitionBy: [{ type: 'IDENTIFIER', value: 'grp' }],
                orderBy: [
                    { expression: { type: 'IDENTIFIER', value: 'val' }, direction: 'ASC', nulls: 'LAST' },
                    { expression: { type: 'IDENTIFIER', value: 'id' }, direction: 'ASC', nulls: 'LAST' }
                ],
                frame: {
                    mode: 'RANGE',
                    start: { type: 'UNBOUNDED_PRECEDING', offset: null },
                    end: { type: 'CURRENT_ROW', offset: null }
                },
                hasAsync: false
            };

            const winPlan = new PhysicalWindowAgg(
                sortForWin,
                [windowSpec],
                windowSpec.partitionBy,
                windowSpec.orderBy
            );

            const outerSort = new PhysicalSort(winPlan, [
                { expression: { type: 'IDENTIFIER', value: 'id' }, direction: 'DESC', nulls: 'LAST' }
            ]);

            const collected = [];
            for await (const row of outerSort.execute(ctx)) {
                collected.push(row);
            }

            expect(sortForWin.lastExecutionStats.spilled).toBe(true);
            expect(outerSort.lastExecutionStats.spilled).toBe(true);
            expect(collected.length).toBe(120);
            expect(collected[0].baseRow[0]).toBe(120);
            expect(collected[119].baseRow[0]).toBe(1);
            for (const row of collected) {
                expect(row._windowRow).toBe(true);
                expect(row._windowResults instanceof Map).toBe(true);
                const rn = row._windowResults.get('win_rn');
                expect(typeof rn).toBe('bigint');
                expect(rn >= 1n && rn <= 30n).toBe(true);
            }
        });

        test('executes multi-stage window query under low work_mem GUC', async () => {
            await executeSql(parseSql(`
                CREATE TABLE wf_spill (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER)
            `), session);
            const values = Array.from({ length: 150 }, (_, i) => `(${i + 1}, ${i % 5}, ${(i * 19) % 41})`).join(', ');
            await executeSql(parseSql(`INSERT INTO wf_spill VALUES ${values}`), session);

            await executeSql(parseSql("SET work_mem = '1kB'"), session);
            try {
                const res = parseResult(await executeSql(parseSql(`
                    SELECT
                        id,
                        grp,
                        ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val ASC, id ASC) AS rn,
                        SUM(val) OVER (PARTITION BY val) AS val_sum
                    FROM wf_spill
                    ORDER BY id DESC
                    LIMIT 5
                `), session));

                expect(res.rows.length).toBe(5);
                expect(res.rows.map((r) => r[0])).toEqual([150, 149, 148, 147, 146]);
                for (const row of res.rows) {
                    expect(Number(row[2])).toBeGreaterThanOrEqual(1);
                    expect(Number(row[3])).toBeGreaterThanOrEqual(0);
                }
            } finally {
                await executeSql(parseSql('RESET work_mem'), session);
                await executeSql(parseSql('DROP TABLE wf_spill'), session);
            }
        });
    });

    describe('Cooperative cancellation (57014)', () => {
        test('aborts PhysicalWindowAgg cleanly when AbortSignal fires', async () => {
            const controller = new AbortController();
            const totalRows = 600;
            let yielded = 0;

            const inputPlan = {
                async *execute() {
                    for (let i = 0; i < totalRows; i++) {
                        yielded++;
                        if (i === 10) {
                            controller.abort(createUserCancelError());
                        }
                        yield [i, 1, i];
                    }
                }
            };

            const winSpec = {
                key: 'win_sum',
                functionName: 'SUM',
                args: [{ type: 'IDENTIFIER', value: 'val' }],
                isStar: false,
                filter: null,
                partitionBy: [{ type: 'IDENTIFIER', value: 'grp' }],
                orderBy: [{ expression: { type: 'IDENTIFIER', value: 'id' }, direction: 'ASC', nulls: 'LAST' }],
                frame: {
                    mode: 'RANGE',
                    start: { type: 'UNBOUNDED_PRECEDING', offset: null },
                    end: { type: 'CURRENT_ROW', offset: null }
                },
                hasAsync: false
            };

            const winPlan = new PhysicalWindowAgg(inputPlan, [winSpec], winSpec.partitionBy, winSpec.orderBy);
            const ctx = {
                catalog: getCatalogReader('relational'),
                session: {
                    currentDatabase: 'relational',
                    activeQueryController: controller
                },
                columns: [{ name: 'id' }, { name: 'grp' }, { name: 'val' }],
                tables: new Map()
            };

            let caught = null;
            const drained = [];
            try {
                for await (const row of winPlan.execute(ctx)) {
                    drained.push(row);
                }
            } catch (err) {
                caught = err;
            }

            expect(caught).not.toBeNull();
            expect(caught.sqlState).toBe('57014');
            expect(yielded).toBeLessThan(totalRows);
            expect(drained.length).toBeLessThan(totalRows);
        });

        test('analyzeAndKeyBoundNode produces identical cache keys for equivalent parameterized window specs', async () => {
            const catalog = getCatalogReader('relational');
            const binder = new Binder(catalog);
            const sql = 'SELECT ROW_NUMBER() OVER (ORDER BY id) FROM wf_emp WHERE salary > $1';
            const bound1 = binder.bind(parseSql(sql), new BindingContext({ paramTypes: ['INTEGER'] }));
            const bound2 = binder.bind(parseSql(sql), new BindingContext({ paramTypes: ['INTEGER'] }));
            const boundDifferent = binder.bind(
                parseSql('SELECT RANK() OVER (ORDER BY id) FROM wf_emp WHERE salary > $1'),
                new BindingContext({ paramTypes: ['INTEGER'] })
            );

            expect(bound1.hasWindowFunctions).toBe(true);
            const k1 = analyzeAndKeyBoundNode(bound1);
            const k2 = analyzeAndKeyBoundNode(bound2);
            const kDiff = analyzeAndKeyBoundNode(boundDifferent);
            expect(k1.key).toBe(k2.key);
            expect(k1.key).not.toBe(kDiff.key);
        });
    });
});
