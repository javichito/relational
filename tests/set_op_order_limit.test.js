import fs from 'fs';
import os from 'os';
import path from 'path';
import parseSql from '../parser/index.js';
import { Catalog } from '../catalog/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { LogicalPlanner } from '../query-processor/planner/LogicalPlanner.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import ValidationError from '../execution-engine/errors/ValidationError.js';

describe('Set Operations ORDER BY / LIMIT / OFFSET', () => {
    describe('Parser AST structure', () => {
        test('attaches trailing ORDER BY, LIMIT, OFFSET to SET_OPERATION instead of right operand', () => {
            const ast = parseSql('SELECT a FROM t1 UNION ALL SELECT x FROM t2 ORDER BY 1 DESC LIMIT 5 OFFSET 2;');
            expect(ast.type).toBe('SET_OPERATION');
            expect(ast.operator).toBe('UNION');
            expect(ast.all).toBe(true);
            expect(ast.left.orderBy).toBeNull();
            expect(ast.left.limit).toBeNull();
            expect(ast.left.offset).toBeNull();
            expect(ast.right.orderBy).toBeNull();
            expect(ast.right.limit).toBeNull();
            expect(ast.right.offset).toBeNull();
            expect(ast.orderBy.orderByExpressions).toHaveLength(1);
            expect(ast.orderBy.orderByExpressions[0].order).toBe('DESC');
            expect(ast.limit.value).toBe(5);
            expect(ast.offset.value).toBe(2);
        });

        test('attaches trailing ORDER BY / LIMIT to INTERSECT and EXCEPT', () => {
            const intersectAst = parseSql('SELECT a FROM t1 INTERSECT SELECT x FROM t2 ORDER BY a LIMIT 2;');
            expect(intersectAst.type).toBe('SET_OPERATION');
            expect(intersectAst.operator).toBe('INTERSECT');
            expect(intersectAst.right.orderBy).toBeNull();
            expect(intersectAst.right.limit).toBeNull();
            expect(intersectAst.orderBy.orderByExpressions).toHaveLength(1);
            expect(intersectAst.limit.value).toBe(2);

            const exceptAst = parseSql('SELECT a FROM t1 EXCEPT SELECT x FROM t2 ORDER BY 1 DESC OFFSET 1;');
            expect(exceptAst.type).toBe('SET_OPERATION');
            expect(exceptAst.operator).toBe('EXCEPT');
            expect(exceptAst.right.orderBy).toBeNull();
            expect(exceptAst.right.offset).toBeNull();
            expect(exceptAst.orderBy.orderByExpressions).toHaveLength(1);
            expect(exceptAst.limit.value).toBeNull();
            expect(exceptAst.offset.value).toBe(1);
        });

        test('preserves INTERSECT > UNION precedence with trailing ORDER BY / LIMIT', () => {
            const ast = parseSql('SELECT 1 UNION SELECT 2 INTERSECT SELECT 2 ORDER BY 1 DESC LIMIT 1;');
            expect(ast.type).toBe('SET_OPERATION');
            expect(ast.operator).toBe('UNION');
            expect(ast.right.type).toBe('SET_OPERATION');
            expect(ast.right.operator).toBe('INTERSECT');
            expect(ast.right.orderBy).toBeNull();
            expect(ast.right.limit).toBeNull();
            expect(ast.orderBy.orderByExpressions).toHaveLength(1);
            expect(ast.limit.value).toBe(1);
        });

        test('supports parenthesized per-branch ORDER BY / LIMIT alongside outer ORDER BY / LIMIT', () => {
            const ast = parseSql('(SELECT a FROM t1 ORDER BY a DESC LIMIT 2) UNION ALL (SELECT x FROM t2 ORDER BY x ASC LIMIT 3) ORDER BY 1 ASC LIMIT 4 OFFSET 1;');
            expect(ast.type).toBe('SET_OPERATION');
            expect(ast.left.type).toBe('SELECT_STATEMENT');
            expect(ast.left.orderBy.orderByExpressions).toHaveLength(1);
            expect(ast.left.limit.value).toBe(2);
            expect(ast.right.type).toBe('SELECT_STATEMENT');
            expect(ast.right.orderBy.orderByExpressions).toHaveLength(1);
            expect(ast.right.limit.value).toBe(3);
            expect(ast.orderBy.orderByExpressions).toHaveLength(1);
            expect(ast.limit.value).toBe(4);
            expect(ast.offset.value).toBe(1);
        });

        test('supports parenthesized set operation followed by ORDER BY / LIMIT', () => {
            const ast = parseSql('(SELECT 1 UNION SELECT 2) ORDER BY 1 DESC LIMIT 1;');
            expect(ast.type).toBe('SET_OPERATION');
            expect(ast.operator).toBe('UNION');
            expect(ast.orderBy.orderByExpressions).toHaveLength(1);
            expect(ast.orderBy.orderByExpressions[0].order).toBe('DESC');
            expect(ast.limit.value).toBe(1);
        });

        test('tracks outerModifiers when parenthesized set op already has inner ORDER BY / LIMIT', () => {
            const ast = parseSql('(SELECT 1 UNION SELECT 2 ORDER BY 1 DESC LIMIT 1) ORDER BY 1 ASC;');
            expect(ast.type).toBe('SET_OPERATION');
            expect(ast.orderBy.orderByExpressions[0].order).toBe('DESC');
            expect(ast.limit.value).toBe(1);
            expect(ast.outerModifiers).toHaveLength(1);
            expect(ast.outerModifiers[0].orderBy.orderByExpressions[0].order).toBe('ASC');
        });

        test('parses FOR UPDATE after set operation ORDER BY / LIMIT', () => {
            const ast = parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY 1 LIMIT 2 FOR UPDATE;');
            expect(ast.type).toBe('SET_OPERATION');
            expect(ast.orderBy.orderByExpressions).toHaveLength(1);
            expect(ast.limit.value).toBe(2);
            expect(ast.forLock).toEqual({ lockMode: 'UPDATE', option: null });
        });

        test('rejects unparenthesized ORDER BY or LIMIT before set operator', () => {
            expect(() => parseSql('SELECT a FROM t1 ORDER BY a UNION SELECT x FROM t2;')).toThrow();
            expect(() => parseSql('SELECT a FROM t1 LIMIT 1 UNION SELECT x FROM t2;')).toThrow();
        });

        test('supports set operation with ORDER BY / LIMIT inside IN / EXISTS / scalar subqueries', () => {
            const inAst = parseSql('SELECT a FROM t1 WHERE a IN (SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY 1 DESC LIMIT 2);');
            const whereExpr = inAst.where.expression;
            expect(whereExpr.type).toBe('SUBQUERY_IN');
            expect(whereExpr.subquery.type).toBe('SET_OPERATION');
            expect(whereExpr.subquery.limit.value).toBe(2);
        });
    });

    describe('Binder and Planner integration', () => {
        let catalog;
        let testDir;

        beforeEach(async () => {
            testDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-setop-binder-'));
            catalog = new Catalog(testDir);
            await catalog.open();
            await catalog.createTable('public', 't1', [
                { name: 'a', dataType: 'INTEGER', primaryKey: true },
                { name: 'b', dataType: 'TEXT' }
            ]);
            await catalog.createTable('public', 't2', [
                { name: 'x', dataType: 'INTEGER', primaryKey: true },
                { name: 'y', dataType: 'TEXT' }
            ]);
        });

        afterEach(async () => {
            await catalog.close();
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true, force: true });
            }
        });

        test('binds ordinal positions, leftmost column names, aliases, and LIMIT/OFFSET', () => {
            const binder = new Binder(catalog);

            const byPos = binder.bind(parseSql('SELECT a, b FROM t1 UNION SELECT x, y FROM t2 ORDER BY 2 DESC, 1 ASC LIMIT 3 OFFSET 1;'));
            expect(byPos.orderBy).toHaveLength(2);
            expect(byPos.orderBy[0]).toMatchObject({ columnIndex: 1, direction: 'DESC' });
            expect(byPos.orderBy[1]).toMatchObject({ columnIndex: 0, direction: 'ASC' });
            expect(byPos.limit.value).toBe(3);
            expect(byPos.offset.value).toBe(1);

            const byCol = binder.bind(parseSql('SELECT a, b FROM t1 UNION SELECT x, y FROM t2 ORDER BY b DESC;'));
            expect(byCol.orderBy[0]).toMatchObject({ columnIndex: 1, direction: 'DESC' });

            const byAlias = binder.bind(parseSql('SELECT a AS id_col, b FROM t1 UNION SELECT x, y FROM t2 ORDER BY id_col DESC;'));
            expect(byAlias.orderBy[0]).toMatchObject({ columnIndex: 0, direction: 'DESC' });
        });

        test('rejects invalid ORDER BY and LIMIT/OFFSET on set operations', () => {
            const binder = new Binder(catalog);

            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY x;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY 0;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY 2;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY -1;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a AS c1 FROM t1 UNION SELECT x FROM t2 ORDER BY a;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a, a FROM t1 UNION SELECT x, x FROM t2 ORDER BY a;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY t1.a;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY a + 1;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 LIMIT -1;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 OFFSET -1;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 LIMIT true;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 LIMIT a;'))).toThrow(ValidationError);
        });

        test('LogicalPlanner and Optimizer wrap LogicalSetOperation with Sort and Limit', () => {
            const binder = new Binder(catalog);
            const planner = new LogicalPlanner();
            const optimizer = new Optimizer(catalog);

            const bound = binder.bind(parseSql('SELECT a FROM t1 UNION SELECT x FROM t2 ORDER BY 1 DESC LIMIT 2 OFFSET 1;'));
            const logical = planner.plan(bound);
            expect(logical.type).toBe('LogicalLimit');
            expect(logical.children[0].type).toBe('LogicalSort');
            expect(logical.children[0].children[0].type).toBe('LogicalSetOperation');

            const physical = optimizer.optimize(logical);
            expect(physical.type).toBe('PhysicalLimit');
            expect(physical.children[0].type).toBe('PhysicalSort');
            expect(physical.children[0].children[0].type).toBe('PhysicalSetOperation');
        });
    });

    describe('Execution semantics', () => {
        let tempDir;
        let executeSql;
        let shutdown;
        let session;

        async function query(sql) {
            const ast = parseSql(sql);
            const raw = await executeSql(ast, session);
            const jsonStr = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
            return JSON.parse(jsonStr);
        }

        beforeAll(async () => {
            tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-setop-exec-'));
            process.env.DATA_DIR = tempDir;
            const execMod = await import('../execution-engine/index.js');
            executeSql = execMod.default;
            shutdown = execMod.shutdown;
            session = { transaction: null, searchPath: ['public'] };

            await query('CREATE TABLE s1 (id INTEGER PRIMARY KEY, score INTEGER, label TEXT);');
            await query('CREATE TABLE s2 (id INTEGER PRIMARY KEY, score INTEGER, label TEXT);');
            await query("INSERT INTO s1 VALUES (1, 30, 'b'), (2, 10, 'a'), (3, 30, 'a'), (4, NULL, 'z');");
            await query("INSERT INTO s2 VALUES (10, 20, 'c'), (11, 5, 'd'), (12, 30, 'b');");
        });

        afterAll(async () => {
            if (shutdown) {
                await shutdown();
            }
            if (tempDir && fs.existsSync(tempDir)) {
                fs.rmSync(tempDir, { recursive: true, force: true });
            }
        });

        test('ORDER BY sorts the combined set operation result, not just the right operand', async () => {
            const res = await query('SELECT id FROM s1 WHERE id = 2 UNION ALL SELECT id FROM s2 WHERE id = 11 UNION ALL SELECT id FROM s1 WHERE id = 1 ORDER BY 1 ASC;');
            expect(res.rows).toEqual([[1], [2], [11]]);

            const desc = await query('SELECT id FROM s1 WHERE id <= 2 UNION SELECT id FROM s2 WHERE id = 10 ORDER BY id DESC;');
            expect(desc.rows).toEqual([[10], [2], [1]]);
        });

        test('UNION ALL with multi-column ORDER BY, LIMIT, and OFFSET', async () => {
            const res = await query('SELECT score, label FROM s1 WHERE score IS NOT NULL UNION ALL SELECT score, label FROM s2 ORDER BY score DESC, label ASC LIMIT 3 OFFSET 1;');
            expect(res.rows).toEqual([
                [30, 'b'],
                [30, 'b'],
                [20, 'c']
            ]);
        });

        test('INTERSECT and EXCEPT with ORDER BY, LIMIT, OFFSET', async () => {
            const inter = await query('SELECT score, label FROM s1 INTERSECT SELECT score, label FROM s2 ORDER BY 1 DESC LIMIT 1;');
            expect(inter.rows).toEqual([[30, 'b']]);

            const exc = await query('SELECT score, label FROM s1 WHERE score IS NOT NULL EXCEPT SELECT score, label FROM s2 ORDER BY score DESC, label ASC LIMIT 1 OFFSET 1;');
            expect(exc.rows).toEqual([[10, 'a']]);
        });

        test('NULL ordering in set operations matches PostgreSQL (ASC NULLS LAST, DESC NULLS FIRST)', async () => {
            const asc = await query('SELECT score FROM s1 UNION SELECT score FROM s2 ORDER BY score ASC;');
            expect(asc.rows).toEqual([[5], [10], [20], [30], [null]]);

            const desc = await query('SELECT score FROM s1 UNION SELECT score FROM s2 ORDER BY score DESC;');
            expect(desc.rows).toEqual([[null], [30], [20], [10], [5]]);
        });

        test('parenthesized per-branch ORDER BY / LIMIT with outer ORDER BY / LIMIT', async () => {
            const res = await query('(SELECT id FROM s1 ORDER BY id DESC LIMIT 2) UNION ALL (SELECT id FROM s2 ORDER BY id ASC LIMIT 2) ORDER BY 1 ASC LIMIT 3 OFFSET 1;');
            expect(res.rows).toEqual([[4], [10], [11]]);
        });

        test('parenthesized set operation with outer ORDER BY / LIMIT and nested modifier chaining', async () => {
            const res = await query('(SELECT 3 AS v UNION SELECT 1 UNION SELECT 2) ORDER BY v DESC LIMIT 2;');
            expect(res.rows).toEqual([[3], [2]]);

            const nested = await query('(SELECT 3 AS v UNION SELECT 1 UNION SELECT 2 ORDER BY v DESC LIMIT 2) ORDER BY v ASC LIMIT 1;');
            expect(nested.rows).toEqual([[2]]);

            const nestedInUnion = await query('((SELECT 3 AS v UNION SELECT 1) ORDER BY v ASC LIMIT 1) UNION ALL SELECT 2 ORDER BY 1 DESC;');
            expect(nestedInUnion.rows).toEqual([[2], [1]]);
        });

        test('subquery containing set operation with ORDER BY and LIMIT', async () => {
            const res = await query('SELECT id FROM s1 WHERE id IN (SELECT id FROM s1 UNION SELECT id FROM s2 ORDER BY id DESC LIMIT 2) ORDER BY id ASC;');
            // Top 2 ids across s1 U s2 are 12, 11 -> none in s1
            expect(res.rows).toEqual([]);

            const res2 = await query('SELECT a.id FROM s2 a WHERE a.id IN (SELECT id FROM s1 UNION SELECT id FROM s2 ORDER BY id DESC LIMIT 2) ORDER BY a.id ASC;');
            expect(res2.rows).toEqual([[11], [12]]);
        });

        test('runtime negative or non-integer LIMIT expression throws ValidationError', async () => {
            await expect(query('SELECT 1 UNION SELECT 2 LIMIT 1 - 3;')).rejects.toThrow(/negative/i);
            await expect(query('SELECT 1 UNION SELECT 2 LIMIT 1.5;')).rejects.toThrow(/integer/i);
        });
    });
});
