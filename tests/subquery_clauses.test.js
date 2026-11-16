import fs from 'fs';
import os from 'os';
import path from 'path';
import { GucRegistry } from '../execution-engine/GucRegistry.js';

describe('Subquery Execution Across All Clauses (#104)', () => {
    let tempDir;
    let parseSql;
    let executeSql;
    let shutdown;
    let session;

    /**
     * Parse and execute a SQL statement in-process and return the parsed JSON response.
     * @param {string} sql - SQL statement to execute.
     * @param {Object} [sess=session] - Session state.
     * @returns {Promise<Object>} Parsed JSON response.
     */
    async function query(sql, sess = session) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, sess);
        const jsonStr = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
        return JSON.parse(jsonStr);
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-issue104-'));
        process.env.DATA_DIR = tempDir;

        const parserMod = await import('../parser/index.js');
        parseSql = parserMod.default;

        const execMod = await import('../execution-engine/index.js');
        executeSql = execMod.default;
        shutdown = execMod.shutdown;

        session = { transaction: null, searchPath: ['public'], gucs: new GucRegistry() };
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('GROUP BY with subqueries', () => {
        beforeAll(async () => {
            await query('DROP TABLE IF EXISTS gb_emp;');
            await query('DROP TABLE IF EXISTS gb_dept;');
            await query('DROP TABLE IF EXISTS gb_cfg;');
            await query('CREATE TABLE gb_dept (id INTEGER PRIMARY KEY, name TEXT);');
            await query('CREATE TABLE gb_emp (id INTEGER PRIMARY KEY, dept_id INTEGER, salary INTEGER);');
            await query('CREATE TABLE gb_cfg (k TEXT PRIMARY KEY, divisor INTEGER);');

            await query("INSERT INTO gb_dept VALUES (1, 'eng'), (2, 'sales');");
            await query('INSERT INTO gb_emp VALUES (1, 1, 100), (2, 1, 200), (3, 2, 150), (4, 2, 250), (5, 2, 300);');
            await query("INSERT INTO gb_cfg VALUES ('bucket', 100);");
        });

        test('uncorrelated scalar subquery in GROUP BY', async () => {
            const res = await query(
                'SELECT (SELECT divisor FROM gb_cfg) AS d, COUNT(*) AS cnt FROM gb_emp GROUP BY (SELECT divisor FROM gb_cfg);'
            );
            expect(res.rows).toEqual([[100, 5]]);
        });

        test('uncorrelated scalar subquery inside GROUP BY expression', async () => {
            const res = await query(
                "SELECT salary / (SELECT divisor FROM gb_cfg WHERE k = 'bucket') AS bucket, COUNT(*) FROM gb_emp GROUP BY salary / (SELECT divisor FROM gb_cfg WHERE k = 'bucket') ORDER BY bucket;"
            );
            expect(res.rows).toEqual([
                [1, 2],
                [2, 2],
                [3, 1]
            ]);
        });

        test('correlated scalar subquery in GROUP BY', async () => {
            const res = await query(
                'SELECT (SELECT d.name FROM gb_dept d WHERE d.id = e.dept_id) AS dept_name, COUNT(*) AS cnt FROM gb_emp e GROUP BY (SELECT d.name FROM gb_dept d WHERE d.id = e.dept_id) ORDER BY cnt;'
            );
            expect(res.rows).toEqual([
                ['eng', 2],
                ['sales', 3]
            ]);
        });
    });

    describe('HAVING with subqueries', () => {
        beforeAll(async () => {
            await query('DROP TABLE IF EXISTS hv_sales;');
            await query('DROP TABLE IF EXISTS hv_targets;');
            await query('DROP TABLE IF EXISTS hv_empty;');
            await query('CREATE TABLE hv_sales (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER);');
            await query('CREATE TABLE hv_targets (region TEXT PRIMARY KEY, min_total INTEGER, active BOOLEAN);');
            await query('CREATE TABLE hv_empty (id INTEGER PRIMARY KEY, v INTEGER);');

            await query("INSERT INTO hv_sales VALUES (1, 'north', 50), (2, 'north', 60), (3, 'south', 30), (4, 'east', 200);");
            await query("INSERT INTO hv_targets VALUES ('north', 100, true), ('south', 50, true), ('east', 150, false);");
        });

        test('uncorrelated scalar subquery in HAVING', async () => {
            const res = await query(
                'SELECT region, SUM(amount) AS total FROM hv_sales GROUP BY region HAVING SUM(amount) > (SELECT AVG(min_total) FROM hv_targets) ORDER BY region;'
            );
            expect(res.rows).toEqual([
                ['east', '200'],
                ['north', '110']
            ]);
        });

        test('IN, ANY, ALL, and EXISTS subqueries in HAVING', async () => {
            const inRes = await query(
                'SELECT region, COUNT(*) FROM hv_sales GROUP BY region HAVING region IN (SELECT region FROM hv_targets WHERE active = true) ORDER BY region;'
            );
            expect(inRes.rows).toEqual([
                ['north', 2],
                ['south', 1]
            ]);

            const anyRes = await query(
                'SELECT region, SUM(amount) FROM hv_sales GROUP BY region HAVING SUM(amount) > ANY (SELECT min_total FROM hv_targets) ORDER BY region;'
            );
            expect(anyRes.rows).toEqual([
                ['east', '200'],
                ['north', '110']
            ]);

            const allRes = await query(
                'SELECT region, SUM(amount) FROM hv_sales GROUP BY region HAVING SUM(amount) > ALL (SELECT min_total FROM hv_targets) ORDER BY region;'
            );
            expect(allRes.rows).toEqual([['east', '200']]);

            const existsRes = await query(
                'SELECT region, COUNT(*) FROM hv_sales GROUP BY region HAVING EXISTS (SELECT 1 FROM hv_targets WHERE active = false) ORDER BY region;'
            );
            expect(existsRes.rows).toEqual([
                ['east', 1],
                ['north', 2],
                ['south', 1]
            ]);
        });

        test('correlated scalar and EXISTS subqueries in HAVING referencing GROUP BY column', async () => {
            const scalarRes = await query(
                'SELECT s.region, SUM(s.amount) FROM hv_sales s GROUP BY s.region HAVING SUM(s.amount) >= (SELECT t.min_total FROM hv_targets t WHERE t.region = s.region) ORDER BY s.region;'
            );
            expect(scalarRes.rows).toEqual([
                ['east', '200'],
                ['north', '110']
            ]);

            const existsRes = await query(
                'SELECT s.region, COUNT(*) FROM hv_sales s GROUP BY s.region HAVING EXISTS (SELECT 1 FROM hv_targets t WHERE t.region = s.region AND t.active = true) ORDER BY s.region;'
            );
            expect(existsRes.rows).toEqual([
                ['north', 2],
                ['south', 1]
            ]);
        });

        test('HAVING with IS NULL / IS NOT NULL over scalar subquery', async () => {
            const res = await query(
                'SELECT s.region FROM hv_sales s GROUP BY s.region HAVING (SELECT t.min_total FROM hv_targets t WHERE t.region = s.region AND t.active = true) IS NOT NULL ORDER BY s.region;'
            );
            expect(res.rows).toEqual([
                ['north'],
                ['south']
            ]);
        });

        test('rejects correlated subquery in HAVING referencing ungrouped outer column', async () => {
            await expect(
                query('SELECT s.region, COUNT(*) FROM hv_sales s GROUP BY s.region HAVING EXISTS (SELECT 1 FROM hv_targets t WHERE t.min_total = s.amount);')
            ).rejects.toThrow(/GROUP BY/i);
        });

        test('implicit aggregate on empty table with HAVING subquery', async () => {
            const res = await query(
                'SELECT COUNT(*) FROM hv_empty HAVING COUNT(*) = (SELECT 0);'
            );
            expect(res.rows).toEqual([[0]]);

            const resFiltered = await query(
                'SELECT COUNT(*) FROM hv_empty HAVING EXISTS (SELECT 1 FROM hv_targets);'
            );
            expect(resFiltered.rows).toEqual([[0]]);
        });

        test('correlated subquery containing its own GROUP BY and HAVING subquery', async () => {
            const res = await query(
                'SELECT t.region FROM hv_targets t WHERE EXISTS (SELECT 1 FROM hv_sales s WHERE s.region = t.region GROUP BY s.region HAVING SUM(s.amount) > (SELECT 100)) ORDER BY t.region;'
            );
            expect(res.rows).toEqual([
                ['east'],
                ['north']
            ]);
        });
    });

    describe('JOIN ON with subqueries', () => {
        beforeAll(async () => {
            await query('DROP TABLE IF EXISTS j_orders;');
            await query('DROP TABLE IF EXISTS j_customers;');
            await query('DROP TABLE IF EXISTS j_vip;');
            await query('CREATE TABLE j_customers (id INTEGER PRIMARY KEY, name TEXT);');
            await query('CREATE TABLE j_orders (id INTEGER PRIMARY KEY, cust_id INTEGER, total INTEGER);');
            await query('CREATE TABLE j_vip (cust_id INTEGER PRIMARY KEY, bonus INTEGER);');

            await query("INSERT INTO j_customers VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie');");
            await query('INSERT INTO j_orders VALUES (10, 1, 50), (11, 1, 200), (12, 2, 120), (13, 3, 30);');
            await query('INSERT INTO j_vip VALUES (1, 10), (3, 5);');
        });

        test('INNER JOIN ON with uncorrelated scalar subquery', async () => {
            const res = await query(
                'SELECT c.name, o.id, o.total FROM j_customers c JOIN j_orders o ON c.id = o.cust_id AND o.total > (SELECT AVG(total) FROM j_orders) ORDER BY o.id;'
            );
            expect(res.rows).toEqual([
                ['Alice', 11, 200],
                ['Bob', 12, 120]
            ]);
        });

        test('INNER JOIN ON with IN and EXISTS correlated to joined tables', async () => {
            const inRes = await query(
                'SELECT c.name, o.id FROM j_customers c JOIN j_orders o ON c.id = o.cust_id AND c.id IN (SELECT cust_id FROM j_vip) ORDER BY o.id;'
            );
            expect(inRes.rows).toEqual([
                ['Alice', 10],
                ['Alice', 11],
                ['Charlie', 13]
            ]);

            const existsRes = await query(
                'SELECT c.name, o.id FROM j_customers c JOIN j_orders o ON c.id = o.cust_id AND EXISTS (SELECT 1 FROM j_vip v WHERE v.cust_id = c.id AND o.total >= v.bonus * 6) ORDER BY o.id;'
            );
            expect(existsRes.rows).toEqual([
                ['Alice', 11],
                ['Charlie', 13]
            ]);
        });

        test('LEFT JOIN and RIGHT JOIN with subquery in ON preserve unmatched rows', async () => {
            const leftRes = await query(
                'SELECT c.id, o.id FROM j_customers c LEFT JOIN j_orders o ON c.id = o.cust_id AND o.total > (SELECT 150) ORDER BY c.id;'
            );
            expect(leftRes.rows).toEqual([
                [1, 11],
                [2, null],
                [3, null]
            ]);

            const rightRes = await query(
                'SELECT c.id, o.id FROM j_customers c RIGHT JOIN j_orders o ON c.id = o.cust_id AND c.id IN (SELECT cust_id FROM j_vip) ORDER BY o.id;'
            );
            expect(rightRes.rows).toEqual([
                [1, 10],
                [1, 11],
                [null, 12],
                [3, 13]
            ]);
        });

        test('3-way JOIN with subquery in ON', async () => {
            const res = await query(
                'SELECT c.name, o.id, v.bonus FROM j_customers c JOIN j_orders o ON c.id = o.cust_id AND o.total >= (SELECT 100) JOIN j_vip v ON c.id = v.cust_id ORDER BY o.id;'
            );
            expect(res.rows).toEqual([
                ['Alice', 11, 10]
            ]);
        });

        test('JOIN ON inside a correlated subquery referencing outer table', async () => {
            const res = await query(
                'SELECT v.cust_id FROM j_vip v WHERE EXISTS (SELECT 1 FROM j_customers c JOIN j_orders o ON c.id = o.cust_id AND c.id = v.cust_id AND o.total > (SELECT 100)) ORDER BY v.cust_id;'
            );
            expect(res.rows).toEqual([[1]]);
        });
    });

    describe('UPDATE ... SET and DELETE with subqueries and session forwarding', () => {
        beforeEach(async () => {
            await query('DROP TABLE IF EXISTS u_items;');
            await query('DROP TABLE IF EXISTS u_prices;');
            await query('CREATE TABLE u_items (id INTEGER PRIMARY KEY, val INTEGER, note TEXT);');
            await query('CREATE TABLE u_prices (item_id INTEGER PRIMARY KEY, price INTEGER);');

            await query("INSERT INTO u_items VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c');");
            await query('INSERT INTO u_prices VALUES (1, 100), (2, 200);');
        });

        test('UPDATE SET with uncorrelated scalar subquery', async () => {
            await query('UPDATE u_items SET val = (SELECT MAX(price) FROM u_prices) WHERE id = 1;');
            const res = await query('SELECT id, val FROM u_items ORDER BY id;');
            expect(res.rows).toEqual([
                [1, 200],
                [2, 20],
                [3, 30]
            ]);
        });

        test('UPDATE SET with correlated scalar subquery (including 0-row NULL result)', async () => {
            await query('UPDATE u_items SET val = (SELECT p.price FROM u_prices p WHERE p.item_id = u_items.id);');
            const res = await query('SELECT id, val FROM u_items ORDER BY id;');
            expect(res.rows).toEqual([
                [1, 100],
                [2, 200],
                [3, null]
            ]);
        });

        test('UPDATE SET with subquery inside expression and WHERE subquery', async () => {
            await query(
                'UPDATE u_items SET val = val + (SELECT MIN(price) FROM u_prices) WHERE id IN (SELECT item_id FROM u_prices);'
            );
            const res = await query('SELECT id, val FROM u_items ORDER BY id;');
            expect(res.rows).toEqual([
                [1, 110],
                [2, 120],
                [3, 30]
            ]);
        });

        test('UPDATE SET scalar subquery returning more than one row throws ValidationError', async () => {
            await expect(
                query('UPDATE u_items SET val = (SELECT price FROM u_prices);')
            ).rejects.toThrow(/at most one row/i);
        });

        test('UPDATE SET and DELETE WHERE forward session to subqueries (GUCs and transactions)', async () => {
            const customSession = { transaction: null, searchPath: ['public'], gucs: new GucRegistry() };
            await query("SET application_name = '104-app';", customSession);

            await query("UPDATE u_items SET note = (SELECT current_setting('application_name')) WHERE id = 1;", customSession);
            let res = await query('SELECT note FROM u_items WHERE id = 1;', customSession);
            expect(res.rows).toEqual([['104-app']]);

            await query("DELETE FROM u_items WHERE note = (SELECT current_setting('application_name'));", customSession);
            res = await query('SELECT id FROM u_items ORDER BY id;', customSession);
            expect(res.rows).toEqual([[2], [3]]);

            // Explicit transaction with UPDATE SET subquery
            await query('BEGIN;', customSession);
            await query('UPDATE u_items SET val = (SELECT price FROM u_prices WHERE u_prices.item_id = u_items.id) WHERE id = 2;', customSession);
            await query('ROLLBACK;', customSession);
            res = await query('SELECT val FROM u_items WHERE id = 2;', customSession);
            expect(res.rows).toEqual([[20]]);

            await query('BEGIN;', customSession);
            await query('UPDATE u_items SET val = (SELECT price FROM u_prices WHERE u_prices.item_id = u_items.id) WHERE id = 2;', customSession);
            await query('COMMIT;', customSession);
            res = await query('SELECT val FROM u_items WHERE id = 2;', customSession);
            expect(res.rows).toEqual([[200]]);
        });

        test('uncorrelated aggregate subquery over same table shadows outer table row', async () => {
            await query('DROP TABLE IF EXISTS same_t1;');
            await query('CREATE TABLE same_t1 (a INTEGER, b INTEGER, c INTEGER, d INTEGER, e INTEGER);');
            await query('INSERT INTO same_t1(e, c, b, d, a) VALUES (103, 102, 100, 101, 104);');
            await query('INSERT INTO same_t1(a, c, d, e, b) VALUES (107, 106, 108, 109, 105);');

            const res = await query(
                'SELECT CASE WHEN c>(SELECT avg(c) FROM same_t1) THEN a*2 ELSE b*10 END AS v FROM same_t1 ORDER BY v;'
            );
            expect(res.rows).toEqual([
                [214],
                [1000]
            ]);

            await query('UPDATE same_t1 SET b = (SELECT MAX(b) FROM same_t1) WHERE a = 104;');
            const updated = await query('SELECT a, b FROM same_t1 ORDER BY a;');
            expect(updated.rows).toEqual([
                [104, 105],
                [107, 105]
            ]);
        });
    });
});
