import fs from 'fs';
import os from 'os';
import path from 'path';

describe('Execution Engine Schema Integration Tests (Phase 5)', () => {
    let tempDir;
    let parseSql;
    let executeSql;
    let shutdown;
    let session;

    /**
     * Parse and execute a SQL statement in-process and parse the JSON response.
     * @param {string} sql - SQL statement to execute
     * @param {Object} [sess=session] - Session object
     * @returns {Promise<Object>} Parsed JSON response
     */
    async function query(sql, sess = session) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, sess);
        const jsonStr = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
        return JSON.parse(jsonStr);
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-phase5-'));
        process.env.DATA_DIR = tempDir;

        const parserMod = await import('../parser/index.js');
        parseSql = parserMod.default;

        const execMod = await import('../execution-engine/index.js');
        executeSql = execMod.default;
        shutdown = execMod.shutdown;

        session = { transaction: null, searchPath: ['public'], trackFailedTransaction: true };
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    test('5.1 CREATE SCHEMA -> CREATE TABLE -> INSERT -> SELECT -> UPDATE -> DELETE -> DROP SCHEMA CASCADE', async () => {
        // CREATE SCHEMA and IF NOT EXISTS
        expect((await query('CREATE SCHEMA analytics;')).status).toBe('ok');
        expect((await query('CREATE SCHEMA IF NOT EXISTS analytics;')).status).toBe('ok');
        await expect(query('CREATE SCHEMA analytics;')).rejects.toThrow(/already exists/i);
        await expect(query('CREATE SCHEMA rel_custom;')).rejects.toThrow(/reserved prefix/i);

        // CREATE TABLE in schema, INSERT, SELECT, UPDATE, DELETE
        await query('CREATE TABLE analytics.events (id INTEGER PRIMARY KEY, kind TEXT, score INTEGER);');
        await query('CREATE INDEX idx_events_kind ON analytics.events (kind);');

        await query("INSERT INTO analytics.events VALUES (1, 'click', 10), (2, 'view', 20);");

        let res = await query('SELECT id, kind, score FROM analytics.events ORDER BY id;');
        expect(res.rows).toEqual([
            [1, 'click', 10],
            [2, 'view', 20]
        ]);

        // Index scan on schema-qualified table
        res = await query("SELECT id, score FROM analytics.events WHERE kind = 'click';");
        expect(res.rows).toEqual([[1, 10]]);

        // UPDATE and DELETE on schema-qualified table
        await query("UPDATE analytics.events SET score = 99 WHERE kind = 'click';");
        res = await query('SELECT score FROM analytics.events WHERE id = 1;');
        expect(res.rows).toEqual([[99]]);

        await query('DELETE FROM analytics.events WHERE id = 2;');
        res = await query('SELECT id FROM analytics.events;');
        expect(res.rows).toEqual([[1]]);

        // RESTRICT fails on non-empty schema
        await expect(query('DROP SCHEMA analytics;')).rejects.toThrow(/not empty/i);
        await expect(query('DROP SCHEMA analytics RESTRICT;')).rejects.toThrow(/not empty/i);

        // CASCADE drops schema, tables, indexes, and LSM keys
        expect((await query('DROP SCHEMA analytics CASCADE;')).status).toBe('ok');
        await expect(query('SELECT * FROM analytics.events;')).rejects.toThrow(/doesn't exist/i);

        // Recreate schema & table with same name — old rows must be gone
        await query('CREATE SCHEMA analytics;');
        await query('CREATE TABLE analytics.events (id INTEGER PRIMARY KEY, kind TEXT, score INTEGER);');
        res = await query('SELECT * FROM analytics.events;');
        expect(res.rows).toEqual([]);

        // Clean up
        await query('DROP SCHEMA analytics CASCADE;');
        expect((await query('DROP SCHEMA IF EXISTS analytics;')).status).toBe('ok');
        await expect(query('DROP SCHEMA analytics;')).rejects.toThrow(/doesn't exist/i);
    });

    test('5.3 SET search_path and SHOW search_path change table resolution', async () => {
        await query('CREATE SCHEMA s_alpha;');
        await query('CREATE SCHEMA s_beta;');

        let res = await query('SHOW search_path;');
        expect(res.column_names).toEqual(['search_path']);
        expect(res.rows).toEqual([['public']]);

        // Non-existent schema in SET search_path should fail
        await expect(query('SET search_path TO no_such_schema;')).rejects.toThrow(/doesn't exist/i);

        // Set search_path to s_alpha, public
        await query('SET search_path TO s_alpha, public;');
        res = await query('SHOW search_path;');
        expect(res.rows).toEqual([['s_alpha, public']]);

        // Unqualified CREATE TABLE goes into first writable schema in search_path (s_alpha)
        await query('CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);');
        await query("INSERT INTO items VALUES (1, 'alpha-item');");

        // Create same-named table in public explicitly
        await query('CREATE TABLE public.items (id INTEGER PRIMARY KEY, label TEXT);');
        await query("INSERT INTO public.items VALUES (1, 'public-item');");

        // Unqualified SELECT resolves to s_alpha.items
        res = await query('SELECT label FROM items;');
        expect(res.rows).toEqual([['alpha-item']]);

        // Explicit public.items still resolves to public
        res = await query('SELECT label FROM public.items;');
        expect(res.rows).toEqual([['public-item']]);

        // Switch search_path to DEFAULT (['public'])
        await query('SET search_path TO DEFAULT;');
        res = await query('SHOW search_path;');
        expect(res.rows).toEqual([['public']]);

        res = await query('SELECT label FROM items;');
        expect(res.rows).toEqual([['public-item']]);

        // Clean up
        await query('DROP TABLE public.items;');
        await query('DROP SCHEMA s_alpha CASCADE;');
        await query('DROP SCHEMA s_beta CASCADE;');
    });

    test('5.2 Cross-schema JOINs (distinct and duplicate table names)', async () => {
        await query('CREATE SCHEMA crm;');
        await query('CREATE SCHEMA billing;');

        await query('CREATE TABLE crm.accounts (id INTEGER PRIMARY KEY, name TEXT);');
        await query('CREATE TABLE billing.invoices (id INTEGER PRIMARY KEY, account_id INTEGER, amount INTEGER);');
        await query("INSERT INTO crm.accounts VALUES (1, 'Acme'), (2, 'Globex');");
        await query('INSERT INTO billing.invoices VALUES (10, 1, 500), (11, 2, 750);');

        // Cross-schema JOIN with distinct table names
        let res = await query(
            'SELECT a.name, i.amount FROM crm.accounts a JOIN billing.invoices i ON a.id = i.account_id ORDER BY i.id;'
        );
        expect(res.rows).toEqual([
            ['Acme', 500],
            ['Globex', 750]
        ]);

        // Cross-schema JOIN with identical table names and NO aliases
        await query('CREATE TABLE crm.notes (id INTEGER PRIMARY KEY, msg TEXT);');
        await query('CREATE TABLE billing.notes (id INTEGER PRIMARY KEY, msg TEXT);');
        await query("INSERT INTO crm.notes VALUES (1, 'crm-note');");
        await query("INSERT INTO billing.notes VALUES (1, 'billing-note');");

        res = await query(
            'SELECT crm.notes.msg, billing.notes.msg FROM crm.notes JOIN billing.notes ON crm.notes.id = billing.notes.id;'
        );
        expect(res.rows).toEqual([['crm-note', 'billing-note']]);

        await query('DROP SCHEMA crm CASCADE;');
        await query('DROP SCHEMA billing CASCADE;');
    });

    test('5.2 Duplicate table names, secondary indexes, and transactions across schemas', async () => {
        await query('CREATE SCHEMA tenant_a;');
        await query('CREATE SCHEMA tenant_b;');

        await query('CREATE TABLE tenant_a.users (id INTEGER PRIMARY KEY, email TEXT);');
        await query('CREATE TABLE tenant_b.users (id INTEGER PRIMARY KEY, email TEXT);');

        await query('CREATE UNIQUE INDEX idx_a_email ON tenant_a.users (email);');
        await query('CREATE UNIQUE INDEX idx_b_email ON tenant_b.users (email);');

        // Same PK and same email allowed across different schemas
        await query("INSERT INTO tenant_a.users VALUES (1, 'shared@example.com');");
        await query("INSERT INTO tenant_b.users VALUES (1, 'shared@example.com');");

        // Duplicate email within same schema is rejected
        await expect(
            query("INSERT INTO tenant_a.users VALUES (2, 'shared@example.com');")
        ).rejects.toThrow(/unique constraint/i);

        // Transactional INSERT / UPDATE / DELETE across two schemas
        await query('BEGIN;');
        await query("INSERT INTO tenant_a.users VALUES (2, 'a2@example.com');");
        await query("UPDATE tenant_b.users SET email = 'b1@example.com' WHERE id = 1;");
        await query('COMMIT;');

        let res = await query('SELECT id, email FROM tenant_a.users ORDER BY id;');
        expect(res.rows).toEqual([
            [1, 'shared@example.com'],
            [2, 'a2@example.com']
        ]);

        res = await query('SELECT id, email FROM tenant_b.users ORDER BY id;');
        expect(res.rows).toEqual([[1, 'b1@example.com']]);

        // Transactional DELETE
        await query('BEGIN;');
        await query('DELETE FROM tenant_a.users WHERE id = 1;');
        await query('COMMIT;');

        res = await query('SELECT id FROM tenant_a.users;');
        expect(res.rows).toEqual([[2]]);

        // Drop single table with index
        await query('DROP TABLE tenant_a.users;');
        await expect(query('SELECT * FROM tenant_a.users;')).rejects.toThrow(/doesn't exist/i);

        // tenant_b.users unaffected
        res = await query('SELECT id, email FROM tenant_b.users;');
        expect(res.rows).toEqual([[1, 'b1@example.com']]);

        await query('DROP SCHEMA tenant_a CASCADE;');
        await query('DROP SCHEMA tenant_b CASCADE;');
    });

    test('5.4 SHOW, DESCRIBE, ANALYZE, and STATS with schema qualifiers and search_path', async () => {
        await query('CREATE SCHEMA reporting;');
        await query('CREATE TABLE reporting.metrics (id INTEGER PRIMARY KEY, val INTEGER);');
        await query('CREATE INDEX idx_metrics_val ON reporting.metrics (val);');
        await query('INSERT INTO reporting.metrics VALUES (1, 100), (2, 200), (3, 300);');

        // SHOW TABLES includes schema_name
        const tablesRes = await query('SHOW TABLES;');
        expect(tablesRes.column_names).toEqual(['schema_name', 'table_name']);
        expect(tablesRes.rows).toContainEqual(['reporting', 'metrics']);

        // Schema-qualified introspection
        const colsRes = await query('SHOW COLUMNS FROM reporting.metrics;');
        expect(colsRes.rows.map(r => r[1])).toEqual(['id', 'val']);

        const idxRes = await query('SHOW INDEXES FROM reporting.metrics;');
        expect(idxRes.rows.map(r => r[0])).toEqual(['idx_metrics_val']);

        const consRes = await query('SHOW CONSTRAINTS FROM reporting.metrics;');
        expect(consRes.rows.length).toBeGreaterThan(0);

        const descRes = await query('DESCRIBE reporting.metrics;');
        expect(descRes.rows.length).toBeGreaterThan(0);

        // ANALYZE and STATS with schema qualifier
        await query('ANALYZE reporting.metrics;');
        const tableStats = await query('SHOW TABLE STATS reporting.metrics;');
        expect(tableStats.rows).toEqual([[3]]);

        const colStats = await query('SHOW COLUMN STATS reporting.metrics;');
        expect(colStats.rows.length).toBe(2);
        expect(colStats.rows.map(r => r[0])).toEqual(['id', 'val']);

        // Unqualified via search_path
        await query('SET search_path TO reporting, public;');
        const descViaPath = await query('DESCRIBE metrics;');
        expect(descViaPath.rows).toEqual(descRes.rows);

        const statsViaPath = await query('SHOW TABLE STATS metrics;');
        expect(statsViaPath.rows).toEqual([[3]]);

        await query('SET search_path TO DEFAULT;');
        await query('DROP SCHEMA reporting CASCADE;');
    });

    test('5.5 Cross-schema ROLLBACK, EXPLAIN stats, and transactional DDL guards', async () => {
        await query('CREATE SCHEMA tx_s1;');
        await query('CREATE SCHEMA tx_s2;');
        await query('CREATE TABLE tx_s1.items (id INTEGER PRIMARY KEY, val INTEGER);');
        await query('CREATE TABLE tx_s2.items (id INTEGER PRIMARY KEY, val INTEGER);');
        await query('CREATE INDEX idx_tx_s1_val ON tx_s1.items (val);');

        // Seed rows and ANALYZE for EXPLAIN
        await query('INSERT INTO tx_s1.items VALUES (1, 10), (2, 20), (3, 30);');
        await query('ANALYZE tx_s1.items;');
        const explainRes = await query('EXPLAIN SELECT * FROM tx_s1.items WHERE val = 20;');
        expect(explainRes.rows.length).toBeGreaterThan(0);

        // Transaction ROLLBACK across schemas discards writes, pkSets, and uncommitted index DDL
        await query('BEGIN TRANSACTION;');
        await query('INSERT INTO tx_s1.items VALUES (4, 40);');
        await query('INSERT INTO tx_s2.items VALUES (1, 100);');
        await query('CREATE INDEX idx_tx_tmp ON tx_s1.items (id);');
        await query('DROP INDEX tx_s1.idx_tx_s1_val;');
        await query('ROLLBACK TRANSACTION;');

        // Rolled-back CREATE INDEX and DROP INDEX must leave committed indexes untouched
        const idxsAfterRollback = await query('SHOW INDEXES FROM tx_s1.items;');
        const idxNamesAfterRollback = idxsAfterRollback.rows.map(r => r[0]);
        expect(idxNamesAfterRollback).toContain('idx_tx_s1_val');
        expect(idxNamesAfterRollback).not.toContain('idx_tx_tmp');

        // Verify genuinely non-transactional commands (e.g. CHECKPOINT) still reject inside transactions (25001) and abort tx (25P02)
        await query('BEGIN TRANSACTION;');
        await expect(query('CHECKPOINT;')).rejects.toThrow(/inside a transaction/);
        await expect(query('SELECT 1;')).rejects.toThrow(/current transaction is aborted/);
        await query('ROLLBACK TRANSACTION;');

        const s1AfterRollback = await query('SELECT id FROM tx_s1.items ORDER BY id;');
        expect(s1AfterRollback.rows).toEqual([[1], [2], [3]]);
        const s2AfterRollback = await query('SELECT id FROM tx_s2.items;');
        expect(s2AfterRollback.rows).toEqual([]);

        // Re-inserting PK=4 after rollback must succeed (pkSets cleared)
        await query('INSERT INTO tx_s1.items VALUES (4, 40);');
        const s1Final = await query('SELECT id FROM tx_s1.items ORDER BY id;');
        expect(s1Final.rows).toEqual([[1], [2], [3], [4]]);

        // System schema protections
        await expect(query('SET search_path TO rel_catalog;')).rejects.toThrow(/system schema/);

        await query('DROP SCHEMA tx_s1 CASCADE;');
        await query('DROP SCHEMA tx_s2 CASCADE;');
    });

    test('5.6 QueryProxy never swallows SET search_path errors while allowing driver negotiation SET', async () => {
        const { QueryProxy } = await import('../networking/pgwire/QueryProxy.js');
        const execProxy = (sql, sess = { searchPath: ['public'] }) => new Promise((resolve, reject) => {
            QueryProxy.execute(sql, sess, (err, res) => (err ? reject(err) : resolve(res)));
        });

        // Known driver-negotiation SET is accepted
        const driverSet = await execProxy('SET extra_float_digits = 3;');
        expect(driverSet).toEqual({ status: 'ok', command: 'SET' });

        // Unknown/unsupported SET search_path syntax must throw rather than silently returning ok
        await expect(execProxy('SET search_path TO ;')).rejects.toThrow();
    });
});
