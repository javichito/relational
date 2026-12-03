import fs from 'fs';
import os from 'os';
import path from 'path';
import {
    Catalog,
    PG_CATALOG_OID,
    PUBLIC_SCHEMA_OID,
    INFORMATION_SCHEMA_OID,
    FIRST_NORMAL_OID,
    VIRTUAL_TABLE_OIDS,
    isSystemOid,
    streamVirtualTableRows
} from '../catalog/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { LogicalPlanner } from '../query-processor/planner/LogicalPlanner.js';
import { PredicatePushdown } from '../query-processor/optimizer/PredicatePushdown.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import { PhysicalVirtualScan } from '../query-processor/physical-plan/index.js';
import ValidationError from '../execution-engine/errors/ValidationError.js';

describe('Virtual System Tables (pg_catalog & information_schema)', () => {
    let tempDir;
    let parse;
    let executeSql;
    let shutdown;
    let session;

    /**
     * Parse and execute a SQL statement in-process and return the parsed JSON response.
     * @param {string} sql - SQL statement to execute
     * @param {Object} [sess=session] - Session object
     * @returns {Promise<Object>}
     */
    async function query(sql, sess = session) {
        const ast = parse(sql);
        const raw = await executeSql(ast, sess);
        const jsonStr = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
        return JSON.parse(jsonStr);
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-virtual-tables-'));
        process.env.DATA_DIR = tempDir;

        const parserMod = await import('../parser/index.js');
        parse = parserMod.default;

        const execMod = await import('../execution-engine/index.js');
        executeSql = execMod.default;
        shutdown = execMod.shutdown;

        session = { transaction: null, searchPath: ['public'] };

        // Seed user schemas, tables, and indexes for catalog introspection tests
        await query('CREATE SCHEMA analytics;');
        await query('CREATE TABLE public.users (id INTEGER PRIMARY KEY, email VARCHAR(120), active BOOLEAN);');
        await query('CREATE INDEX idx_users_email ON public.users (email);');
        await query('CREATE TABLE analytics.events (id INTEGER PRIMARY KEY, kind TEXT, payload TEXT);');
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('Catalog registration & OID invariants', () => {
        test('registers pg_catalog and information_schema as virtual without advancing nextOid or persisting to MANIFEST', async () => {
            const catDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-cat-virtual-'));
            const catalog = new Catalog(catDir);
            try {
                await catalog.open();

                const pgCatalog = catalog.getSchema('pg_catalog');
                const infoSchema = catalog.getSchema('information_schema');
                expect(pgCatalog.oid).toBe(PG_CATALOG_OID);
                expect(infoSchema.oid).toBe(INFORMATION_SCHEMA_OID);
                expect(pgCatalog.isVirtual).toBe(true);
                expect(infoSchema.isVirtual).toBe(true);
                expect(catalog.nextOid).toBe(FIRST_NORMAL_OID);

                // listSchemas() omits virtual schemas by default so SHOW TABLES stays clean
                expect(catalog.listSchemas()).toEqual(['public']);
                expect(catalog.listSchemas(true)).toEqual(
                    expect.arrayContaining(['public', 'pg_catalog', 'information_schema'])
                );

                for (const [qualifiedName, oid] of Object.entries(VIRTUAL_TABLE_OIDS)) {
                    const [schemaName, tableName] = qualifiedName.split('.');
                    const tbl = catalog.resolveTable(schemaName, tableName);
                    expect(tbl).not.toBeNull();
                    expect(tbl.isVirtual).toBe(true);
                    expect(tbl.oid).toBe(oid);
                    expect(isSystemOid(oid)).toBe(true);
                    expect(catalog.getObjectByOid(oid)).toEqual({ type: 'table', descriptor: tbl });
                }

                await catalog.compactManifest();
                const manifest = fs.readFileSync(path.join(catDir, 'MANIFEST'), 'utf8');
                expect(manifest).not.toContain('pg_catalog');
                expect(manifest).not.toContain('information_schema');
                expect(manifest).not.toContain('pg_class');
            } finally {
                await catalog.close();
                fs.rmSync(catDir, { recursive: true, force: true });
            }
        });
    });

    describe('pg_catalog & information_schema queries', () => {
        test('pg_catalog.pg_namespace lists all schemas with reserved and user OIDs', async () => {
            const res = await query(
                'SELECT oid, nspname, nspowner, nspacl FROM pg_catalog.pg_namespace ORDER BY oid;'
            );
            expect(res.column_names).toEqual(['oid', 'nspname', 'nspowner', 'nspacl']);
            const byName = new Map(res.rows.map(r => [r[1], r]));
            expect(byName.get('pg_catalog')[0]).toBe(PG_CATALOG_OID);
            expect(byName.get('public')[0]).toBe(PUBLIC_SCHEMA_OID);
            expect(byName.get('information_schema')[0]).toBe(INFORMATION_SCHEMA_OID);
            expect(byName.get('analytics')[0]).toBeGreaterThanOrEqual(FIRST_NORMAL_OID);
        });

        test('pg_catalog.pg_class and unqualified pg_class resolve tables and indexes', async () => {
            const res = await query(
                "SELECT relname, relkind, relnatts, relhasindex FROM pg_class WHERE relname IN ('users', 'idx_users_email', 'events') ORDER BY relname;"
            );
            expect(res.rows).toEqual([
                ['events', 'r', 3, false],
                ['idx_users_email', 'i', 1, false],
                ['users', 'r', 3, true]
            ]);
        });

        test('pg_catalog.pg_attribute exposes column metadata, types, and ordinal positions', async () => {
            const res = await query(
                `SELECT a.attnum, a.attname, a.atttypid, a.attnotnull
                 FROM pg_catalog.pg_attribute a
                 JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
                 JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
                 WHERE n.nspname = 'public' AND c.relname = 'users'
                 ORDER BY a.attnum;`
            );
            expect(res.rows).toEqual([
                [1, 'id', 23, true],
                [2, 'email', 1043, false],
                [3, 'active', 16, false]
            ]);
        });

        test('pg_catalog.pg_tables lists schema and table metadata', async () => {
            const res = await query(
                "SELECT schemaname, tablename, hasindexes FROM pg_catalog.pg_tables WHERE schemaname IN ('public', 'analytics') ORDER BY schemaname, tablename;"
            );
            expect(res.rows).toEqual([
                ['analytics', 'events', false],
                ['public', 'users', true]
            ]);
        });

        test('pg_catalog.pg_index exposes index metadata', async () => {
            const res = await query(
                `SELECT c.relname, i.indnatts, i.indisunique, i.indkey
                 FROM pg_catalog.pg_index i
                 JOIN pg_catalog.pg_class c ON i.indexrelid = c.oid
                 WHERE c.relname = 'idx_users_email';`
            );
            expect(res.rows).toEqual([['idx_users_email', 1, false, '{2}']]);
        });

        test('pg_catalog.pg_type exposes built-in PostgreSQL type OIDs', async () => {
            const res = await query(
                "SELECT oid, typname, typcategory FROM pg_catalog.pg_type WHERE typname IN ('bool', 'int4', 'text', 'varchar') ORDER BY oid;"
            );
            expect(res.rows).toEqual([
                [16, 'bool', 'B'],
                [23, 'int4', 'N'],
                [25, 'text', 'S'],
                [1043, 'varchar', 'S']
            ]);
        });

        test('information_schema.schemata, tables, and columns return standard introspection rows', async () => {
            const schemataRes = await query(
                "SELECT schema_name FROM information_schema.schemata WHERE schema_name IN ('public', 'analytics') ORDER BY schema_name;"
            );
            expect(schemataRes.rows).toEqual([['analytics'], ['public']]);

            const tablesRes = await query(
                "SELECT table_schema, table_name, table_type FROM information_schema.tables WHERE table_schema = 'analytics';"
            );
            expect(tablesRes.rows).toEqual([['analytics', 'events', 'BASE TABLE']]);

            const colsRes = await query(
                `SELECT column_name, ordinal_position, is_nullable, data_type, character_maximum_length
                 FROM information_schema.columns
                 WHERE table_schema = 'public' AND table_name = 'users'
                 ORDER BY ordinal_position;`
            );
            expect(colsRes.rows).toEqual([
                ['id', 1, 'NO', 'integer', null],
                ['email', 2, 'YES', 'varchar', 120],
                ['active', 3, 'YES', 'boolean', null]
            ]);
        });
    });

    describe('Full SQL features on virtual tables', () => {
        test('supports LIKE, NOT LIKE, ~, !~, OR, IS NULL, COALESCE, aggregates, and LIMIT', async () => {
            const likeRes = await query(
                "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname LIKE 'pg_%' OR nspname LIKE 'info%';"
            );
            expect(likeRes.rows.map(r => r[0]).sort()).toEqual(['information_schema', 'pg_catalog']);

            const regexRes = await query(
                "SELECT relname FROM pg_catalog.pg_class WHERE relname ~ '^(users|events)$' AND relname NOT LIKE 'idx_%' ORDER BY relname;"
            );
            expect(regexRes.rows).toEqual([['events'], ['users']]);

            const notRegexRes = await query(
                "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname !~ '^(pg_|info)' ORDER BY nspname;"
            );
            expect(notRegexRes.rows).toEqual([['analytics'], ['public']]);

            const nullCoalesceRes = await query(
                "SELECT nspname, COALESCE(nspacl, 'default') FROM pg_catalog.pg_namespace WHERE nspacl IS NULL AND nspname = 'public';"
            );
            expect(nullCoalesceRes.rows).toEqual([['public', 'default']]);

            const aggRes = await query(
                "SELECT table_schema, COUNT(*) FROM information_schema.tables WHERE table_schema IN ('public', 'analytics') GROUP BY table_schema ORDER BY table_schema;"
            );
            expect(aggRes.rows).toEqual([
                ['analytics', 1],
                ['public', 1]
            ]);

            const limitRes = await query(
                'SELECT typname FROM pg_catalog.pg_type ORDER BY oid LIMIT 3;'
            );
            expect(limitRes.rows).toHaveLength(3);
        });

        test('supports EXPLAIN showing PhysicalVirtualScan', async () => {
            const res = await query(
                "EXPLAIN SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'public';"
            );
            const planText = res.rows.map(r => r[0]).join('\n');
            expect(planText).toContain('VirtualScan [pg_catalog.pg_tables]');
            expect(planText).toContain('hints: schemaname');
        });

        test('supports Extended Query $1/$2 parameters on virtual tables', async () => {
            const { QueryProxy } = await import('../networking/pgwire/QueryProxy.js');
            const sql = 'SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position;';
            const desc = QueryProxy.describeStatement(sql, session, []);
            expect(desc.paramOids).toEqual([25, 25]);
            expect(desc.resultFields.map(f => f.name)).toEqual(['table_name', 'column_name']);

            const res = await new Promise((resolve, reject) => {
                QueryProxy.execute(sql, session, (err, result) => (err ? reject(err) : resolve(result)), {
                    params: [
                        { value: 'public', oid: 0, format: 0, dataType: null },
                        { value: 'users', oid: 0, format: 0, dataType: null }
                    ],
                    paramOids: []
                });
            });
            expect(res.rows).toEqual([
                ['users', 'id'],
                ['users', 'email'],
                ['users', 'active']
            ]);
        });
    });

    describe('Lazy streaming, predicate pushdown & limit pushdown', () => {
        test('streams lazily and stops early on LIMIT without materializing full catalog', async () => {
            const catDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-lazy-virtual-'));
            const catalog = new Catalog(catDir);
            try {
                await catalog.open();
                for (let i = 0; i < 20; i++) {
                    await catalog.createTable('public', `tbl_${i}`, [
                        { name: 'id', dataType: 'INTEGER', primaryKey: true },
                        { name: 'val', dataType: 'TEXT' }
                    ]);
                }

                // Verify optimizer pushes LIMIT down to PhysicalVirtualScan
                const binder = new Binder(catalog);
                const planner = new LogicalPlanner();
                const pushdown = new PredicatePushdown();
                const optimizer = new Optimizer(catalog);

                const bound = binder.bind(parse('SELECT attname FROM pg_catalog.pg_attribute LIMIT 2;'));
                const logical = pushdown.optimize(planner.plan(bound));
                const physical = optimizer.optimize(logical);

                const findVirtualScan = (node) => {
                    if (!node) return null;
                    if (node.type === 'PhysicalVirtualScan') return node;
                    for (const child of node.children || []) {
                        const found = findVirtualScan(child);
                        if (found) return found;
                    }
                    return null;
                };

                const vscan = findVirtualScan(physical);
                expect(vscan).toBeInstanceOf(PhysicalVirtualScan);
                expect(vscan.limitExpr).not.toBeNull();

                // Verify PhysicalVirtualScan yields at most limit rows
                const yielded = [];
                for await (const row of vscan.execute({ catalog, tables: catalog.tables, fromClause: bound })) {
                    yielded.push(row);
                }
                expect(yielded).toHaveLength(2);

                // Verify equality hint prunes pg_attribute to a single table's columns
                const targetTbl = catalog.resolveTable('public', 'tbl_5');
                const prunedRows = [];
                for await (const row of streamVirtualTableRows(catalog, 'pg_catalog', 'pg_attribute', { attrelid: targetTbl.oid })) {
                    prunedRows.push(row);
                }
                expect(prunedRows).toHaveLength(2);
                expect(prunedRows.every(r => r[0] === targetTbl.oid)).toBe(true);
            } finally {
                await catalog.close();
                fs.rmSync(catDir, { recursive: true, force: true });
            }
        });
    });

    describe('Read-only enforcement (ValidationError on writes & DDL)', () => {
        test('rejects INSERT, UPDATE, DELETE, DROP TABLE, CREATE INDEX, ANALYZE, and schema DDL on virtual tables', async () => {
            await expect(query("INSERT INTO pg_catalog.pg_namespace VALUES (999, 'evil', 10, NULL);"))
                .rejects.toThrow(ValidationError);
            await expect(query("UPDATE pg_catalog.pg_class SET relname = 'hacked' WHERE relname = 'users';"))
                .rejects.toThrow(ValidationError);
            await expect(query("DELETE FROM information_schema.tables WHERE table_name = 'users';"))
                .rejects.toThrow(ValidationError);
            await expect(query('DROP TABLE pg_catalog.pg_class;'))
                .rejects.toThrow(ValidationError);
            await expect(query('CREATE INDEX idx_bad ON pg_catalog.pg_class (relname);'))
                .rejects.toThrow(ValidationError);
            await expect(query('ANALYZE pg_catalog.pg_class;'))
                .rejects.toThrow(ValidationError);
            await expect(query('DROP SCHEMA pg_catalog CASCADE;'))
                .rejects.toThrow(ValidationError);
            await expect(query('DROP SCHEMA information_schema CASCADE;'))
                .rejects.toThrow(ValidationError);
            await expect(query('CREATE TABLE pg_catalog.custom (id INTEGER);'))
                .rejects.toThrow(ValidationError);
            await expect(query('CREATE TABLE information_schema.custom (id INTEGER);'))
                .rejects.toThrow(ValidationError);
        });
    });
});
