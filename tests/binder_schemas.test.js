import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { Catalog } from '../catalog/index.js';
import parseSql from '../parser/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import ValidationError from '../execution-engine/errors/ValidationError.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const TEST_DIR = path.join(__dirname, '../data_binder_schema_test');

describe('Binder Schema Resolution Unit Tests', () => {
    let catalog;

    beforeEach(async () => {
        if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
        catalog = new Catalog(TEST_DIR);
        await catalog.open();

        await catalog.createSchema('app');
        await catalog.createSchema('analytics');

        await catalog.createTable('public', 'users', [
            { name: 'id', dataType: 'INTEGER', primaryKey: true },
            { name: 'public_name', dataType: 'TEXT' }
        ]);
        await catalog.createTable('app', 'users', [
            { name: 'id', dataType: 'INTEGER', primaryKey: true },
            { name: 'app_name', dataType: 'TEXT' }
        ]);
        await catalog.createTable('analytics', 'users', [
            { name: 'id', dataType: 'INTEGER', primaryKey: true },
            { name: 'events_count', dataType: 'INTEGER' }
        ]);
        await catalog.createTable('analytics', 'metrics', [
            { name: 'id', dataType: 'INTEGER', primaryKey: true },
            { name: 'value', dataType: 'INTEGER' }
        ]);
    });

    afterEach(async () => {
        await catalog.close();
        if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
    });

    describe('3.1 Search Path Resolution', () => {
        test('defaults searchPath to ["public"] when omitted', () => {
            const binder = new Binder(catalog);
            expect(binder.searchPath).toEqual(['public']);

            const bound = binder.bind(parseSql('SELECT public_name FROM users;'));
            expect(bound.from.schema).toBe('public');
            expect(bound.from.table).toBe('users');
        });

        test('resolves unqualified tables using custom searchPath order', () => {
            const binder = new Binder(catalog, ['app', 'public']);
            const boundUsers = binder.bind(parseSql('SELECT app_name FROM users;'));
            expect(boundUsers.from.schema).toBe('app');
            expect(boundUsers.selectList[0].boundExpression.schema).toBe('app');

            // Falls back to public if not in app
            const binderFallback = new Binder(catalog, ['analytics', 'app']);
            const boundMetrics = binderFallback.bind(parseSql('SELECT value FROM metrics;'));
            expect(boundMetrics.from.schema).toBe('analytics');
        });

        test('explicit schema.table overrides searchPath', () => {
            const binder = new Binder(catalog, ['public']);
            const bound = binder.bind(parseSql('SELECT events_count FROM analytics.users;'));
            expect(bound.from.schema).toBe('analytics');
            expect(bound.from.table).toBe('users');
            expect(bound.selectList[0].boundExpression.schema).toBe('analytics');
        });

        test('throws schema-qualified error message when qualified table does not exist', () => {
            const binder = new Binder(catalog);
            expect(() => binder.bind(parseSql('SELECT * FROM myschema.users;'))).toThrow(ValidationError);
            expect(() => binder.bind(parseSql('SELECT * FROM myschema.users;'))).toThrow(
                "Table myschema.users doesn't exist"
            );
            expect(() => binder.bind(parseSql('SELECT * FROM app.nonexistent;'))).toThrow(
                "Table app.nonexistent doesn't exist"
            );
        });

        test('throws unqualified error message when table is not in searchPath', () => {
            const binder = new Binder(catalog, ['public']);
            expect(() => binder.bind(parseSql('SELECT * FROM metrics;'))).toThrow(
                "Table metrics doesn't exist"
            );
        });
    });

    describe('3.2 BindingContext & Column Resolution', () => {
        test('resolves schema.table.column and schema.table.* references', () => {
            const binder = new Binder(catalog);

            const boundCol = binder.bind(parseSql('SELECT app.users.app_name FROM app.users;'));
            expect(boundCol.selectList).toHaveLength(1);
            expect(boundCol.selectList[0].boundExpression).toMatchObject({
                type: 'BoundColumn',
                column: 'app_name',
                table: 'users',
                schema: 'app',
                dataType: 'TEXT'
            });

            const boundStar = binder.bind(parseSql('SELECT app.users.* FROM app.users;'));
            expect(boundStar.selectList.map(s => s.boundExpression.column)).toEqual(['id', 'app_name']);
            expect(boundStar.selectList[0].boundExpression.schema).toBe('app');
        });

        test('resolves aliases for schema-qualified tables', () => {
            const binder = new Binder(catalog);
            const bound = binder.bind(parseSql('SELECT u.app_name, u.* FROM app.users AS u;'));
            expect(bound.from.schema).toBe('app');
            expect(bound.from.alias).toBe('u');
            expect(bound.selectList[0].boundExpression.table).toBe('u');
            expect(bound.selectList[0].boundExpression.schema).toBe('app');
            expect(bound.selectList.map(s => s.boundExpression.column)).toEqual(['app_name', 'id', 'app_name']);
        });

        test('supports cross-schema join of tables with the same name', () => {
            const binder = new Binder(catalog);
            const bound = binder.bind(
                parseSql('SELECT app.users.app_name, analytics.users.events_count FROM app.users JOIN analytics.users ON app.users.id = analytics.users.id;')
            );
            expect(bound.from.type).toBe('BoundJoin');
            expect(bound.from.left.schema).toBe('app');
            expect(bound.from.right.schema).toBe('analytics');
            expect(bound.selectList[0].boundExpression.schema).toBe('app');
            expect(bound.selectList[1].boundExpression.schema).toBe('analytics');

            // Qualified wildcard for one schema in cross-schema join
            const boundStar = binder.bind(
                parseSql('SELECT analytics.users.* FROM app.users JOIN analytics.users ON app.users.id = analytics.users.id;')
            );
            expect(boundStar.selectList.map(s => s.boundExpression.column)).toEqual(['id', 'events_count']);
            expect(boundStar.selectList.every(s => s.boundExpression.schema === 'analytics')).toBe(true);
        });

        test('detects ambiguous table or column references across schemas', () => {
            const binder = new Binder(catalog);
            expect(() =>
                binder.bind(
                    parseSql('SELECT users.id FROM app.users JOIN analytics.users ON app.users.id = analytics.users.id;')
                )
            ).toThrow("Table reference 'users' is ambiguous");

            expect(() =>
                binder.bind(
                    parseSql('SELECT id FROM app.users JOIN analytics.users ON app.users.id = analytics.users.id;')
                )
            ).toThrow("Column reference 'id' is ambiguous");

            // Same schema and table without alias is still duplicate
            expect(() =>
                binder.bind(
                    parseSql('SELECT * FROM app.users JOIN app.users ON app.users.id = app.users.id;')
                )
            ).toThrow("Table name 'users' specified more than once");
        });

        test('rejects mismatched schema qualifier in column reference', () => {
            const binder = new Binder(catalog);
            expect(() =>
                binder.bind(parseSql('SELECT analytics.users.app_name FROM app.users;'))
            ).toThrow('Unknown table: analytics.users');
        });

        test('resolves outer schema-qualified table in correlated subquery', () => {
            const binder = new Binder(catalog);
            const bound = binder.bind(
                parseSql('SELECT app.users.id FROM app.users WHERE EXISTS (SELECT 1 FROM analytics.users WHERE analytics.users.id = app.users.id);')
            );
            expect(bound.where.type).toBe('BoundSubqueryExists');
            expect(bound.where.subquery.from.schema).toBe('analytics');
        });
    });

    describe('3.3 Bound DML Nodes (BoundInsert, BoundUpdate, BoundDelete)', () => {
        test('BoundInsert includes resolved schema', () => {
            const qualifiedBinder = new Binder(catalog);
            const boundQualified = qualifiedBinder.bind(
                parseSql("INSERT INTO app.users (id, app_name) VALUES (1, 'Alice');")
            );
            expect(boundQualified.type).toBe('BoundInsert');
            expect(boundQualified.schema).toBe('app');
            expect(boundQualified.table).toBe('users');

            const searchPathBinder = new Binder(catalog, ['analytics', 'public']);
            const boundUnqualified = searchPathBinder.bind(
                parseSql('INSERT INTO metrics (id, value) VALUES (1, 42);')
            );
            expect(boundUnqualified.schema).toBe('analytics');
            expect(boundUnqualified.table).toBe('metrics');

            expect(() =>
                qualifiedBinder.bind(parseSql('INSERT INTO missing.users (id) VALUES (1);'))
            ).toThrow("Table missing.users doesn't exist");
        });

        test('BoundUpdate includes resolved schema and binds qualified columns', () => {
            const binder = new Binder(catalog);
            const bound = binder.bind(
                parseSql("UPDATE app.users SET app_name = 'Bob' WHERE app.users.id = 1;")
            );
            expect(bound.type).toBe('BoundUpdate');
            expect(bound.schema).toBe('app');
            expect(bound.table).toBe('users');
            expect(bound.where.left.schema).toBe('app');

            const searchPathBinder = new Binder(catalog, ['analytics', 'public']);
            const boundUnqualified = searchPathBinder.bind(
                parseSql('UPDATE metrics SET value = 100 WHERE id = 1;')
            );
            expect(boundUnqualified.schema).toBe('analytics');

            expect(() =>
                binder.bind(parseSql("UPDATE missing.users SET app_name = 'Bob';"))
            ).toThrow("Table missing.users doesn't exist");
        });

        test('BoundDelete includes resolved schema and binds qualified columns', () => {
            const binder = new Binder(catalog);
            const bound = binder.bind(
                parseSql('DELETE FROM analytics.users WHERE analytics.users.id = 1;')
            );
            expect(bound.type).toBe('BoundDelete');
            expect(bound.schema).toBe('analytics');
            expect(bound.table).toBe('users');
            expect(bound.where.left.schema).toBe('analytics');

            const searchPathBinder = new Binder(catalog, ['app', 'public']);
            const boundUnqualified = searchPathBinder.bind(
                parseSql("DELETE FROM users WHERE app_name = 'Bob';")
            );
            expect(boundUnqualified.schema).toBe('app');

            expect(() =>
                binder.bind(parseSql('DELETE FROM missing.users WHERE id = 1;'))
            ).toThrow("Table missing.users doesn't exist");
        });
    });
});
