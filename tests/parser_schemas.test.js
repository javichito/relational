import parseSql from '../parser/index.js';

describe('Parser Schema Support Unit Tests', () => {
    describe('2.1 Qualified Name Parsing (schema.table)', () => {
        test('SELECT FROM unqualified and qualified table references', () => {
            const unqualified = parseSql('SELECT * FROM users;');
            expect(unqualified.from.from).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: null,
                tableName: 'users',
                alias: null
            });

            const qualified = parseSql('SELECT * FROM myschema.users;');
            expect(qualified.from.from).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 'myschema',
                tableName: 'users',
                alias: null
            });

            const aliased = parseSql('SELECT * FROM MySchema.Users AS u;');
            expect(aliased.from.from).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 'myschema',
                tableName: 'users',
                alias: 'u'
            });

            const implicitAlias = parseSql('SELECT * FROM myschema.users u;');
            expect(implicitAlias.from.from).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 'myschema',
                tableName: 'users',
                alias: 'u'
            });
        });

        test('JOIN with qualified table references', () => {
            const ast = parseSql('SELECT * FROM s1.users u JOIN s2.orders o ON u.id = o.user_id;');
            expect(ast.from.from.left).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 's1',
                tableName: 'users',
                alias: 'u'
            });
            expect(ast.from.from.right).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 's2',
                tableName: 'orders',
                alias: 'o'
            });
        });

        test('CREATE TABLE with qualified and unqualified names', () => {
            const unqualified = parseSql('CREATE TABLE users (id INTEGER PRIMARY KEY);');
            expect(unqualified.type).toBe('CREATE_TABLE_EXPRESSION');
            expect(unqualified.schemaName).toBeNull();
            expect(unqualified.tableName).toBe('users');

            const qualified = parseSql('CREATE TABLE app.users (id INTEGER PRIMARY KEY, name TEXT);');
            expect(qualified.type).toBe('CREATE_TABLE_EXPRESSION');
            expect(qualified.schemaName).toBe('app');
            expect(qualified.tableName).toBe('users');
        });

        test('DROP TABLE with qualified and unqualified names', () => {
            const unqualified = parseSql('DROP TABLE users;');
            expect(unqualified.type).toBe('DROP_TABLE_EXPRESSION');
            expect(unqualified.schemaName).toBeNull();
            expect(unqualified.tableName).toBe('users');

            const qualified = parseSql('DROP TABLE IF EXISTS app.users;');
            expect(qualified.type).toBe('DROP_TABLE_EXPRESSION');
            expect(qualified.schemaName).toBe('app');
            expect(qualified.tableName).toBe('users');
            expect(qualified.expressions).toEqual([{ type: 'IF_DEFINITION' }]);
        });

        test('INSERT INTO with qualified and unqualified names', () => {
            const unqualified = parseSql("INSERT INTO users (id, name) VALUES (1, 'Alice');");
            expect(unqualified.type).toBe('INSERT_INTO_EXPRESSION');
            expect(unqualified.schemaName).toBeNull();
            expect(unqualified.tableName).toBe('users');

            const qualified = parseSql("INSERT INTO app.users (id, name) VALUES (1, 'Alice');");
            expect(qualified.type).toBe('INSERT_INTO_EXPRESSION');
            expect(qualified.schemaName).toBe('app');
            expect(qualified.tableName).toBe('users');
        });

        test('UPDATE with qualified and unqualified names', () => {
            const unqualified = parseSql("UPDATE users SET name = 'Bob' WHERE id = 1;");
            expect(unqualified.type).toBe('UPDATE_STATEMENT');
            expect(unqualified.schemaName).toBeNull();
            expect(unqualified.table).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: null,
                tableName: 'users',
                alias: null
            });

            const qualified = parseSql("UPDATE app.users AS u SET name = 'Bob' FROM app.audit a WHERE u.id = a.user_id;");
            expect(qualified.type).toBe('UPDATE_STATEMENT');
            expect(qualified.schemaName).toBe('app');
            expect(qualified.table).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 'app',
                tableName: 'users',
                alias: 'u'
            });
            expect(qualified.from.from).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 'app',
                tableName: 'audit',
                alias: 'a'
            });
        });

        test('DELETE with qualified and unqualified names', () => {
            const unqualified = parseSql('DELETE FROM users WHERE id = 1;');
            expect(unqualified.type).toBe('DELETE_STATEMENT');
            expect(unqualified.schemaName).toBeNull();
            expect(unqualified.table).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: null,
                tableName: 'users',
                alias: null
            });

            const qualified = parseSql('DELETE FROM app.users u USING app.audit a WHERE u.id = a.user_id;');
            expect(qualified.type).toBe('DELETE_STATEMENT');
            expect(qualified.schemaName).toBe('app');
            expect(qualified.table).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 'app',
                tableName: 'users',
                alias: 'u'
            });
            expect(qualified.using).toEqual({
                type: 'TABLE_REFERENCE',
                schemaName: 'app',
                tableName: 'audit',
                alias: 'a'
            });
        });

        test('Other table-referencing statements support schema.table', () => {
            const createIdx = parseSql('CREATE INDEX idx_name ON app.users (name);');
            expect(createIdx.type).toBe('CREATE_INDEX_STATEMENT');
            expect(createIdx.schemaName).toBe('app');
            expect(createIdx.tableName).toBe('users');

            const showCols = parseSql('SHOW COLUMNS FROM app.users;');
            expect(showCols).toEqual({
                type: 'SHOW_STATEMENT',
                target: 'COLUMNS',
                schemaName: 'app',
                tableName: 'users'
            });

            const showColStats = parseSql('SHOW COLUMN STATS app.users;');
            expect(showColStats).toEqual({
                type: 'SHOW_COLUMN_STATS_STATEMENT',
                schemaName: 'app',
                tableName: 'users'
            });

            const showTableStats = parseSql('SHOW TABLE STATS app.users;');
            expect(showTableStats).toEqual({
                type: 'SHOW_TABLE_STATS_STATEMENT',
                schemaName: 'app',
                tableName: 'users'
            });

            const describe = parseSql('DESCRIBE app.users;');
            expect(describe).toEqual({
                type: 'DESCRIBE_STATEMENT',
                schemaName: 'app',
                tableName: 'users'
            });

            const analyze = parseSql('ANALYZE app.users;');
            expect(analyze).toEqual({
                type: 'ANALYZE_STATEMENT',
                schemaName: 'app',
                tableName: 'users'
            });
        });

        test('Malformed qualified names throw parser errors', () => {
            expect(() => parseSql('SELECT * FROM app.;')).toThrow();
            expect(() => parseSql('CREATE TABLE app. (id INT);')).toThrow();
            expect(() => parseSql('DROP TABLE app.;')).toThrow();
        });
    });

    describe('2.2 CREATE SCHEMA and DROP SCHEMA', () => {
        test('CREATE SCHEMA statement', () => {
            const ast = parseSql('CREATE SCHEMA analytics;');
            expect(ast).toEqual({
                type: 'CREATE_SCHEMA_STATEMENT',
                schemaName: 'analytics',
                ifNotExists: false
            });

            const astNoSemi = parseSql('CREATE SCHEMA MySchema');
            expect(astNoSemi).toEqual({
                type: 'CREATE_SCHEMA_STATEMENT',
                schemaName: 'myschema',
                ifNotExists: false
            });

            const astIfNotExists = parseSql('CREATE SCHEMA IF NOT EXISTS analytics;');
            expect(astIfNotExists).toEqual({
                type: 'CREATE_SCHEMA_STATEMENT',
                schemaName: 'analytics',
                ifNotExists: true
            });

            expect(() => parseSql('CREATE UNIQUE SCHEMA analytics;')).toThrow();
        });

        test('DROP SCHEMA statement with optional IF EXISTS and CASCADE/RESTRICT', () => {
            expect(parseSql('DROP SCHEMA analytics;')).toEqual({
                type: 'DROP_SCHEMA_STATEMENT',
                schemaName: 'analytics',
                ifExists: false,
                cascade: false
            });

            expect(parseSql('DROP SCHEMA IF EXISTS analytics;')).toEqual({
                type: 'DROP_SCHEMA_STATEMENT',
                schemaName: 'analytics',
                ifExists: true,
                cascade: false
            });

            expect(parseSql('DROP SCHEMA analytics CASCADE;')).toEqual({
                type: 'DROP_SCHEMA_STATEMENT',
                schemaName: 'analytics',
                ifExists: false,
                cascade: true
            });

            expect(parseSql('DROP SCHEMA IF EXISTS analytics CASCADE;')).toEqual({
                type: 'DROP_SCHEMA_STATEMENT',
                schemaName: 'analytics',
                ifExists: true,
                cascade: true
            });

            expect(parseSql('DROP SCHEMA analytics RESTRICT;')).toEqual({
                type: 'DROP_SCHEMA_STATEMENT',
                schemaName: 'analytics',
                ifExists: false,
                cascade: false
            });
        });
    });

    describe('2.3 SET search_path and SHOW search_path', () => {
        test('SET search_path TO ...', () => {
            expect(parseSql('SET search_path TO myschema, public;')).toEqual({
                type: 'SET_STATEMENT',
                variable: 'search_path',
                schemas: ['myschema', 'public'],
                isDefault: false
            });

            expect(parseSql('SET search_path TO analytics;')).toEqual({
                type: 'SET_STATEMENT',
                variable: 'search_path',
                schemas: ['analytics'],
                isDefault: false
            });
        });

        test('SET search_path = ... and quoted strings', () => {
            expect(parseSql('SET search_path = s1, s2, public;')).toEqual({
                type: 'SET_STATEMENT',
                variable: 'search_path',
                schemas: ['s1', 's2', 'public'],
                isDefault: false
            });

            expect(parseSql("SET search_path TO 's1', 'public';")).toEqual({
                type: 'SET_STATEMENT',
                variable: 'search_path',
                schemas: ['s1', 'public'],
                isDefault: false
            });
        });

        test('SET search_path TO DEFAULT / = DEFAULT', () => {
            expect(parseSql('SET search_path TO DEFAULT;')).toEqual({
                type: 'SET_STATEMENT',
                variable: 'search_path',
                schemas: null,
                isDefault: true
            });

            expect(parseSql('SET search_path = DEFAULT;')).toEqual({
                type: 'SET_STATEMENT',
                variable: 'search_path',
                schemas: null,
                isDefault: true
            });
        });

        test('SHOW search_path', () => {
            expect(parseSql('SHOW search_path;')).toEqual({
                type: 'SHOW_STATEMENT',
                target: 'SEARCH_PATH'
            });

            expect(parseSql('SHOW search_path')).toEqual({
                type: 'SHOW_STATEMENT',
                target: 'SEARCH_PATH'
            });
        });

        test('Invalid SET syntax throws parser error', () => {
            expect(() => parseSql('SET search_path;')).toThrow();
            expect(() => parseSql('SET search_path TO;')).toThrow();
            expect(() => parseSql('SET search_path = ;')).toThrow();
        });
    });
});
