import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { Catalog, SchemaDescriptor } from '../catalog/index.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const TEST_DIR = path.join(__dirname, '../data_catalog_schema_test');

describe('Catalog Schema Unit Tests', () => {
    let catalog;

    beforeEach(async () => {
        if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
        catalog = new Catalog(TEST_DIR);
        await catalog.open();
    });

    afterEach(async () => {
        await catalog.close();
        if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
    });

    test('SchemaDescriptor constructor and serialization', () => {
        const schema = new SchemaDescriptor('test_schema');
        expect(schema.name).toBe('test_schema');
        expect(schema.tables).toBeInstanceOf(Map);

        const serialized = schema.toJSON();
        expect(serialized.name).toBe('test_schema');
        expect(serialized.tables).toEqual([]);

        const deserialized = SchemaDescriptor.fromJSON(serialized);
        expect(deserialized.name).toBe('test_schema');
        expect(deserialized.tables).toBeInstanceOf(Map);
    });

    test('Auto-creation of public schema on catalog open', async () => {
        expect(catalog.schemas.has('public')).toBe(true);
        expect(catalog.listSchemas()).toContain('public');
    });

    test('Create schema and list schemas', async () => {
        const schema = await catalog.createSchema('myschema');
        expect(schema.name).toBe('myschema');
        expect(catalog.listSchemas()).toContain('myschema');
        expect(catalog.schemas.has('myschema')).toBe(true);
    });

    test('Prevent schema name starting with rel_', async () => {
        await expect(catalog.createSchema('rel_catalog')).rejects.toThrow();
        await expect(catalog.createSchema('rel_anything')).rejects.toThrow();
    });

    test('Prevent duplicate schema creation', async () => {
        await catalog.createSchema('dup');
        await expect(catalog.createSchema('dup')).rejects.toThrow();
    });

    test('Drop schema behavior', async () => {
        await catalog.createSchema('dropschema');
        expect(catalog.listSchemas()).toContain('dropschema');

        await catalog.dropSchema('dropschema');
        expect(catalog.listSchemas()).not.toContain('dropschema');
    });

    test('Drop schema cascade vs restrict', async () => {
        await catalog.createSchema('myschema');
        await catalog.createTable('myschema', 't1', [{ name: 'id', dataType: 'INTEGER' }]);

        // Drop schema without cascade should fail because of existing table
        await expect(catalog.dropSchema('myschema', false)).rejects.toThrow();

        // Drop schema with cascade should succeed
        await catalog.dropSchema('myschema', true);
        expect(catalog.listSchemas()).not.toContain('myschema');
        expect(catalog.resolveTable('myschema', 't1')).toBeNull();
    });

    test('Create table inside a specific schema', async () => {
        await catalog.createSchema('myschema');
        const table = await catalog.createTable('myschema', 't1', [{ name: 'id', dataType: 'INTEGER' }]);
        expect(table.name).toBe('t1');
        expect(table.schema).toBe('myschema');

        const resolved = catalog.resolveTable('myschema', 't1');
        expect(resolved).not.toBeNull();
        expect(resolved.name).toBe('t1');
        expect(resolved.schema).toBe('myschema');
    });

    test('Table resolution via search path', async () => {
        await catalog.createSchema('s1');
        await catalog.createSchema('s2');

        await catalog.createTable('s1', 't1', [{ name: 'id', dataType: 'INTEGER' }]);
        await catalog.createTable('s2', 't2', [{ name: 'val', dataType: 'TEXT' }]);

        // Unqualified getTable resolves via default 'public' schema
        expect(catalog.getTable('t1')).toBeNull();

        // resolveTableBySearchPath resolves using specified path
        const resolvedT1 = catalog.resolveTableBySearchPath('t1', ['s1', 's2']);
        expect(resolvedT1).not.toBeNull();
        expect(resolvedT1.schema).toBe('s1');
        expect(resolvedT1.table.name).toBe('t1');

        const resolvedT2 = catalog.resolveTableBySearchPath('t2', ['s1', 's2']);
        expect(resolvedT2).not.toBeNull();
        expect(resolvedT2.schema).toBe('s2');
        expect(resolvedT2.table.name).toBe('t2');
    });

    test('Create and drop index inside a schema', async () => {
        await catalog.createSchema('s1');
        await catalog.createTable('s1', 't1', [{ name: 'id', dataType: 'INTEGER' }]);

        const indexDef = {
            name: 'idx_s1_t1',
            tableName: 't1',
            columns: ['id'],
            schema: 's1'
        };

        const index = await catalog.createIndex(indexDef);
        expect(index.name).toBe('idx_s1_t1');
        expect(index.schema).toBe('s1');

        const table = catalog.resolveTable('s1', 't1');
        expect(table.indexes.has('idx_s1_t1')).toBe(true);

        await catalog.dropIndex('idx_s1_t1', false, 's1');
        expect(table.indexes.has('idx_s1_t1')).toBe(false);
    });

    test('Manifest persistence and replay of schemas', async () => {
        await catalog.createSchema('persisted_schema');
        await catalog.createTable('persisted_schema', 't1', [{ name: 'id', dataType: 'INTEGER' }]);

        await catalog.close();

        // Reopen new catalog instance on same directory
        const catalog2 = new Catalog(TEST_DIR);
        await catalog2.open();

        expect(catalog2.listSchemas()).toContain('persisted_schema');
        const table = catalog2.resolveTable('persisted_schema', 't1');
        expect(table).not.toBeNull();
        expect(table.schema).toBe('persisted_schema');

        await catalog2.close();
    });

    test('Backward compatibility for legacy manifest (no schema field defaults to public)', async () => {
        // We write legacy manifest lines directly
        await catalog.close();

        const manifestPath = path.join(TEST_DIR, 'MANIFEST');
        const legacyLines = [
            JSON.stringify({ type: 'CREATE_TABLE', name: 'legacy_t1', columns: [{ name: 'id', dataType: 'INTEGER' }], primaryKey: null }),
            JSON.stringify({ type: 'CREATE_INDEX', index: { name: 'legacy_idx1', tableName: 'legacy_t1', columns: ['id'], unique: false } })
        ].join('\n') + '\n';

        fs.writeFileSync(manifestPath, legacyLines);

        const catalogLegacy = new Catalog(TEST_DIR);
        await catalogLegacy.open();

        // Legacy table and index should load into the default 'public' schema
        expect(catalogLegacy.listSchemas()).toContain('public');
        
        const table = catalogLegacy.resolveTable('public', 'legacy_t1');
        expect(table).not.toBeNull();
        expect(table.schema).toBe('public');
        
        const index = catalogLegacy.getIndex('legacy_idx1', 'public');
        expect(index).not.toBeNull();
        expect(index.schema).toBe('public');

        await catalogLegacy.close();
    });

    test('Statistics do not collide across schemas for same-named tables', async () => {
        await catalog.createSchema('s1');
        await catalog.createSchema('s2');

        await catalog.createTable('s1', 't1', [{ name: 'id', dataType: 'INTEGER' }]);
        await catalog.createTable('s2', 't1', [{ name: 'id', dataType: 'INTEGER' }]);

        // Initialize stats
        catalog.stats.initTable('s1.t1');
        catalog.stats.initTable('s2.t1');

        catalog.stats.increment('s1.t1', 5);
        catalog.stats.increment('s2.t1', 10);

        // Stats should be distinct
        expect(catalog.stats.getRowCount('s1.t1')).toBe(5);
        expect(catalog.stats.getRowCount('s2.t1')).toBe(10);

        // Drop s1.t1
        await catalog.dropTable('t1', false, 's1');
        
        // stats of s2.t1 should still be present
        expect(catalog.stats.getRowCount('s2.t1')).toBe(10);
        expect(catalog.stats.getRowCount('s1.t1')).toBe(0);
    });

    test('Map-compatible getTablesView contract consistency', async () => {
        await catalog.createSchema('s1');
        await catalog.createTable('public', 'pub_table', [{ name: 'id', dataType: 'INTEGER' }]);
        await catalog.createTable('s1', 's1_table', [{ name: 'id', dataType: 'INTEGER' }]);

        const view = catalog.getTablesView();

        // Iteration via keys/values/entries should return qualified tables from all schemas
        const keys = [...view.keys()];
        expect(keys).toContain('public.pub_table');
        expect(keys).toContain('s1.s1_table');

        const values = [...view.values()];
        expect(values.map(t => t.name)).toContain('pub_table');
        expect(values.map(t => t.name)).toContain('s1_table');

        expect(view.has('public.pub_table')).toBe(true);
        expect(view.has('s1.s1_table')).toBe(true);
        expect(view.get('public.pub_table')).not.toBeNull();
        expect(view.get('s1.s1_table')).not.toBeNull();
        
        // Unqualified lookup on view should fall back to public schema for compatibility
        expect(view.has('pub_table')).toBe(true);
        expect(view.get('pub_table')).not.toBeNull();
    });
});
