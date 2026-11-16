import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import {
    Catalog,
    SchemaDescriptor,
    TableDescriptor,
    IndexDescriptor,
    ColumnDescriptor,
    FIRST_NORMAL_OID,
    PG_CATALOG_OID,
    PUBLIC_SCHEMA_OID,
    INFORMATION_SCHEMA_OID,
    BUILTIN_TYPE_OIDS,
    getWellKnownSchemaOid,
    isNormalOid,
    isSystemOid
} from '../catalog/index.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const TEST_DIR = path.join(__dirname, '../data_catalog_oids_test');

describe('Catalog Persistent Sequential OIDs', () => {
    let catalog;

    beforeEach(async () => {
        if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
        catalog = new Catalog(TEST_DIR);
        await catalog.open();
    });

    afterEach(async () => {
        if (catalog.state !== Catalog.State.CLOSED) {
            await catalog.close();
        }
        if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
    });

    test('Well-known OID constants and helpers', () => {
        expect(FIRST_NORMAL_OID).toBe(16384);
        expect(PG_CATALOG_OID).toBe(11);
        expect(PUBLIC_SCHEMA_OID).toBe(2200);
        expect(INFORMATION_SCHEMA_OID).toBe(13000);

        expect(getWellKnownSchemaOid('pg_catalog')).toBe(11);
        expect(getWellKnownSchemaOid('public')).toBe(2200);
        expect(getWellKnownSchemaOid('information_schema')).toBe(13000);
        expect(getWellKnownSchemaOid('user_schema')).toBeNull();

        for (const typeOid of Object.values(BUILTIN_TYPE_OIDS)) {
            expect(isSystemOid(typeOid)).toBe(true);
            expect(isNormalOid(typeOid)).toBe(false);
        }

        expect(isSystemOid(PUBLIC_SCHEMA_OID)).toBe(true);
        expect(isNormalOid(PUBLIC_SCHEMA_OID)).toBe(false);
        expect(isNormalOid(FIRST_NORMAL_OID)).toBe(true);
        expect(isSystemOid(FIRST_NORMAL_OID)).toBe(false);
    });

    test('Built-in schemas receive reserved OIDs without advancing nextOid', async () => {
        const publicSchema = catalog.getSchema('public');
        expect(publicSchema.oid).toBe(PUBLIC_SCHEMA_OID);
        expect(catalog.nextOid).toBe(FIRST_NORMAL_OID);

        const lookup = catalog.getObjectByOid(PUBLIC_SCHEMA_OID);
        expect(lookup).not.toBeNull();
        expect(lookup.type).toBe('schema');
        expect(lookup.descriptor).toBe(publicSchema);

        const pgCatalog = catalog.getSchema('pg_catalog');
        const infoSchema = catalog.getSchema('information_schema');
        expect(pgCatalog.oid).toBe(PG_CATALOG_OID);
        expect(infoSchema.oid).toBe(INFORMATION_SCHEMA_OID);
        expect(pgCatalog.isVirtual).toBe(true);
        expect(infoSchema.isVirtual).toBe(true);
        expect(catalog.nextOid).toBe(FIRST_NORMAL_OID);
        await expect(catalog.createSchema('pg_catalog')).rejects.toThrow();
        await expect(catalog.createSchema('information_schema')).rejects.toThrow();
    });

    test('User schemas, tables, and indexes receive sequential OIDs >= 16384', async () => {
        const s1 = await catalog.createSchema('app');
        const t1 = await catalog.createTable('app', 'users', [
            { name: 'id', dataType: 'INTEGER', primaryKey: true }
        ]);
        const idx1 = await catalog.createIndex({
            name: 'idx_users_id',
            tableName: 'users',
            columns: ['id'],
            schema: 'app'
        });
        const t2 = await catalog.createTable('public', 'events', [
            { name: 'id', dataType: 'INTEGER' }
        ]);

        expect(s1.oid).toBe(16384);
        expect(t1.oid).toBe(16385);
        expect(idx1.oid).toBe(16386);
        expect(t2.oid).toBe(16387);
        expect(catalog.nextOid).toBe(16388);
    });

    test('Descriptors serialize and deserialize OIDs via toJSON / fromJSON', () => {
        const col = new ColumnDescriptor({ name: 'id', dataType: 'INTEGER', primaryKey: true });
        const table = new TableDescriptor('items', [col], 'id', 'public', 16400);
        const schema = new SchemaDescriptor('custom', new Map([['items', table]]), 16399);
        const index = new IndexDescriptor({
            name: 'idx_items',
            tableName: 'items',
            columns: ['id'],
            schema: 'custom',
            oid: 16401
        });

        const schemaRoundTrip = SchemaDescriptor.fromJSON(schema.toJSON());
        expect(schemaRoundTrip.oid).toBe(16399);
        expect(schemaRoundTrip.tables.get('items').oid).toBe(16400);

        const indexRoundTrip = IndexDescriptor.fromJSON(index.toJSON());
        expect(indexRoundTrip.oid).toBe(16401);
    });

    test('getObjectByOid provides O(1) lookup and cleans up on DROP_INDEX, DROP_TABLE, DROP_SCHEMA', async () => {
        const s1 = await catalog.createSchema('analytics');
        const t1 = await catalog.createTable('analytics', 'metrics', [
            { name: 'id', dataType: 'INTEGER' },
            { name: 'val', dataType: 'TEXT' }
        ]);
        const idx1 = await catalog.createIndex({
            name: 'idx_metrics_id',
            tableName: 'metrics',
            columns: ['id'],
            schema: 'analytics'
        });
        const idx2 = await catalog.createIndex({
            name: 'idx_metrics_val',
            tableName: 'metrics',
            columns: ['val'],
            schema: 'analytics'
        });

        expect(catalog.getObjectByOid(s1.oid)).toEqual({ type: 'schema', descriptor: s1 });
        expect(catalog.getObjectByOid(t1.oid)).toEqual({ type: 'table', descriptor: t1 });
        expect(catalog.getObjectByOid(idx1.oid)).toEqual({ type: 'index', descriptor: idx1 });
        expect(catalog.getObjectByOid(idx2.oid)).toEqual({ type: 'index', descriptor: idx2 });
        expect(catalog.getObjectByOid(999999)).toBeNull();

        // DROP_INDEX removes only that index
        await catalog.dropIndex('idx_metrics_id', false, 'analytics');
        expect(catalog.getObjectByOid(idx1.oid)).toBeNull();
        expect(catalog.getObjectByOid(idx2.oid)).not.toBeNull();

        // DROP_TABLE removes table and its remaining indexes
        await catalog.dropTable('metrics', false, 'analytics');
        expect(catalog.getObjectByOid(t1.oid)).toBeNull();
        expect(catalog.getObjectByOid(idx2.oid)).toBeNull();
        expect(catalog.getObjectByOid(s1.oid)).not.toBeNull();

        // Recreate table + index, then DROP_SCHEMA cascade removes everything
        const t2 = await catalog.createTable('analytics', 'events', [{ name: 'id', dataType: 'INTEGER' }]);
        const idx3 = await catalog.createIndex({
            name: 'idx_events_id',
            tableName: 'events',
            columns: ['id'],
            schema: 'analytics'
        });
        await catalog.dropSchema('analytics', true);
        expect(catalog.getObjectByOid(s1.oid)).toBeNull();
        expect(catalog.getObjectByOid(t2.oid)).toBeNull();
        expect(catalog.getObjectByOid(idx3.oid)).toBeNull();
    });

    test('OIDs persist and remain monotonic across Catalog restart and MANIFEST replay', async () => {
        const s1 = await catalog.createSchema('billing');
        const t1 = await catalog.createTable('billing', 'invoices', [{ name: 'id', dataType: 'INTEGER' }]);
        const idx1 = await catalog.createIndex({
            name: 'idx_invoices_id',
            tableName: 'invoices',
            columns: ['id'],
            schema: 'billing'
        });
        const tDropped = await catalog.createTable('billing', 'temp_tbl', [{ name: 'id', dataType: 'INTEGER' }]);
        await catalog.dropTable('temp_tbl', false, 'billing');

        const expectedNextOid = catalog.nextOid;
        expect(expectedNextOid).toBe(tDropped.oid + 1);

        await catalog.close();

        const reopened = new Catalog(TEST_DIR);
        await reopened.open();

        expect(reopened.getSchema('public').oid).toBe(PUBLIC_SCHEMA_OID);
        expect(reopened.getSchema('billing').oid).toBe(s1.oid);
        expect(reopened.resolveTable('billing', 'invoices').oid).toBe(t1.oid);
        expect(reopened.getIndex('idx_invoices_id', 'billing').oid).toBe(idx1.oid);
        expect(reopened.getObjectByOid(tDropped.oid)).toBeNull();

        // nextOid must advance past even the dropped table's OID
        expect(reopened.nextOid).toBe(expectedNextOid);

        const tNew = await reopened.createTable('billing', 'payments', [{ name: 'id', dataType: 'INTEGER' }]);
        expect(tNew.oid).toBe(expectedNextOid);
        expect(reopened.getObjectByOid(tNew.oid)).toEqual({ type: 'table', descriptor: tNew });

        await reopened.close();
        catalog = reopened;
    });

    test('MANIFEST compaction preserves live OIDs and monotonic nextOid across restart', async () => {
        const t1 = await catalog.createTable('public', 'keep_me', [{ name: 'id', dataType: 'INTEGER' }]);
        const t2 = await catalog.createTable('public', 'drop_me', [{ name: 'id', dataType: 'INTEGER' }]);
        await catalog.dropTable('drop_me', false, 'public');

        const highWaterMark = catalog.nextOid;
        expect(highWaterMark).toBe(t2.oid + 1);

        await catalog.compactManifest();
        await catalog.close();

        const manifestContent = fs.readFileSync(path.join(TEST_DIR, 'MANIFEST'), 'utf8');
        expect(manifestContent).not.toContain('drop_me');
        expect(manifestContent).toContain('NEXT_OID');

        const reopened = new Catalog(TEST_DIR);
        await reopened.open();

        expect(reopened.getSchema('public').oid).toBe(PUBLIC_SCHEMA_OID);
        expect(reopened.resolveTable('public', 'keep_me').oid).toBe(t1.oid);
        expect(reopened.nextOid).toBe(highWaterMark);

        const t3 = await reopened.createTable('public', 'after_compact', [{ name: 'id', dataType: 'INTEGER' }]);
        expect(t3.oid).toBe(highWaterMark);

        await reopened.close();
        catalog = reopened;
    });

    test('Legacy MANIFEST without OIDs assigns well-known and sequential OIDs on replay', async () => {
        await catalog.close();

        const manifestPath = path.join(TEST_DIR, 'MANIFEST');
        const legacyLines = [
            JSON.stringify({
                type: 'CREATE_TABLE',
                name: 'legacy_tbl',
                columns: [{ name: 'id', dataType: 'INTEGER' }],
                primaryKey: null
            }),
            JSON.stringify({
                type: 'CREATE_INDEX',
                index: { name: 'legacy_idx', tableName: 'legacy_tbl', columns: ['id'], unique: false }
            })
        ].join('\n') + '\n';
        fs.writeFileSync(manifestPath, legacyLines);

        const legacyCatalog = new Catalog(TEST_DIR);
        await legacyCatalog.open();

        expect(legacyCatalog.getSchema('public').oid).toBe(PUBLIC_SCHEMA_OID);
        const tbl = legacyCatalog.resolveTable('public', 'legacy_tbl');
        const idx = legacyCatalog.getIndex('legacy_idx');
        expect(tbl.oid).toBe(FIRST_NORMAL_OID);
        expect(idx.oid).toBe(FIRST_NORMAL_OID + 1);
        expect(legacyCatalog.nextOid).toBe(FIRST_NORMAL_OID + 2);
        expect(legacyCatalog.getObjectByOid(tbl.oid)).toEqual({ type: 'table', descriptor: tbl });
        expect(legacyCatalog.getObjectByOid(idx.oid)).toEqual({ type: 'index', descriptor: idx });

        await legacyCatalog.close();
        catalog = legacyCatalog;
    });
});
