import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { IndexManager } from '../storage/lsm/IndexManager.js';
import { Catalog } from '../catalog/Catalog.js';
import {
    buildRowKey,
    buildRowScanRange,
    isLegacyRowKey,
    parseRowKey,
    resolveSchemaAndName
} from '../storage/lsm/keyUtils.js';
import { migrateLegacyRowKeys, ROW_SCHEMA_MIGRATION_ID } from '../storage/lsm/keyMigration.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const TEST_DIR = path.join(__dirname, '../data_storage_schema_test');

describe('Storage Layer Schema Namespacing (Phase 4)', () => {
    beforeEach(() => {
        if (fs.existsSync(TEST_DIR)) {
            fs.rmSync(TEST_DIR, { recursive: true, force: true });
        }
    });

    afterEach(() => {
        if (fs.existsSync(TEST_DIR)) {
            fs.rmSync(TEST_DIR, { recursive: true, force: true });
        }
    });

    describe('keyUtils', () => {
        test('resolveSchemaAndName defaults to public when unqualified', () => {
            expect(resolveSchemaAndName('users')).toEqual({
                schemaName: 'public',
                name: 'users',
                qualifiedName: 'public.users'
            });
            expect(resolveSchemaAndName('users', 'sales')).toEqual({
                schemaName: 'sales',
                name: 'users',
                qualifiedName: 'sales.users'
            });
            expect(resolveSchemaAndName('sales.users', 'public')).toEqual({
                schemaName: 'sales',
                name: 'users',
                qualifiedName: 'sales.users'
            });
        });

        test('buildRowKey and buildRowScanRange produce schema-qualified keys', () => {
            expect(buildRowKey('users', 'pk1')).toBe('row:public.users:pk1');
            expect(buildRowKey('users', 'pk1', 'sales')).toBe('row:sales.users:pk1');
            expect(buildRowKey('sales.users', 'pk1')).toBe('row:sales.users:pk1');

            expect(buildRowScanRange('users')).toEqual({
                startKey: 'row:public.users:',
                endKey: 'row:public.users:~'
            });
            expect(buildRowScanRange('users', 'sales')).toEqual({
                startKey: 'row:sales.users:',
                endKey: 'row:sales.users:~'
            });
        });

        test('parseRowKey and isLegacyRowKey distinguish legacy vs namespaced keys', () => {
            expect(isLegacyRowKey('row:users:pk1')).toBe(true);
            expect(isLegacyRowKey('row:public.users:pk1')).toBe(false);
            expect(isLegacyRowKey('row:sales.users:a:b')).toBe(false);
            expect(isLegacyRowKey('idx:users:pk1')).toBe(false);

            expect(parseRowKey('row:users:pk:1')).toEqual({
                schemaName: null,
                tableName: 'users',
                encodedPk: 'pk:1'
            });
            expect(parseRowKey('row:sales.users:pk:1')).toEqual({
                schemaName: 'sales',
                tableName: 'users',
                encodedPk: 'pk:1'
            });
        });
    });

    describe('LSM row key isolation across schemas', () => {
        test('same table name and PK in different schemas do not collide', async () => {
            const lsm = new LSMTree(TEST_DIR);
            await lsm.open();

            try {
                await lsm.put(buildRowKey('users', '001', 'public'), [1, 'public-alice']);
                await lsm.put(buildRowKey('users', '001', 'sales'), [1, 'sales-bob']);
                await lsm.put(buildRowKey('users', '002', 'sales'), [2, 'sales-carol']);

                expect(await lsm.get(buildRowKey('users', '001', 'public'))).toEqual([1, 'public-alice']);
                expect(await lsm.get(buildRowKey('users', '001', 'sales'))).toEqual([1, 'sales-bob']);

                const publicRows = [];
                const publicRange = buildRowScanRange('users', 'public');
                for await (const entry of lsm.scan(publicRange.startKey, publicRange.endKey)) {
                    publicRows.push(entry);
                }
                expect(publicRows).toHaveLength(1);
                expect(publicRows[0].value).toEqual([1, 'public-alice']);

                const salesRows = [];
                const salesRange = buildRowScanRange('users', 'sales');
                for await (const entry of lsm.scan(salesRange.startKey, salesRange.endKey)) {
                    salesRows.push(entry);
                }
                expect(salesRows).toHaveLength(2);
                expect(salesRows.map(r => r.value)).toEqual([
                    [1, 'sales-bob'],
                    [2, 'sales-carol']
                ]);
            } finally {
                await lsm.close();
            }
        });
    });

    describe('Index storage directory layout and IndexManager', () => {
        test('creates schema-qualified index directories and isolates same-named indexes', async () => {
            const lsm = new LSMTree(TEST_DIR);
            await lsm.open();
            const catalog = new Catalog(TEST_DIR);
            await catalog.open();
            const indexManager = new IndexManager(TEST_DIR);

            try {
                await catalog.createSchema('sales');
                const publicTable = await catalog.createTable('public', 'users', [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'email', dataType: 'TEXT' }
                ]);
                const salesTable = await catalog.createTable('sales', 'users', [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'email', dataType: 'TEXT' }
                ]);

                await lsm.put(buildRowKey('users', '1', 'public'), [1, 'alice@public.test']);
                await lsm.put(buildRowKey('users', '1', 'sales'), [1, 'bob@sales.test']);

                await indexManager.init(catalog.tables);

                // Omit schema on public indexDef to verify default 'public' fallback
                const publicIdx = await indexManager.createIndex({
                    name: 'idx_email',
                    tableName: 'users',
                    columns: ['email'],
                    unique: true
                }, publicTable, lsm);

                const salesIdx = await indexManager.createIndex({
                    name: 'idx_email',
                    tableName: 'users',
                    schema: 'sales',
                    columns: ['email'],
                    unique: true
                }, salesTable, lsm);

                expect(fs.existsSync(path.join(TEST_DIR, 'indexes', 'public.idx_email'))).toBe(true);
                expect(fs.existsSync(path.join(TEST_DIR, 'indexes', 'sales.idx_email'))).toBe(true);
                expect(publicIdx.directory).toBe(path.join(TEST_DIR, 'indexes', 'public.idx_email'));
                expect(salesIdx.directory).toBe(path.join(TEST_DIR, 'indexes', 'sales.idx_email'));

                // Grouped entries use schema-qualified keys
                const pubGrouped = indexManager.buildInsertEntriesGrouped([2, 'c@public.test'], '2', publicTable, 'users');
                expect([...pubGrouped.keys()]).toEqual(['idx:public.idx_email']);

                const salesGrouped = indexManager.buildInsertEntriesGrouped([2, 'c@sales.test'], '2', salesTable, 'sales.users');
                expect([...salesGrouped.keys()]).toEqual(['idx:sales.idx_email']);

                // Flat delete entries work for both schemas
                expect(indexManager.buildDeleteEntries([1, 'alice@public.test'], '1', publicTable, 'users')).toHaveLength(1);
                expect(indexManager.buildDeleteEntries([1, 'bob@sales.test'], '1', salesTable, 'users', 'sales')).toHaveLength(1);

                // Lookup by index resolves to the correct schema's primary rows
                const foundPublic = [];
                for await (const r of indexManager.lookupByIndex(publicIdx, 'alice@public.test', publicTable, 'users', lsm)) {
                    foundPublic.push(r);
                }
                expect(foundPublic).toEqual([[1, 'alice@public.test']]);

                const foundSales = [];
                for await (const r of indexManager.lookupByIndex(salesIdx, 'bob@sales.test', salesTable, 'users', lsm, 'sales')) {
                    foundSales.push(r);
                }
                expect(foundSales).toEqual([[1, 'bob@sales.test']]);

                // Persist index metadata in catalog and verify IndexManager.init reloads both schemas
                await indexManager.createIndex({ name: 'idx_pub_email', tableName: 'users', columns: ['email'], unique: true }, publicTable, lsm);
                await indexManager.createIndex({ name: 'idx_sales_email', tableName: 'users', schema: 'sales', columns: ['email'], unique: true }, salesTable, lsm);
                await catalog.createIndex({ name: 'idx_pub_email', tableName: 'users', columns: ['email'], unique: true });
                await catalog.createIndex({ name: 'idx_sales_email', tableName: 'users', schema: 'sales', columns: ['email'], unique: true });

                await indexManager.close();
                const reopenedManager = new IndexManager(TEST_DIR);
                await reopenedManager.init(catalog.tables);
                expect(reopenedManager.getIndex('idx_pub_email')).toBeDefined();
                expect(reopenedManager.getIndex('idx_sales_email', 'sales')).toBeDefined();
                expect(reopenedManager.getIndexesForTable('users')).toHaveLength(1);
                expect(reopenedManager.getIndexesForTable('users', 'sales')).toHaveLength(1);
                await reopenedManager.close();
            } finally {
                if (indexManager.state !== 'CLOSED') {
                    await indexManager.close();
                }
                await catalog.close();
                await lsm.close();
            }
        });
    });

    describe('Legacy row key migration', () => {
        test('migrates legacy keys in batches, records in MANIFEST, and is idempotent', async () => {
            const lsm = new LSMTree(TEST_DIR);
            await lsm.open();
            const catalog = new Catalog(TEST_DIR);
            await catalog.open();

            try {
                // Seed 120 legacy keys across both SSTable and MemTable, plus 1 already-namespaced key
                for (let i = 0; i < 60; i++) {
                    await lsm.put(`row:items:${String(i).padStart(4, '0')}`, [i, `item-${i}`]);
                }
                await lsm.checkpoint();

                for (let i = 60; i < 120; i++) {
                    await lsm.put(`row:items:${String(i).padStart(4, '0')}`, [i, `item-${i}`]);
                }
                await lsm.put('row:sales.orders:0001', [1, 'already-namespaced']);

                expect(catalog.isMigrationComplete(ROW_SCHEMA_MIGRATION_ID)).toBe(false);

                // First run with small batchSize to exercise multi-batch pagination
                const res1 = await migrateLegacyRowKeys(lsm, catalog, { batchSize: 25 });
                expect(res1).toEqual({ migratedCount: 120, skipped: false });
                expect(catalog.isMigrationComplete(ROW_SCHEMA_MIGRATION_ID)).toBe(true);

                // Verify old keys are gone and new keys exist
                for (let i = 0; i < 120; i++) {
                    const pk = String(i).padStart(4, '0');
                    expect(await lsm.get(`row:items:${pk}`)).toBeNull();
                    expect(await lsm.get(`row:public.items:${pk}`)).toEqual([i, `item-${i}`]);
                }
                // Namespaced key untouched
                expect(await lsm.get('row:sales.orders:0001')).toEqual([1, 'already-namespaced']);

                // Verify idempotency when forced
                const resForced = await migrateLegacyRowKeys(lsm, catalog, { force: true });
                expect(resForced).toEqual({ migratedCount: 0, skipped: false });

                // Reopen catalog + LSM from disk: MANIFEST should skip migration immediately
                await catalog.close();
                await lsm.close();

                const lsm2 = new LSMTree(TEST_DIR);
                await lsm2.open();
                const catalog2 = new Catalog(TEST_DIR);
                await catalog2.open();

                expect(catalog2.isMigrationComplete(ROW_SCHEMA_MIGRATION_ID)).toBe(true);
                const res2 = await migrateLegacyRowKeys(lsm2, catalog2);
                expect(res2).toEqual({ migratedCount: 0, skipped: true });
                expect(await lsm2.get('row:public.items:0000')).toEqual([0, 'item-0']);
                expect(await lsm2.get('row:public.items:0119')).toEqual([119, 'item-119']);

                await catalog2.close();
                await lsm2.close();
            } finally {
                if (catalog.state !== Catalog.State.CLOSED) {
                    await catalog.close();
                }
                await lsm.close().catch(() => {});
            }
        });
    });
});
