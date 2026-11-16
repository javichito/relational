import fs from 'fs';
import os from 'os';
import path from 'path';
import { Catalog, SystemTables } from '../catalog/index.js';
import parseSql from '../parser/index.js';

describe('Catalog & Execution: Per-Schema Index Namespacing (#169)', () => {
    describe('Catalog unit tests', () => {
        let testDir;
        let catalog;

        beforeEach(async () => {
            testDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-idx-ns-cat-'));
            catalog = new Catalog(testDir);
            await catalog.open();
            await catalog.createSchema('s1');
            await catalog.createSchema('s2');
            await catalog.createTable('s1', 'items', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'val', dataType: 'TEXT' }
            ]);
            await catalog.createTable('s2', 'items', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'val', dataType: 'TEXT' }
            ]);
            await catalog.createTable('public', 'items', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'val', dataType: 'TEXT' }
            ]);
        });

        afterEach(async () => {
            if (catalog && catalog.state !== Catalog.State.CLOSED) {
                await catalog.close();
            }
            fs.rmSync(testDir, { recursive: true, force: true });
        });

        test('allows same-named indexes in different schemas with distinct OIDs', async () => {
            const idx1 = await catalog.createIndex({
                name: 'idx_val',
                tableName: 'items',
                columns: ['val'],
                schema: 's1'
            });
            const idx2 = await catalog.createIndex({
                name: 'idx_val',
                tableName: 'items',
                columns: ['val'],
                schema: 's2'
            });

            expect(idx1.oid).not.toBe(idx2.oid);
            expect(catalog.hasIndex('idx_val', 's1')).toBe(true);
            expect(catalog.hasIndex('idx_val', 's2')).toBe(true);
            expect(catalog.hasIndex('idx_val', 'public')).toBe(false);

            expect(catalog.getIndex('idx_val', 's1')).toEqual(idx1);
            expect(catalog.getIndex('idx_val', 's2')).toEqual(idx2);
            expect(catalog.getIndex('idx_val', 'public')).toBeNull();

            expect(catalog.getObjectByOid(idx1.oid)).toEqual({ type: 'index', descriptor: catalog.getIndex('idx_val', 's1') });
            expect(catalog.getObjectByOid(idx2.oid)).toEqual({ type: 'index', descriptor: catalog.getIndex('idx_val', 's2') });

            expect(catalog.listIndexes()).toHaveLength(2);
            expect(catalog.listIndexes('s1')).toEqual([idx1]);
            expect(catalog.listIndexes('s2')).toEqual([idx2]);

            const sysAll = SystemTables.getIndexesList(catalog);
            expect(sysAll.rows).toHaveLength(2);
        });

        test('rejects duplicate index name within the same schema', async () => {
            await catalog.createIndex({
                name: 'idx_val',
                tableName: 'items',
                columns: ['val'],
                schema: 's1'
            });

            await expect(catalog.createIndex({
                name: 'idx_val',
                tableName: 'items',
                columns: ['val'],
                schema: 's1'
            })).rejects.toThrow('Index idx_val already exists in schema s1');
        });

        test('dropIndex removes only the target schema index and cleans up oidToObject', async () => {
            const idx1 = await catalog.createIndex({
                name: 'idx_val',
                tableName: 'items',
                columns: ['val'],
                schema: 's1'
            });
            const idx2 = await catalog.createIndex({
                name: 'idx_val',
                tableName: 'items',
                columns: ['val'],
                schema: 's2'
            });

            await catalog.dropIndex('idx_val', false, 's1');

            expect(catalog.hasIndex('idx_val', 's1')).toBe(false);
            expect(catalog.hasIndex('idx_val', 's2')).toBe(true);
            expect(catalog.resolveTable('s1', 'items').indexes.has('idx_val')).toBe(false);
            expect(catalog.resolveTable('s2', 'items').indexes.has('idx_val')).toBe(true);
            expect(catalog.getObjectByOid(idx1.oid)).toBeNull();
            expect(catalog.getObjectByOid(idx2.oid)).toEqual({ type: 'index', descriptor: idx2 });
        });

        test('resolveIndexBySearchPath resolves unqualified index names in order', async () => {
            const idxPub = await catalog.createIndex({
                name: 'idx_shared',
                tableName: 'items',
                columns: ['val'],
                schema: 'public'
            });
            const idxS2 = await catalog.createIndex({
                name: 'idx_shared',
                tableName: 'items',
                columns: ['val'],
                schema: 's2'
            });

            const res1 = catalog.resolveIndexBySearchPath('idx_shared', ['s1', 's2', 'public']);
            expect(res1).toEqual({ schema: 's2', index: idxS2 });

            const res2 = catalog.resolveIndexBySearchPath('idx_shared', ['s1', 'public']);
            expect(res2).toEqual({ schema: 'public', index: idxPub });

            const res3 = catalog.resolveIndexBySearchPath('idx_shared', ['s1']);
            expect(res3).toBeNull();
        });

        test('pending ops (BEGIN_CREATE_INDEX / BEGIN_DROP_INDEX) preserve schema across replay and compaction', async () => {
            const idxS1Def = { name: 'idx_pending', tableName: 'items', columns: ['val'], schema: 's1' };
            const idxS2Def = { name: 'idx_pending', tableName: 'items', columns: ['val'], schema: 's2' };

            await catalog.createIndex(idxS2Def);
            await catalog.markIndexPending('idx_pending', 'CREATE', idxS1Def, 's1');
            await catalog.markIndexPending('idx_pending', 'DROP', null, 's2');

            await catalog.compactManifest();
            await catalog.close();

            const reopened = new Catalog(testDir);
            await reopened.open();

            const pending = reopened.getPendingOps();
            expect(pending).toHaveLength(2);
            expect(pending).toEqual(expect.arrayContaining([
                expect.objectContaining({ type: 'CREATE', name: 'idx_pending', schema: 's1' }),
                expect.objectContaining({ type: 'DROP', name: 'idx_pending', schema: 's2' })
            ]));

            // Clearing pending CREATE in s1 leaves pending DROP in s2 untouched
            await reopened.dropIndex('idx_pending', true, 's1');
            expect(reopened.getPendingOps()).toEqual([
                expect.objectContaining({ type: 'DROP', name: 'idx_pending', schema: 's2' })
            ]);

            // Finishing pending DROP in s2 cleans up s2 index and pending op
            await reopened.dropIndex('idx_pending', true, 's2');
            expect(reopened.getPendingOps()).toHaveLength(0);
            expect(reopened.hasIndex('idx_pending', 's2')).toBe(false);

            await reopened.close();
            catalog = reopened;
        });

        test('legacy MANIFEST edits without schema default to public', async () => {
            await catalog.close();

            const manifestPath = path.join(testDir, 'MANIFEST');
            const lines = [
                JSON.stringify({
                    type: 'CREATE_TABLE',
                    name: 'legacy_t',
                    columns: [{ name: 'id', dataType: 'INTEGER' }, { name: 'v', dataType: 'TEXT' }],
                    primaryKey: null
                }),
                JSON.stringify({
                    type: 'CREATE_INDEX',
                    index: { name: 'legacy_idx', tableName: 'legacy_t', columns: ['v'], unique: false }
                }),
                JSON.stringify({
                    type: 'BEGIN_DROP_INDEX',
                    name: 'legacy_idx'
                })
            ].join('\n') + '\n';
            fs.writeFileSync(manifestPath, lines);

            const legacyCatalog = new Catalog(testDir);
            await legacyCatalog.open();

            expect(legacyCatalog.hasIndex('legacy_idx', 'public')).toBe(true);
            expect(legacyCatalog.getPendingOps()).toEqual([
                expect.objectContaining({ type: 'DROP', name: 'legacy_idx', schema: 'public' })
            ]);

            await legacyCatalog.close();
            catalog = legacyCatalog;
        });
    });

    describe('Parser tests for DROP INDEX', () => {
        test('parses schema-qualified and unqualified DROP INDEX statements', () => {
            const qualified = parseSql('DROP INDEX s1.idx_val;');
            expect(qualified).toEqual({
                type: 'DROP_INDEX_STATEMENT',
                schemaName: 's1',
                indexName: 'idx_val',
                ifExists: false
            });

            const qualifiedIfExists = parseSql('DROP INDEX IF EXISTS s2.idx_val;');
            expect(qualifiedIfExists).toEqual({
                type: 'DROP_INDEX_STATEMENT',
                schemaName: 's2',
                indexName: 'idx_val',
                ifExists: true
            });

            const unqualified = parseSql('DROP INDEX idx_val;');
            expect(unqualified).toEqual({
                type: 'DROP_INDEX_STATEMENT',
                schemaName: null,
                indexName: 'idx_val',
                ifExists: false
            });
        });
    });

    describe('Execution Engine SQL integration tests', () => {
        let tempDir;
        let executeSql;
        let shutdown;
        let session;

        async function query(sql, sess = session) {
            const ast = parseSql(sql);
            const raw = await executeSql(ast, sess);
            const jsonStr = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
            return JSON.parse(jsonStr);
        }

        beforeAll(async () => {
            tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-idx-ns-exec-'));
            process.env.DATA_DIR = tempDir;

            const execMod = await import('../execution-engine/index.js');
            executeSql = execMod.default;
            shutdown = execMod.shutdown;

            session = { transaction: null, searchPath: ['public'] };
        });

        afterAll(async () => {
            if (shutdown) {
                await shutdown();
            }
            fs.rmSync(tempDir, { recursive: true, force: true });
        });

        test('CREATE INDEX and DROP INDEX work independently across schemas and search_path', async () => {
            await query('CREATE SCHEMA s1;');
            await query('CREATE SCHEMA s2;');
            await query('CREATE TABLE s1.items (id INTEGER PRIMARY KEY, val TEXT);');
            await query('CREATE TABLE s2.items (id INTEGER PRIMARY KEY, val TEXT);');
            await query('CREATE TABLE public.items (id INTEGER PRIMARY KEY, val TEXT);');

            await query("INSERT INTO s1.items (id, val) VALUES (1, 'alpha');");
            await query("INSERT INTO s2.items (id, val) VALUES (2, 'beta');");
            await query("INSERT INTO public.items (id, val) VALUES (3, 'gamma');");

            // Same index name in s1, s2, and public
            await query('CREATE INDEX idx_val ON s1.items (val);');
            await query('CREATE INDEX idx_val ON s2.items (val);');
            await query('CREATE INDEX idx_val ON public.items (val);');

            // Verify queries using each schema work
            const r1 = await query("SELECT id FROM s1.items WHERE val = 'alpha';");
            expect(r1.rows).toEqual([[1]]);
            const r2 = await query("SELECT id FROM s2.items WHERE val = 'beta';");
            expect(r2.rows).toEqual([[2]]);

            // DROP INDEX schema.idx drops only that schema's index
            await query('DROP INDEX s1.idx_val;');
            await expect(query('DROP INDEX s1.idx_val;')).rejects.toThrow('Index s1.idx_val doesn\'t exist');

            // s2.idx_val and public.idx_val are still intact
            const r2After = await query("SELECT id FROM s2.items WHERE val = 'beta';");
            expect(r2After.rows).toEqual([[2]]);

            // Unqualified DROP INDEX resolves via search_path (s2 first, then public)
            const customSession = { transaction: null, searchPath: ['s2', 'public'] };
            await query('DROP INDEX idx_val;', customSession);
            // s2.idx_val is now gone, while public.idx_val remains
            await expect(query('DROP INDEX s2.idx_val;')).rejects.toThrow('Index s2.idx_val doesn\'t exist');

            // Unqualified DROP INDEX with default search_path ['public'] drops public.idx_val
            await query('DROP INDEX idx_val;');
            await expect(query('DROP INDEX public.idx_val;')).rejects.toThrow('Index public.idx_val doesn\'t exist');
        });
    });
});
