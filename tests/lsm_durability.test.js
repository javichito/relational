import fs from 'fs';
import os from 'os';
import path from 'path';
import { jest } from '@jest/globals';
import { LSMTree, MAX_IMMUTABLE_MEMTABLES } from '../storage/lsm/LSMTree.js';
import { MemTable } from '../storage/lsm/MemTable.js';
import { UnifiedWal, UNIFIED_WAL_FILENAME } from '../storage/lsm/UnifiedWal.js';
import { Wal } from '../storage/lsm/Wal.js';
import { SSTable } from '../storage/lsm/SSTable.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import { MANIFEST_FILENAME } from '../storage/lsm/VersionSet.js';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';

describe('LSM Storage Durability, WAL Isolation, Immutable MemTables & Manifest (#52, #57)', () => {
    let tempDir;

    beforeEach(() => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-lsm-durability-'));
    });

    afterEach(() => {
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('1. WAL Isolation, UnifiedWal Checkpoints & Failure Safety', () => {
        test('Primary LSM flush does NOT truncate unified.log while secondary index memtable is unflushed, and crash recovery restores index data', async () => {
            const dbDir = path.join(tempDir, 'db');
            const idxDir = path.join(dbDir, 'indexes', 'public.idx_email');

            const primaryLsm = new LSMTree(dbDir, { externalWal: true });
            const indexLsm = new LSMTree(idxDir, { externalWal: true });
            await primaryLsm.open();
            await indexLsm.open();

            const unifiedWal = new UnifiedWal(dbDir);
            unifiedWal.register('primary', primaryLsm);
            unifiedWal.register('idx:public.idx_email', indexLsm);
            await unifiedWal.open();

            // Verify unified.log is created and no colliding memtable.log exists in dbDir
            expect(fs.existsSync(path.join(dbDir, UNIFIED_WAL_FILENAME))).toBe(true);
            expect(fs.existsSync(path.join(dbDir, 'memtable.log'))).toBe(false);

            await unifiedWal.multiLSMBatch(new Map([
                ['primary', [
                    { type: 'put', key: 'row:public.users:1', value: [1, 'alice@example.com'] },
                    { type: 'put', key: 'row:public.users:2', value: [2, 'bob@example.com'] }
                ]],
                ['idx:public.idx_email', [
                    { type: 'put', key: 'idx:idx_email|alice|1', value: {} },
                    { type: 'put', key: 'idx:idx_email|bob|2', value: {} }
                ]]
            ]));

            const walPath = path.join(dbDir, UNIFIED_WAL_FILENAME);
            const walSizeBefore = fs.statSync(walPath).size;
            expect(walSizeBefore).toBeGreaterThan(0);

            // Flush ONLY primary LSM (simulating background threshold flush while index memtable is still in memory)
            await primaryLsm.flush();

            // Primary has an SSTable on disk, index does NOT, and unified.log MUST NOT be truncated!
            expect(primaryLsm.sstables.length).toBe(1);
            expect(indexLsm.sstables.length).toBe(0);
            expect(fs.statSync(walPath).size).toBe(walSizeBefore);
            expect(fs.existsSync(path.join(dbDir, 'memtable.log'))).toBe(false);
            expect(fs.existsSync(path.join(idxDir, 'memtable.log'))).toBe(false);

            // Simulate sudden crash (close handles directly without graceful UnifiedWal.close() flush)
            await unifiedWal.wal.close();
            await primaryLsm.close();
            await indexLsm.close();

            // Crash recovery: reopen primary, index, and UnifiedWal
            const recoveredPrimary = new LSMTree(dbDir, { externalWal: true });
            const recoveredIndex = new LSMTree(idxDir, { externalWal: true });
            await recoveredPrimary.open();
            await recoveredIndex.open();

            const recoveredWal = new UnifiedWal(dbDir);
            recoveredWal.register('primary', recoveredPrimary);
            recoveredWal.register('idx:public.idx_email', recoveredIndex);
            await recoveredWal.open();

            try {
                expect(await recoveredPrimary.get('row:public.users:1')).toEqual([1, 'alice@example.com']);
                expect(await recoveredPrimary.get('row:public.users:2')).toEqual([2, 'bob@example.com']);
                expect(await recoveredIndex.get('idx:idx_email|alice|1')).toEqual({});
                expect(await recoveredIndex.get('idx:idx_email|bob|2')).toEqual({});
            } finally {
                await recoveredWal.close();
                await recoveredPrimary.close();
                await recoveredIndex.close();
            }
        });

        test('Primary LSM checkpoint() coordinates UnifiedWal.checkpointAll(), refusing to truncate if any secondary index flush fails', async () => {
            const dbDir = path.join(tempDir, 'db_cp');
            const idxDir = path.join(dbDir, 'indexes', 'public.idx_name');

            const primaryLsm = new LSMTree(dbDir, { externalWal: true });
            const indexLsm = new LSMTree(idxDir, { externalWal: true });
            await primaryLsm.open();
            await indexLsm.open();

            const unifiedWal = new UnifiedWal(dbDir);
            unifiedWal.register('primary', primaryLsm);
            unifiedWal.register('idx:public.idx_name', indexLsm);
            await unifiedWal.open();

            await unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: 'row:1', value: [1, 'Ada'] }]],
                ['idx:public.idx_name', [{ type: 'put', key: 'idx:Ada|1', value: {} }]]
            ]));

            const walPath = path.join(dbDir, UNIFIED_WAL_FILENAME);
            const walSizeBefore = fs.statSync(walPath).size;
            expect(walSizeBefore).toBeGreaterThan(0);

            // Inject a failure in secondary index flush during primaryLsm.checkpoint()
            const originalIndexFlush = indexLsm.flush.bind(indexLsm);
            indexLsm.flush = async () => {
                throw new Error('Simulated disk full on secondary index');
            };

            await expect(primaryLsm.checkpoint()).rejects.toThrow(/Refusing to truncate WAL/);
            // unified.log MUST remain intact because secondary index flush failed
            expect(fs.statSync(walPath).size).toBe(walSizeBefore);

            // Restore index flush and run checkpoint again — both LSMs flush and unified.log truncates
            indexLsm.flush = originalIndexFlush;
            await primaryLsm.checkpoint();

            expect(primaryLsm.sstables.length).toBeGreaterThanOrEqual(1);
            expect(indexLsm.sstables.length).toBe(1);
            expect(fs.statSync(walPath).size).toBe(0);

            await unifiedWal.close();
            await primaryLsm.close();
            await indexLsm.close();
        });

        test('SSTableBuilder.build cleans up .tmp artifact on error without creating target .sst', async () => {
            const sstPath = path.join(tempDir, '000010.sst');
            async function* failingIterator() {
                yield { key: 'a', value: 1 };
                throw new Error('Iterator boom');
            }

            await expect(SSTableBuilder.build(failingIterator(), sstPath)).rejects.toThrow('Iterator boom');
            expect(fs.existsSync(sstPath)).toBe(false);
            expect(fs.existsSync(`${sstPath}.tmp`)).toBe(false);
        });

        test('UnifiedWal.close() refuses to truncate unified.log when an LSM flush fails and preserves crash recoverability', async () => {
            const dbDir = path.join(tempDir, 'db_close_fail');
            const idxDir = path.join(dbDir, 'indexes', 'public.idx_fail');

            const primaryLsm = new LSMTree(dbDir, { externalWal: true });
            const indexLsm = new LSMTree(idxDir, { externalWal: true });
            await primaryLsm.open();
            await indexLsm.open();

            const unifiedWal = new UnifiedWal(dbDir);
            unifiedWal.register('primary', primaryLsm);
            unifiedWal.register('idx:public.idx_fail', indexLsm);
            await unifiedWal.open();

            await unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: 'k1', value: 'primaryVal' }]],
                ['idx:public.idx_fail', [{ type: 'put', key: 'i1', value: 'indexVal' }]]
            ]));

            const walPath = path.join(dbDir, UNIFIED_WAL_FILENAME);
            const sizeBeforeClose = fs.statSync(walPath).size;
            expect(sizeBeforeClose).toBeGreaterThan(0);

            // Make indexLsm.flush reject during UnifiedWal.close()
            indexLsm.flush = async () => {
                throw new Error('Injected shutdown flush error');
            };

            await expect(unifiedWal.close()).rejects.toThrow(/Refusing to truncate WAL/);
            expect(unifiedWal.state).toBe('CLOSED');
            expect(fs.statSync(walPath).size).toBe(sizeBeforeClose);

            await primaryLsm.close();
            await indexLsm.close();

            // Restart and verify full recovery from preserved unified.log
            const p2 = new LSMTree(dbDir, { externalWal: true });
            const i2 = new LSMTree(idxDir, { externalWal: true });
            await p2.open();
            await i2.open();
            const wal2 = new UnifiedWal(dbDir);
            wal2.register('primary', p2);
            wal2.register('idx:public.idx_fail', i2);
            await wal2.open();

            try {
                expect(await p2.get('k1')).toBe('primaryVal');
                expect(await i2.get('i1')).toBe('indexVal');
            } finally {
                await wal2.close();
                await p2.close();
                await i2.close();
            }
        });

        test('UnifiedWal.open() smoothly migrates legacy memtable.log when primary LSM uses externalWal', async () => {
            const dbDir = path.join(tempDir, 'db_legacy_migrate');
            const idxDir = path.join(dbDir, 'indexes', 'public.idx_mig');
            fs.mkdirSync(dbDir, { recursive: true });

            // Simulate pre-upgrade WAL data sitting in dbDir/memtable.log
            const legacyWal = new Wal(dbDir, 'memtable.log');
            await legacyWal.open();
            await legacyWal.appendMultiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: 'legacy_k', value: { ok: true } }]],
                ['idx:public.idx_mig', [{ type: 'put', key: 'legacy_idx', value: 'legacy_k' }]]
            ]));
            await legacyWal.close();

            const primaryLsm = new LSMTree(dbDir, { externalWal: true });
            const indexLsm = new LSMTree(idxDir, { externalWal: true });
            await primaryLsm.open();
            await indexLsm.open();

            const unifiedWal = new UnifiedWal(dbDir);
            unifiedWal.register('primary', primaryLsm);
            unifiedWal.register('idx:public.idx_mig', indexLsm);
            await unifiedWal.open();

            try {
                expect(await primaryLsm.get('legacy_k')).toEqual({ ok: true });
                expect(await indexLsm.get('legacy_idx')).toBe('legacy_k');
                // Migrated legacy memtable.log is removed once flushed to SSTables
                expect(fs.existsSync(path.join(dbDir, 'memtable.log'))).toBe(false);
            } finally {
                await unifiedWal.close();
                await primaryLsm.close();
                await indexLsm.close();
            }
        });

        test('DatabaseManager initializes primary LSM with externalWal, writes only unified.log, and coordinates checkpoint across secondary indexes', async () => {
            const clusterDir = path.join(tempDir, 'cluster_dbm');
            const mgr1 = new DatabaseManager(clusterDir);
            await mgr1.open();

            const ctx = mgr1.getDatabase(DEFAULT_DATABASE);
            expect(fs.existsSync(path.join(clusterDir, UNIFIED_WAL_FILENAME))).toBe(true);
            expect(fs.existsSync(path.join(clusterDir, 'memtable.log'))).toBe(false);

            const table = await ctx.catalog.createTable('public', 'users', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'email', dataType: 'TEXT' }
            ]);
            const idxDef = { name: 'idx_users_email', tableName: 'users', schema: 'public', columns: ['email'], unique: true };
            const index = await ctx.indexManager.createIndex(idxDef, table, ctx.lsm);
            ctx.unifiedWal.register('idx:public.idx_users_email', index.lsm);
            await ctx.catalog.createIndex(idxDef);

            const idxEntries = ctx.indexManager.buildInsertEntriesGrouped([1, 'alice@db.test'], '1', table, 'users');
            const batch = new Map([
                ['primary', [{ type: 'put', key: 'row:public.users:1', value: [1, 'alice@db.test'] }]],
                ...idxEntries
            ]);
            await ctx.unifiedWal.multiLSMBatch(batch);

            const walPath = path.join(clusterDir, UNIFIED_WAL_FILENAME);
            expect(fs.statSync(walPath).size).toBeGreaterThan(0);
            expect(fs.existsSync(path.join(clusterDir, 'memtable.log'))).toBe(false);

            // Calling primary lsm.checkpoint() (as SQL CHECKPOINT does) flushes BOTH primary and secondary index
            await ctx.lsm.checkpoint();
            expect(fs.statSync(walPath).size).toBe(0);
            expect(ctx.lsm.sstables.length).toBeGreaterThanOrEqual(1);
            expect(index.lsm.sstables.length).toBe(1);

            await mgr1.closeAll();

            // Reopen and verify both primary row and secondary index survived cleanly
            const mgr2 = new DatabaseManager(clusterDir);
            await mgr2.open();
            try {
                const ctx2 = mgr2.getDatabase(DEFAULT_DATABASE);
                expect(await ctx2.lsm.get('row:public.users:1')).toEqual([1, 'alice@db.test']);
                const idx2 = ctx2.indexManager.getIndex('idx_users_email', 'public');
                const found = [];
                for await (const row of ctx2.indexManager.lookupByIndex(idx2, 'alice@db.test', ctx2.catalog.resolveTable('public', 'users'), 'users', ctx2.lsm)) {
                    found.push(row);
                }
                expect(found).toEqual([[1, 'alice@db.test']]);
            } finally {
                await mgr2.closeAll();
            }
        });
    });

    describe('2. Immutable MemTable Double-Buffering, Visibility & Backpressure', () => {
        test('MemTable.freeze() rejects all mutating operations while allowing reads', async () => {
            const mt = new MemTable(tempDir, { disableWal: true });
            await mt.put('a', 1);
            mt.freeze();

            expect(mt.get('a')).toBe(1);
            expect([...mt.iterator()]).toEqual([{ key: 'a', value: 1 }]);
            await expect(mt.put('b', 2)).rejects.toThrow(/frozen/i);
            await expect(mt.delete('a')).rejects.toThrow(/frozen/i);
            await expect(mt.batchPut([{ type: 'put', key: 'c', value: 3 }])).rejects.toThrow(/frozen/i);
            await expect(mt.clear()).rejects.toThrow(/frozen/i);
        });

        test('Concurrent writes during async flush are never lost and reads have zero visibility gaps', async () => {
            const lsmDir = path.join(tempDir, 'lsm_double_buf');
            const lsm = new LSMTree(lsmDir);
            await lsm.open();

            const originalBuild = SSTableBuilder.build;
            let releaseBuild;
            const buildEntered = new Promise((resolve) => {
                SSTableBuilder.build = async (iter, filePath) => {
                    resolve();
                    await new Promise((r) => {
                        releaseBuild = r;
                    });
                    return originalBuild.call(SSTableBuilder, iter, filePath);
                };
            });

            try {
                await lsm.put('k1', 'v1');
                await lsm.put('k2', 'v2');

                // Kick off flush (synchronously freezes activeMemtable and swaps in a fresh one)
                const flushPromise = lsm.checkpoint();
                await buildEntered;

                // While SSTable is mid-build: frozen memtable is in immutableMemtables, NOT yet in sstables
                expect(lsm.immutableMemtables.length).toBe(1);
                expect(lsm.sstables.length).toBe(0);

                // Reads MUST still see k1 and k2 (zero visibility hole)
                expect(await lsm.get('k1')).toBe('v1');
                expect(await lsm.get('k2')).toBe('v2');

                // Concurrent writes land safely in the fresh activeMemtable without blocking
                await lsm.put('k2', 'v2_updated');
                await lsm.put('k3', 'v3_concurrent');

                // Reads and scans see activeMemtable overriding immutableMemtable
                expect(await lsm.get('k1')).toBe('v1');
                expect(await lsm.get('k2')).toBe('v2_updated');
                expect(await lsm.get('k3')).toBe('v3_concurrent');

                const midScan = [];
                for await (const entry of lsm.scan('k0', 'k9')) {
                    midScan.push(entry);
                }
                expect(midScan).toEqual([
                    { key: 'k1', value: 'v1' },
                    { key: 'k2', value: 'v2_updated' },
                    { key: 'k3', value: 'v3_concurrent' }
                ]);

                // Let the SSTable build complete
                releaseBuild();
                await flushPromise;

                expect(lsm.immutableMemtables.length).toBe(0);
                expect(lsm.sstables.length).toBe(1);

                // All data remains intact after flush completes
                expect(await lsm.get('k1')).toBe('v1');
                expect(await lsm.get('k2')).toBe('v2_updated');
                expect(await lsm.get('k3')).toBe('v3_concurrent');

                // Close WITHOUT flushing k2_updated/k3 — standalone WAL must NOT have been
                // truncated while activeMemtable held concurrent writes!
                await lsm.close();

                const reopened = new LSMTree(lsmDir);
                await reopened.open();
                try {
                    expect(await reopened.get('k1')).toBe('v1');
                    expect(await reopened.get('k2')).toBe('v2_updated');
                    expect(await reopened.get('k3')).toBe('v3_concurrent');
                } finally {
                    await reopened.close();
                }
            } finally {
                SSTableBuilder.build = originalBuild;
            }
        });

        test('Enforces MAX_IMMUTABLE_MEMTABLES backpressure and flushes immutable memtables in FIFO order', async () => {
            const lsmDir = path.join(tempDir, 'lsm_backpressure');
            const lsm = new LSMTree(lsmDir);
            await lsm.open();

            const originalBuild = SSTableBuilder.build;
            const buildGates = [];
            SSTableBuilder.build = async (iter, filePath) => {
                await new Promise((resolve) => {
                    buildGates.push(resolve);
                });
                return originalBuild.call(SSTableBuilder, iter, filePath);
            };

            try {
                // Fill queue to MAX_IMMUTABLE_MEMTABLES with distinct versions of the same key
                const flushPromises = [];
                for (let i = 1; i <= MAX_IMMUTABLE_MEMTABLES; i++) {
                    await lsm.put('shared', `v${i}`);
                    lsm.freezeActiveMemtable();
                    flushPromises.push(lsm._ensureFlushLoop());
                }

                expect(lsm.immutableMemtables.length).toBe(MAX_IMMUTABLE_MEMTABLES);
                expect(await lsm.get('shared')).toBe(`v${MAX_IMMUTABLE_MEMTABLES}`);

                // Next write must pause on backpressure until an immutable slot frees up
                let writeCompleted = false;
                const blockedWrite = lsm.put('shared', 'v_after_backpressure').then(() => {
                    writeCompleted = true;
                });

                await new Promise(r => setTimeout(r, 25));
                expect(writeCompleted).toBe(false);

                // Release all queued builds in order
                while (lsm.immutableMemtables.length > 0 || !writeCompleted) {
                    if (buildGates.length > 0) {
                        const release = buildGates.shift();
                        release();
                    }
                    await new Promise(r => setTimeout(r, 10));
                }

                await Promise.all([...flushPromises, blockedWrite]);
                expect(writeCompleted).toBe(true);

                // Verify FIFO flush ordering: the 4 flushed SSTables have IDs [4, 3, 2, 1]
                // with newest value v4 in SSTable 4 and oldest value v1 in SSTable 1.
                expect(lsm.sstables.map(s => s.id)).toEqual([4, 3, 2, 1]);
                expect(await lsm.sstables[0].get('shared')).toBe(`v${MAX_IMMUTABLE_MEMTABLES}`);
                expect(await lsm.sstables[3].get('shared')).toBe('v1');
                expect(await lsm.get('shared')).toBe('v_after_backpressure');

                // Restore real builder before final flush
                SSTableBuilder.build = originalBuild;
                await lsm.flushLocal();
                await lsm.close();

                const reopened = new LSMTree(lsmDir);
                await reopened.open();
                try {
                    expect(await reopened.get('shared')).toBe('v_after_backpressure');
                } finally {
                    await reopened.close();
                }
            } finally {
                SSTableBuilder.build = originalBuild;
                while (buildGates.length > 0) {
                    buildGates.shift()();
                }
            }
        });
    });

    describe('3. Crash-Safe LSM_MANIFEST, Orphan & Temp Cleanup, and Numeric Ordering', () => {
        test('Cleans up leftover .sst.tmp and orphaned un-manifested .sst files on open without resurrecting deleted keys', async () => {
            const lsmDir = path.join(tempDir, 'lsm_orphans');
            const lsm = new LSMTree(lsmDir);
            await lsm.open();

            await lsm.put('live_key', 'alive');
            await lsm.put('deleted_key', 'zombie');
            await lsm.checkpoint();

            await lsm.delete('deleted_key');
            await lsm.checkpoint();

            // Compact so deleted_key tombstone is dropped and only compacted SSTable is in LSM_MANIFEST
            await lsm.compact();
            expect(lsm.sstables.length).toBe(1);
            const liveSstName = path.basename(lsm.sstables[0].filePath);
            await lsm.close();

            // Plant a corrupt .sst.tmp file (crash mid-build)
            const tmpFile = path.join(lsmDir, '000099.sst.tmp');
            fs.writeFileSync(tmpFile, Buffer.from('corrupt partial sstable bytes'));

            // Plant an orphaned .sst file (simulates crash after COMPACT manifest commit before unlinking old SSTable)
            const orphanSstPath = path.join(lsmDir, '000050.sst');
            await SSTableBuilder.build([{ key: 'deleted_key', value: 'resurrected_zombie' }], orphanSstPath);

            // Plant a truncated tail line in LSM_MANIFEST (simulates power loss mid-append)
            const manifestPath = path.join(lsmDir, MANIFEST_FILENAME);
            fs.appendFileSync(manifestPath, '{"type":"ADD","id":999');

            const reopened = new LSMTree(lsmDir);
            await reopened.open();
            try {
                expect(fs.existsSync(tmpFile)).toBe(false);
                expect(fs.existsSync(orphanSstPath)).toBe(false);
                expect(fs.existsSync(path.join(lsmDir, liveSstName))).toBe(true);

                // Deleted key MUST NOT be resurrected by the orphaned SSTable!
                expect(await reopened.get('deleted_key')).toBeNull();
                expect(await reopened.get('live_key')).toBe('alive');

                // Verify LSM_MANIFEST self-healed and accepts new flushes cleanly
                await reopened.put('post_recovery', 'ok');
                await reopened.checkpoint();
            } finally {
                await reopened.close();
            }

            const reopened2 = new LSMTree(lsmDir);
            await reopened2.open();
            try {
                expect(await reopened2.get('post_recovery')).toBe('ok');
                expect(await reopened2.get('deleted_key')).toBeNull();
            } finally {
                await reopened2.close();
            }
        });

        test('LSM_MANIFEST compacts cleanly once edit count exceeds threshold', async () => {
            const lsmDir = path.join(tempDir, 'lsm_manifest_compact');
            const lsm = new LSMTree(lsmDir, { manifestCompactThreshold: 5 });
            await lsm.open();

            for (let i = 1; i <= 7; i++) {
                await lsm.put(`k${i}`, i);
                await lsm.checkpoint();
            }

            const manifestLines = fs.readFileSync(path.join(lsmDir, MANIFEST_FILENAME), 'utf8').trim().split('\n');
            // Compacted at edit 5 to 1 SNAPSHOT line, then 2 more ADD edits => 3 lines total (< 7)
            expect(manifestLines.length).toBeLessThan(7);
            expect(JSON.parse(manifestLines[0]).type).toBe('SNAPSHOT');

            await lsm.close();

            const reopened = new LSMTree(lsmDir);
            await reopened.open();
            try {
                for (let i = 1; i <= 7; i++) {
                    expect(await reopened.get(`k${i}`)).toBe(i);
                }
            } finally {
                await reopened.close();
            }
        });

        test('Numeric SSTable ID ordering works correctly across 999999 -> 1000000 boundary', async () => {
            const lsmDir = path.join(tempDir, 'lsm_numeric_ids');
            const lsm = new LSMTree(lsmDir);
            await lsm.open();

            lsm.nextSstId = 999999;
            await lsm.put('version_key', 'from_999999');
            await lsm.checkpoint();

            await lsm.put('version_key', 'from_1000000');
            await lsm.checkpoint();

            expect(fs.existsSync(path.join(lsmDir, '999999.sst'))).toBe(true);
            expect(fs.existsSync(path.join(lsmDir, '1000000.sst'))).toBe(true);
            expect(lsm.sstables.map(s => s.id)).toEqual([1000000, 999999]);
            expect(await lsm.get('version_key')).toBe('from_1000000');

            await lsm.close();

            // Reopen from LSM_MANIFEST
            const reopened = new LSMTree(lsmDir);
            await reopened.open();
            try {
                expect(reopened.sstables.map(s => s.id)).toEqual([1000000, 999999]);
                expect(await reopened.get('version_key')).toBe('from_1000000');
                expect(reopened.nextSstId).toBe(1000001);
            } finally {
                await reopened.close();
            }

            // Also verify legacy adoption without LSM_MANIFEST sorts 1000000 ahead of 999999
            fs.unlinkSync(path.join(lsmDir, MANIFEST_FILENAME));
            const legacyReopened = new LSMTree(lsmDir);
            await legacyReopened.open();
            try {
                expect(legacyReopened.sstables.map(s => s.id)).toEqual([1000000, 999999]);
                expect(await legacyReopened.get('version_key')).toBe('from_1000000');
            } finally {
                await legacyReopened.close();
            }
        });
    });

    describe('4. Reference-Counted SSTables During Compaction & SSTable Read Fixes', () => {
        test('Concurrent scan() readers during compact() succeed with zero EBADF errors and unlink retired files only after release', async () => {
            const lsmDir = path.join(tempDir, 'lsm_refcount');
            const lsm = new LSMTree(lsmDir);
            await lsm.open();

            // Create 4 SSTables with many keys spanning multiple blocks
            for (let t = 0; t < 4; t++) {
                for (let k = 0; k < 25; k++) {
                    const key = `key_${String(t * 25 + k).padStart(4, '0')}`;
                    await lsm.put(key, { table: t, idx: k, payload: 'x'.repeat(200) });
                }
                await lsm.checkpoint();
            }

            expect(lsm.sstables.length).toBe(4);
            const oldSstPaths = lsm.sstables.map(s => s.filePath);

            // Begin scanning and pause after reading only the first key so all 4 SSTables stay referenced
            const scanGen = lsm.scan('key_0000', 'key_9999');
            const first = await scanGen.next();
            expect(first.done).toBe(false);
            expect(first.value.key).toBe('key_0000');

            // Run full compaction to completion WHILE the scan holds references to the 4 old SSTables
            await lsm.compact();
            expect(lsm.sstables.length).toBe(1);

            // Old SSTable files MUST still exist on disk while active scan holds refs
            for (const oldPath of oldSstPaths) {
                expect(fs.existsSync(oldPath)).toBe(true);
            }

            // Finish scanning all remaining 99 entries — must complete with ZERO EBADF errors
            const scanned = [first.value];
            for await (const entry of scanGen) {
                scanned.push(entry);
            }
            expect(scanned.length).toBe(100);
            expect(scanned[99].key).toBe('key_0099');

            // Give deferred async unlink a moment to settle and verify all 4 retired SSTables were unlinked
            await new Promise(r => setTimeout(r, 50));
            for (const oldPath of oldSstPaths) {
                expect(fs.existsSync(oldPath)).toBe(false);
            }

            // Concurrent get() readers on the newly compacted SSTable also succeed
            const getPromises = [];
            for (let i = 0; i < 20; i++) {
                const key = `key_${String(i * 5).padStart(4, '0')}`;
                getPromises.push(lsm.get(key));
            }
            const getResults = await Promise.all(getPromises);
            expect(getResults.every(v => v !== null)).toBe(true);

            await lsm.close();
        });

        test('SSTable.iterator(startKey) with startKey > maxKey yields 0 entries without reading any blocks', async () => {
            const sstPath = path.join(tempDir, '000001.sst');
            const entries = [];
            for (let i = 0; i < 300; i++) {
                entries.push({ key: `k_${String(i).padStart(4, '0')}`, value: { i, pad: 'a'.repeat(120) } });
            }
            await SSTableBuilder.build(entries, sstPath);

            const sst = new SSTable(sstPath, 1);
            await sst.open();
            try {
                // Ensure multiple blocks were created
                expect(sst.index.length).toBeGreaterThan(1);

                const readBlockSpy = jest.spyOn(sst, 'readBlock');

                const results = [];
                for await (const entry of sst.iterator('zzz_past_end', 'zzzz')) {
                    results.push(entry);
                }

                expect(results).toEqual([]);
                expect(readBlockSpy).not.toHaveBeenCalled();
            } finally {
                await sst.close();
            }
        });

        test('SSTable._readExact handles short reads cleanly by looping until full byte count is read', async () => {
            const sstPath = path.join(tempDir, '000002.sst');
            await SSTableBuilder.build([
                { key: 'alpha', value: { data: 'short-read-test-payload' } },
                { key: 'beta', value: { data: 'second-entry' } }
            ], sstPath);

            const sst = new SSTable(sstPath, 2);
            await sst.open();
            try {
                // Wrap fd.read to return at most 7 bytes per call (simulating POSIX short reads)
                const originalRead = sst.fd.read.bind(sst.fd);
                sst.fd.read = async (buffer, offset, length, position) => {
                    const chunk = Math.min(length, 7);
                    return originalRead(buffer, offset, chunk, position);
                };

                expect(await sst.get('alpha')).toEqual({ data: 'short-read-test-payload' });
                expect(await sst.get('beta')).toEqual({ data: 'second-entry' });
            } finally {
                await sst.close();
            }
        });

        test('Concurrent compact() callers await in-flight compaction and observe errors instead of silently skipping', async () => {
            const lsmDir = path.join(tempDir, 'lsm_compact_concurrent');
            const lsm = new LSMTree(lsmDir);
            await lsm.open();

            await lsm.put('a', 1);
            await lsm.checkpoint();
            await lsm.put('b', 2);
            await lsm.checkpoint();

            // Two concurrent compact() calls should both wait until compaction completes
            const p1 = lsm.compact();
            const p2 = lsm.compact();
            expect(lsm.compacting).toBe(true);
            await Promise.all([p1, p2]);
            expect(lsm.compacting).toBe(false);
            expect(lsm.sstables.length).toBe(1);

            // Inject a worker failure and verify concurrent callers both receive the rejection
            await lsm.put('c', 3);
            await lsm.checkpoint();
            const originalRunWorker = lsm._runCompactionWorker.bind(lsm);
            lsm._runCompactionWorker = async () => {
                await new Promise(r => setTimeout(r, 20));
                throw new Error('Injected compaction failure');
            };

            try {
                const errP1 = lsm.compact();
                const errP2 = lsm.compact();
                await expect(errP1).rejects.toThrow('Injected compaction failure');
                await expect(errP2).rejects.toThrow('Injected compaction failure');
                expect(lsm.compacting).toBe(false);
            } finally {
                lsm._runCompactionWorker = originalRunWorker;
                await lsm.close();
            }
        });
    });

    describe('5. WAL Replay Validation & Null-Value Tombstone Separation', () => {
        test('Wal.replay() rejects invalid record type bytes and absurd length prefixes without OOM', async () => {
            const walDir = path.join(tempDir, 'wal_corrupt');
            const wal = new Wal(walDir, 'test.log');
            await wal.open();
            await wal.append({ type: 'put', key: 'good1', value: { ok: 1 } });
            await wal.close();

            const walPath = path.join(walDir, 'test.log');
            const validSize = fs.statSync(walPath).size;

            // Case A: Invalid record type byte (0x7F) appended after valid record
            fs.appendFileSync(walPath, Buffer.from([0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]));

            const recoveredA = [];
            const replayWalA = new Wal(walDir, 'test.log');
            await replayWalA.replay((entry) => recoveredA.push(entry));
            expect(recoveredA).toEqual([{ type: 'put', key: 'good1', value: { ok: 1 } }]);
            expect(fs.statSync(walPath).size).toBe(validSize);

            // Case B: Valid single-entry type (0) with 0xFFFFFFFF key length (4GB)
            const badLenBuf = Buffer.alloc(13);
            badLenBuf.writeUInt8(0, 0);
            badLenBuf.writeUInt32BE(0xFFFFFFFF, 1);
            badLenBuf.writeUInt32BE(0xFFFFFFFF, 5);
            fs.appendFileSync(walPath, badLenBuf);

            const recoveredB = [];
            const replayWalB = new Wal(walDir, 'test.log');
            await replayWalB.replay((entry) => recoveredB.push(entry));
            expect(recoveredB).toEqual([{ type: 'put', key: 'good1', value: { ok: 1 } }]);
            expect(fs.statSync(walPath).size).toBe(validSize);

            // Case C: Type 2 batch with absurd entry count (0xFFFFFFFF)
            const badBatchBuf = Buffer.alloc(9);
            badBatchBuf.writeUInt8(2, 0);
            badBatchBuf.writeUInt32BE(0xFFFFFFFF, 1);
            fs.appendFileSync(walPath, badBatchBuf);

            const recoveredC = [];
            const replayWalC = new Wal(walDir, 'test.log');
            await replayWalC.replay((entry) => recoveredC.push(entry));
            expect(recoveredC).toEqual([{ type: 'put', key: 'good1', value: { ok: 1 } }]);
            expect(fs.statSync(walPath).size).toBe(validSize);
        });

        test('MemTable.init() distinguishes explicit PUT null from DEL tombstones during WAL replay', async () => {
            const mtDir = path.join(tempDir, 'mt_null_vs_del');
            const mt1 = new MemTable(mtDir);
            await mt1.init();
            await mt1.put('explicitNull', null);
            await mt1.put('deletedKey', 'before');
            await mt1.delete('deletedKey');
            await mt1.close();

            const mt2 = new MemTable(mtDir);
            await mt2.init();
            try {
                // PUT null must replay as literal null, NOT as a { _type: 'DEL' } tombstone
                expect(mt2.get('explicitNull')).toBeNull();
                // DELETE must replay as a tombstone marker
                expect(mt2.get('deletedKey')).toEqual({ _type: 'DEL' });
            } finally {
                await mt2.close();
            }
        });
    });
});
