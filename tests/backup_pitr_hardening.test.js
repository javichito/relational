import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { createBackup, restoreBackup, verifyBackup } from '../storage/lsm/BackupManager.js';
import { encodeVersionedKey } from '../storage/lsm/mvccUtils.js';
import { buildRowKey, buildRowScanRange } from '../storage/lsm/keyUtils.js';
import { toStorageRow, fromStorageRow, serializeKeyValue } from '../execution-engine/ValueUtils.js';
import { ARCHIVE_INDEX_FILENAME, DDL_ARCHIVE_FILENAME, WalArchive } from '../storage/lsm/WalArchive.js';

/**
 * Pause for `ms` milliseconds to separate wall-clock PITR timestamps cleanly.
 * @param {number} ms - Delay duration in milliseconds
 * @returns {Promise<void>}
 */
function delay(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Commit a single versioned row (plus secondary index entries) through `UnifiedWal`.
 * @param {Object} ctx - Database context from `DatabaseManager`
 * @param {Object} table - Table descriptor
 * @param {Array<*>} row - Row column values matching `table.columns`
 * @param {*} pkValue - Primary key value
 * @returns {Promise<number>} Published MVCC commit timestamp
 */
async function commitTableRow(ctx, table, row, pkValue) {
    return ctx.commitMutex.runExclusive(async () => {
        const commitTs = await ctx.txManager.allocateCommitTs();
        ctx.txManager.registerPendingCommit(commitTs);
        try {
            const encodedPK = serializeKeyValue(pkValue);
            const rowKey = buildRowKey(table.name, encodedPK, table.schema);
            const batches = new Map([
                ['primary', [{ type: 'put', key: encodeVersionedKey(rowKey, commitTs), value: toStorageRow(row) }]]
            ]);
            const idxGrouped = ctx.indexManager.buildInsertEntriesGrouped(
                row,
                encodedPK,
                table,
                table.name,
                table.schema,
                commitTs
            );
            for (const [idxKey, entries] of idxGrouped) {
                batches.set(idxKey, entries);
            }
            await ctx.unifiedWal.multiLSMBatch(batches);
            ctx.txManager.publishCommitTs(commitTs);
            return commitTs;
        } catch (err) {
            ctx.txManager.abortPendingCommit(commitTs);
            throw err;
        }
    });
}

/**
 * Read all visible rows for `schemaName.tableName` at latest committed state.
 * @param {Object} ctx - Database context
 * @param {string} tableName - Table name
 * @param {string} [schemaName='public'] - Schema name
 * @returns {Promise<Array<Array<*>>>}
 */
async function readAllTableRows(ctx, tableName, schemaName = 'public') {
    const { startKey, endKey } = buildRowScanRange(tableName, schemaName);
    const rows = [];
    for await (const entry of ctx.lsm.scanVersioned(startKey, endKey, Infinity)) {
        rows.push(fromStorageRow(entry.value));
    }
    return rows;
}

describe('Issue #268: Backup & PITR Hardening', () => {
    /** @type {string[]} */
    const tempDirs = [];

    async function makeTempDir(prefix) {
        const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
        tempDirs.push(dir);
        return dir;
    }

    afterEach(async () => {
        for (const dir of tempDirs.splice(0)) {
            await fs.rm(dir, { recursive: true, force: true });
        }
    });

    test('createBackup preserves SSTable levels and per-file metadata across restore', async () => {
        const rootDir = await makeTempDir('rel-lvl-src-');
        const backupDir = await makeTempDir('rel-lvl-bak-');
        const restoreDir = await makeTempDir('rel-lvl-rst-');

        let expectedLevels;
        let expectedMetaById;

        const dbm = new DatabaseManager(rootDir, { walCheckpointIntervalMs: 0 });
        await dbm.open();
        try {
            const ctx = dbm.getDatabase('relational');
            const table = await ctx.catalog.createTable(
                'public',
                'kv',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'val', dataType: 'TEXT', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'] }
            );

            // Produce multiple SSTables and compact them to L1, then flush a fresh L0 SSTable
            for (let round = 0; round < 3; round++) {
                for (let i = 1; i <= 5; i++) {
                    const id = round * 10 + i;
                    await commitTableRow(ctx, table, [id, `v-${id}`], id);
                }
                await ctx.unifiedWal.checkpointAll();
            }
            await ctx.lsm.compact();

            await commitTableRow(ctx, table, [999, 'l0-fresh'], 999);
            await ctx.unifiedWal.checkpointAll();

            expectedLevels = ctx.lsm.levels.map((lvl) => lvl.map((sst) => sst.id));
            expect(expectedLevels[0].length).toBe(1);
            expect(expectedLevels[1].length).toBeGreaterThanOrEqual(1);

            expectedMetaById = new Map();
            for (const sst of ctx.lsm.sstables) {
                expectedMetaById.set(sst.id, {
                    level: sst.level,
                    minKey: sst.minKey,
                    maxKey: sst.maxKey,
                    fileSize: sst.fileSize
                });
            }

            await createBackup(dbm, backupDir, { overwrite: true });
        } finally {
            await dbm.closeAll();
        }

        // Verify the backed-up LSM_MANIFEST includes full filesMeta entries
        const backedUpManifest = await fs.readFile(path.join(backupDir, 'LSM_MANIFEST'), 'utf8');
        const parsedSnapshot = JSON.parse(backedUpManifest.trim().split('\n')[0]);
        expect(Array.isArray(parsedSnapshot.filesMeta)).toBe(true);
        expect(parsedSnapshot.filesMeta.length).toBe(expectedMetaById.size);
        for (const entry of parsedSnapshot.filesMeta) {
            expect(entry.level).toBe(expectedMetaById.get(entry.id).level);
        }

        await restoreBackup(backupDir, restoreDir, { overwrite: true });

        const restored = new DatabaseManager(restoreDir, { walCheckpointIntervalMs: 0 });
        await restored.open();
        try {
            const rCtx = restored.getDatabase('relational');
            const restoredLevels = rCtx.lsm.levels.map((lvl) => lvl.map((sst) => sst.id));
            expect(restoredLevels).toEqual(expectedLevels);

            for (const sst of rCtx.lsm.sstables) {
                const orig = expectedMetaById.get(sst.id);
                expect(sst.level).toBe(orig.level);
                expect(sst.minKey).toBe(orig.minKey);
                expect(sst.maxKey).toBe(orig.maxKey);
                expect(sst.fileSize).toBe(orig.fileSize);
            }

            const rows = await readAllTableRows(rCtx, 'kv');
            expect(rows.length).toBe(16);
        } finally {
            await restored.closeAll();
        }
    });

    test('failed restore leaves pre-existing target intact and cleans up staging directories', async () => {
        const rootDir = await makeTempDir('rel-atom-src-');
        const archiveDir = await makeTempDir('rel-atom-wal-');
        const backupDir = await makeTempDir('rel-atom-bak-');
        const targetParent = await makeTempDir('rel-atom-parent-');
        const targetDir = path.join(targetParent, 'live_cluster');

        const dbm = new DatabaseManager(rootDir, {
            walCheckpointIntervalMs: 0,
            walArchiveDir: archiveDir
        });
        await dbm.open();
        let txBase;
        let txAfter;
        try {
            const ctx = dbm.getDatabase('relational');
            const t1 = await ctx.catalog.createTable(
                'public',
                'accounts',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'name', dataType: 'TEXT', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'] }
            );
            txBase = await commitTableRow(ctx, t1, [1, 'base'], 1);
            await createBackup(dbm, backupDir, { overwrite: true });

            const t2 = await ctx.catalog.createTable(
                'public',
                'late_table',
                [{ name: 'id', dataType: 'INTEGER', primaryKey: true }],
                { primaryKeyColumns: ['id'] }
            );
            txAfter = await commitTableRow(ctx, t2, [10], 10);
            await ctx.unifiedWal.checkpointAll();
        } finally {
            await dbm.closeAll();
        }

        // Seed pre-existing target directory with sentinel files that must survive failed restores
        await fs.mkdir(path.join(targetDir, 'nested'), { recursive: true });
        await fs.writeFile(path.join(targetDir, 'SENTINEL.txt'), 'preserve-me', 'utf8');
        await fs.writeFile(path.join(targetDir, 'nested', 'data.bin'), 'original-bytes', 'utf8');

        const assertTargetIntactAndNoStaging = async () => {
            expect(await fs.readFile(path.join(targetDir, 'SENTINEL.txt'), 'utf8')).toBe('preserve-me');
            expect(await fs.readFile(path.join(targetDir, 'nested', 'data.bin'), 'utf8')).toBe('original-bytes');
            const siblings = await fs.readdir(targetParent);
            expect(siblings).toEqual(['live_cluster']);
        };

        // Failure 1: Invalid targetTxId earlier than base backup
        await expect(
            restoreBackup(backupDir, targetDir, {
                walArchiveDir: archiveDir,
                targetTxId: txBase - 1,
                overwrite: true
            })
        ).rejects.toThrow(/earlier than base backup commit timestamp/);
        await assertTargetIntactAndNoStaging();

        // Failure 2: Corrupt post-backup WAL archive segment detected before touching target
        const relSegments = await WalArchive.readIndex(archiveDir, 'relational');
        const postBackupSeg = relSegments[relSegments.length - 1];
        const segPath = path.join(archiveDir, 'relational', postBackupSeg.filename);
        const origSegBytes = await fs.readFile(segPath);
        const tamperedSeg = Buffer.from(origSegBytes);
        tamperedSeg[tamperedSeg.length - 1] ^= 0xFF;
        await fs.writeFile(segPath, tamperedSeg);
        await expect(
            restoreBackup(backupDir, targetDir, {
                walArchiveDir: archiveDir,
                targetTxId: txAfter,
                overwrite: true
            })
        ).rejects.toThrow(/checksum mismatch/);
        await assertTargetIntactAndNoStaging();
        await fs.writeFile(segPath, origSegBytes);

        // Failure 3: Missing DDL schema during staging replay leaves target intact and cleans staging
        const ddlPath = path.join(archiveDir, 'relational', DDL_ARCHIVE_FILENAME);
        const idxPath = path.join(archiveDir, 'relational', ARCHIVE_INDEX_FILENAME);
        const origDdl = await fs.readFile(ddlPath, 'utf8');
        const origIdx = await fs.readFile(idxPath, 'utf8');
        await fs.rm(ddlPath, { force: true });
        // Strip catalogManifestFile from ARCHIVE_INDEX.jsonl to simulate an archive missing DDL metadata
        const strippedIdx = origIdx
            .trim()
            .split('\n')
            .map((line) => {
                const parsed = JSON.parse(line);
                delete parsed.catalogManifestFile;
                delete parsed.catalogManifestSha256;
                delete parsed.catalogManifestSizeBytes;
                return JSON.stringify(parsed);
            })
            .join('\n') + '\n';
        await fs.writeFile(idxPath, strippedIdx, 'utf8');
        await expect(
            restoreBackup(backupDir, targetDir, {
                walArchiveDir: archiveDir,
                targetTxId: txAfter,
                overwrite: true
            })
        ).rejects.toThrow(/no schema in the restored catalog/);
        await assertTargetIntactAndNoStaging();
        await fs.writeFile(ddlPath, origDdl, 'utf8');
        await fs.writeFile(idxPath, origIdx, 'utf8');

        // Failure 4: Corrupt backup file leaves target intact
        const bakManifestPath = path.join(backupDir, 'MANIFEST');
        const origBakManifest = await fs.readFile(bakManifestPath);
        const tamperedBakManifest = Buffer.from(origBakManifest);
        tamperedBakManifest[0] ^= 0xFF;
        await fs.writeFile(bakManifestPath, tamperedBakManifest);
        await expect(
            restoreBackup(backupDir, targetDir, { overwrite: true })
        ).rejects.toThrow(/SHA-256 checksum mismatch/);
        await assertTargetIntactAndNoStaging();
        await fs.writeFile(bakManifestPath, origBakManifest);

        // Finally: successful overwrite restore swaps atomically and leaves no staging/old leftovers
        await restoreBackup(backupDir, targetDir, {
            walArchiveDir: archiveDir,
            targetTxId: txAfter,
            overwrite: true
        });
        await expect(fs.stat(path.join(targetDir, 'SENTINEL.txt'))).rejects.toThrow();
        const siblingsAfter = await fs.readdir(targetParent);
        expect(siblingsAfter).toEqual(['live_cluster']);

        const reopened = new DatabaseManager(targetDir, { walCheckpointIntervalMs: 0 });
        await reopened.open();
        try {
            const rCtx = reopened.getDatabase('relational');
            expect(rCtx.catalog.resolveTable('public', 'late_table')).not.toBeNull();
            expect(await readAllTableRows(rCtx, 'late_table')).toEqual([[10]]);
        } finally {
            await reopened.closeAll();
        }
    });

    test('PITR enforces targetTxId and targetTime cutoff on the backup unified.log delta itself', async () => {
        const rootDir = await makeTempDir('rel-delta-src-');
        const archiveDir = await makeTempDir('rel-delta-wal-');
        const backupDir = await makeTempDir('rel-delta-bak-');
        const rstTxDir = await makeTempDir('rel-delta-rst-tx-');
        const rstTimeDir = await makeTempDir('rel-delta-rst-time-');

        const dbm = new DatabaseManager(rootDir, {
            walCheckpointIntervalMs: 0,
            walArchiveDir: archiveDir
        });
        await dbm.open();

        let txBase;
        let txInFlightDelta;
        let backupTimeMs;
        try {
            const ctx = dbm.getDatabase('relational');
            const table = await ctx.catalog.createTable(
                'public',
                'events',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'note', dataType: 'TEXT', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'] }
            );

            txBase = await commitTableRow(ctx, table, [1, 'committed-before-backup'], 1);

            // Stage a group-commit batch into unified.log between Phase 1 checkpointAll() and
            // Phase 2 snapshot BEFORE publishCommitTs so the backup's own unified.log delta
            // contains a record with txId > lastCommittedTs.
            const origCheckpointAll = ctx.unifiedWal.checkpointAll.bind(ctx.unifiedWal);
            let injected = false;
            ctx.unifiedWal.checkpointAll = async (...args) => {
                await origCheckpointAll(...args);
                if (!injected) {
                    injected = true;
                    txInFlightDelta = await ctx.commitMutex.runExclusive(async () => {
                        const ts = await ctx.txManager.allocateCommitTs();
                        ctx.txManager.registerPendingCommit(ts);
                        const rowKey = buildRowKey('events', serializeKeyValue(2), 'public');
                        await ctx.unifiedWal.multiLSMBatch(
                            new Map([['primary', [{ type: 'put', key: encodeVersionedKey(rowKey, ts), value: toStorageRow([2, 'post-cutoff-delta']) }]]])
                        );
                        return ts;
                    });
                }
            };

            const summary = await createBackup(dbm, backupDir, { overwrite: true });
            ctx.unifiedWal.checkpointAll = origCheckpointAll;
            backupTimeMs = summary.createdAtMs;
            expect(summary.databases.relational.lastCommittedTs).toBe(txBase);
            expect(summary.databases.relational.hasWalDelta).toBe(true);

            // Complete the in-flight tx after backup and archive it
            await delay(30);
            ctx.txManager.publishCommitTs(txInFlightDelta);
            ctx.unifiedWal._txCommitTimes.set(txInFlightDelta, Date.now());
            await ctx.unifiedWal.checkpointAll();
        } finally {
            await dbm.closeAll();
        }

        // Restoring with targetTxId = txBase must NOT leak txInFlightDelta from backup's unified.log
        const resTx = await restoreBackup(backupDir, rstTxDir, {
            walArchiveDir: archiveDir,
            targetTxId: txBase,
            overwrite: true
        });
        expect(resTx.databases.relational.entriesSkipped).toBeGreaterThanOrEqual(1);

        const dbTx = new DatabaseManager(rstTxDir, { walCheckpointIntervalMs: 0 });
        await dbTx.open();
        try {
            const rows = await readAllTableRows(dbTx.getDatabase('relational'), 'events');
            expect(rows).toEqual([[1, 'committed-before-backup']]);
        } finally {
            await dbTx.closeAll();
        }

        // Restoring with targetTime = backupTimeMs must also exclude txInFlightDelta
        await restoreBackup(backupDir, rstTimeDir, {
            walArchiveDir: archiveDir,
            targetTime: backupTimeMs,
            overwrite: true
        });

        const dbTime = new DatabaseManager(rstTimeDir, { walCheckpointIntervalMs: 0 });
        await dbTime.open();
        try {
            const rows = await readAllTableRows(dbTime.getDatabase('relational'), 'events');
            expect(rows).toEqual([[1, 'committed-before-backup']]);
        } finally {
            await dbTime.closeAll();
        }
    });

    test('DDL-aware PITR recovers post-backup tables, indexes, roles, and databases up to target and rejects missing schemas', async () => {
        const rootDir = await makeTempDir('rel-ddl-src-');
        const archiveDir = await makeTempDir('rel-ddl-wal-');
        const backupDir = await makeTempDir('rel-ddl-bak-');
        const rstMidDir = await makeTempDir('rel-ddl-rst-mid-');
        const rstTimeDir = await makeTempDir('rel-ddl-rst-time-');
        const rstFullDir = await makeTempDir('rel-ddl-rst-full-');

        const dbm = new DatabaseManager(rootDir, {
            walCheckpointIntervalMs: 0,
            walArchiveDir: archiveDir
        });
        await dbm.open();

        let txBase;
        let txMid;
        let timeAfterMid;
        let txLate;
        try {
            const ctx = dbm.getDatabase('relational');
            const baseTbl = await ctx.catalog.createTable(
                'public',
                'base_tbl',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'label', dataType: 'TEXT', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'] }
            );
            txBase = await commitTableRow(ctx, baseTbl, [1, 'initial'], 1);
            await createBackup(dbm, backupDir, { overwrite: true });

            // Post-backup cluster role, schema, table, row, index, and second row
            await dbm.createRole('pitr_app_user', { canLogin: true, password: 'app-secret' });
            await ctx.catalog.createSchema('billing', { owner: 'pitr_app_user' });
            const ordersTbl = await ctx.catalog.createTable(
                'billing',
                'orders',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'code', dataType: 'VARCHAR', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'], owner: 'pitr_app_user' }
            );
            await commitTableRow(ctx, ordersTbl, [10, 'pre-idx'], 10);

            // Create secondary index after rows already exist (backfill bypasses unified.log)
            const idxDef = {
                name: 'idx_orders_code',
                tableName: 'orders',
                schema: 'billing',
                columns: ['code'],
                includeColumns: [],
                unique: false
            };
            const idxCommitTs = await ctx.commitMutex.runExclusive(async () => {
                const ts = await ctx.txManager.allocateCommitTs();
                const idx = await ctx.indexManager.createIndex(idxDef, ordersTbl, ctx.lsm, {
                    readTs: ctx.txManager.lastCommittedTs,
                    commitTs: ts
                });
                ctx.unifiedWal.register('idx:billing.idx_orders_code', idx.lsm);
                await ctx.catalog.createIndex(idxDef);
                ctx.txManager.publishCommitTs(ts);
                return ts;
            });
            expect(idxCommitTs).toBeGreaterThan(txBase);

            txMid = await commitTableRow(ctx, ordersTbl, [20, 'post-idx'], 20);
            await ctx.unifiedWal.checkpointAll();
            await delay(40);
            timeAfterMid = Date.now();
            await delay(40);

            // Late post-target DDL: new role, new database, and new table
            await dbm.createRole('late_role', { canLogin: true });
            const extraDb = await dbm.createDatabase('late_db', false, { owner: 'pitr_app_user' });
            const extraTbl = await extraDb.catalog.createTable(
                'public',
                'notes',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'body', dataType: 'TEXT', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'] }
            );
            await commitTableRow(extraDb, extraTbl, [1, 'extra-db-row'], 1);
            await extraDb.unifiedWal.checkpointAll();

            const auditTbl = await ctx.catalog.createTable(
                'billing',
                'audit',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'msg', dataType: 'TEXT', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'] }
            );
            txLate = await commitTableRow(ctx, auditTbl, [99, 'late-audit'], 99);
            expect(txLate).toBeGreaterThan(txMid);
            await ctx.unifiedWal.checkpointAll();
        } finally {
            await dbm.closeAll();
        }

        // 1) PITR to txMid: restores billing.orders + idx_orders_code + pitr_app_user, excludes audit + late_role
        await restoreBackup(backupDir, rstMidDir, {
            walArchiveDir: archiveDir,
            targetTxId: txMid,
            overwrite: true
        });
        const dbMid = new DatabaseManager(rstMidDir, { walCheckpointIntervalMs: 0 });
        await dbMid.open();
        try {
            expect(dbMid.getRole('pitr_app_user')).not.toBeNull();
            expect(dbMid.getRole('late_role')).toBeNull();
            expect(dbMid.hasDatabase('late_db')).toBe(false);

            const ctx = dbMid.getDatabase('relational');
            const orders = ctx.catalog.resolveTable('billing', 'orders');
            expect(orders).not.toBeNull();
            expect(orders.owner).toBe('pitr_app_user');
            expect(ctx.catalog.resolveTable('billing', 'audit')).toBeNull();

            const rows = await readAllTableRows(ctx, 'orders', 'billing');
            expect(rows).toEqual([[10, 'pre-idx'], [20, 'post-idx']]);

            // Verify rebuilt secondary index finds BOTH pre-index and post-index rows
            const idx = ctx.indexManager.getIndex('idx_orders_code', 'billing');
            expect(idx).not.toBeNull();
            const preMatches = [];
            for await (const raw of ctx.indexManager.lookupByIndex(idx, 'pre-idx', orders, 'orders', ctx.lsm, 'billing', Infinity)) {
                preMatches.push(fromStorageRow(raw)[0]);
            }
            const postMatches = [];
            for await (const raw of ctx.indexManager.lookupByIndex(idx, 'post-idx', orders, 'orders', ctx.lsm, 'billing', Infinity)) {
                postMatches.push(fromStorageRow(raw)[0]);
            }
            expect(preMatches).toEqual([10]);
            expect(postMatches).toEqual([20]);
        } finally {
            await dbMid.closeAll();
        }

        // 2) PITR to timeAfterMid: same exact boundary by wall-clock time
        await restoreBackup(backupDir, rstTimeDir, {
            walArchiveDir: archiveDir,
            targetTime: new Date(timeAfterMid).toISOString(),
            overwrite: true
        });
        const dbTime = new DatabaseManager(rstTimeDir, { walCheckpointIntervalMs: 0 });
        await dbTime.open();
        try {
            expect(dbTime.getRole('pitr_app_user')).not.toBeNull();
            expect(dbTime.getRole('late_role')).toBeNull();
            const ctx = dbTime.getDatabase('relational');
            expect(ctx.catalog.resolveTable('billing', 'orders')).not.toBeNull();
            expect(ctx.catalog.resolveTable('billing', 'audit')).toBeNull();
        } finally {
            await dbTime.closeAll();
        }

        // 3) Full PITR roll-forward recovers all DDL including late_role, late_db, and billing.audit
        await restoreBackup(backupDir, rstFullDir, {
            walArchiveDir: archiveDir,
            overwrite: true
        });
        const dbFull = new DatabaseManager(rstFullDir, { walCheckpointIntervalMs: 0 });
        await dbFull.open();
        try {
            expect(dbFull.getRole('pitr_app_user')).not.toBeNull();
            expect(dbFull.getRole('late_role')).not.toBeNull();
            expect(dbFull.hasDatabase('late_db')).toBe(true);

            const ctx = dbFull.getDatabase('relational');
            expect(ctx.catalog.resolveTable('billing', 'audit')).not.toBeNull();
            expect(await readAllTableRows(ctx, 'audit', 'billing')).toEqual([[99, 'late-audit']]);

            const extraCtx = dbFull.getDatabase('late_db');
            expect(extraCtx.catalog.resolveTable('public', 'notes')).not.toBeNull();
            expect(await readAllTableRows(extraCtx, 'notes', 'public')).toEqual([[1, 'extra-db-row']]);
        } finally {
            await dbFull.closeAll();
        }

        // 4) Explicitly reject if archived WAL contains rows for a table lacking schema (no silent data loss)
        const brokenArchiveDir = await makeTempDir('rel-ddl-broken-wal-');
        await fs.cp(archiveDir, brokenArchiveDir, { recursive: true });
        await fs.rm(path.join(brokenArchiveDir, 'relational', DDL_ARCHIVE_FILENAME), { force: true });
        const brokenIdxPath = path.join(brokenArchiveDir, 'relational', ARCHIVE_INDEX_FILENAME);
        const brokenIdxRaw = await fs.readFile(brokenIdxPath, 'utf8');
        const strippedBrokenIdx = brokenIdxRaw
            .trim()
            .split('\n')
            .map((line) => {
                const parsed = JSON.parse(line);
                delete parsed.catalogManifestFile;
                delete parsed.catalogManifestSha256;
                delete parsed.catalogManifestSizeBytes;
                return JSON.stringify(parsed);
            })
            .join('\n') + '\n';
        await fs.writeFile(brokenIdxPath, strippedBrokenIdx, 'utf8');
        const rstBrokenDir = await makeTempDir('rel-ddl-rst-broken-');
        await expect(
            restoreBackup(backupDir, rstBrokenDir, {
                walArchiveDir: brokenArchiveDir,
                overwrite: true
            })
        ).rejects.toThrow(/no schema in the restored catalog/);
    });

    test('single-database backups preserve cluster roles, memberships, and database ownership', async () => {
        const rootDir = await makeTempDir('rel-roles-src-');
        const defaultBakDir = await makeTempDir('rel-roles-def-bak-');
        const defaultRstDir = await makeTempDir('rel-roles-def-rst-');
        const analyticsBakDir = await makeTempDir('rel-roles-ana-bak-');
        const analyticsRstDir = await makeTempDir('rel-roles-ana-rst-');

        const dbm = new DatabaseManager(rootDir, { walCheckpointIntervalMs: 0 });
        await dbm.open();

        let expectedAdminHash;
        let expectedAnalystHash;
        try {
            const adminRole = await dbm.createRole('db_admin', {
                canCreateDb: true,
                canCreateRole: true,
                canLogin: true,
                password: 'admin-password'
            });
            const analystRole = await dbm.createRole('analyst_user', {
                canLogin: true,
                password: 'analyst-password'
            });
            await dbm.grantRoles(['db_admin'], ['analyst_user']);
            expectedAdminHash = adminRole.passwordHash;
            expectedAnalystHash = analystRole.passwordHash;

            await dbm.createDatabase('analytics', false, { owner: 'db_admin' });
            const aCtx = dbm.getDatabase('analytics');
            const metricsTbl = await aCtx.catalog.createTable(
                'public',
                'metrics',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'val', dataType: 'TEXT', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'], owner: 'db_admin' }
            );
            await commitTableRow(aCtx, metricsTbl, [7, 'kpi'], 7);

            const rCtx = dbm.getDatabase('relational');
            const homeTbl = await rCtx.catalog.createTable(
                'public',
                'home',
                [{ name: 'id', dataType: 'INTEGER', primaryKey: true }],
                { primaryKeyColumns: ['id'], owner: 'analyst_user' }
            );
            await commitTableRow(rCtx, homeTbl, [1], 1);

            await dbm.backup(defaultBakDir, { scope: 'database', database: 'relational', overwrite: true });
            await dbm.backup(analyticsBakDir, { scope: 'database', database: 'analytics', overwrite: true });
        } finally {
            await dbm.closeAll();
        }

        // Verify and restore single-DB backup of default database 'relational'
        expect((await verifyBackup(defaultBakDir)).valid).toBe(true);
        await restoreBackup(defaultBakDir, defaultRstDir, { overwrite: true });

        const restoredDefault = new DatabaseManager(defaultRstDir, { walCheckpointIntervalMs: 0 });
        await restoredDefault.open();
        try {
            expect(restoredDefault.hasDatabase('analytics')).toBe(false);
            const rAdmin = restoredDefault.getRole('db_admin');
            const rAnalyst = restoredDefault.getRole('analyst_user');
            expect(rAdmin).not.toBeNull();
            expect(rAdmin.passwordHash).toBe(expectedAdminHash);
            expect(rAdmin.canCreateDb).toBe(true);
            expect(rAnalyst).not.toBeNull();
            expect(rAnalyst.passwordHash).toBe(expectedAnalystHash);
            expect(rAnalyst.memberOf.has('db_admin')).toBe(true);

            const homeRows = await readAllTableRows(restoredDefault.getDatabase('relational'), 'home');
            expect(homeRows).toEqual([[1]]);
        } finally {
            await restoredDefault.closeAll();
        }

        // Verify and restore single-DB backup of non-default database 'analytics'
        expect((await verifyBackup(analyticsBakDir)).valid).toBe(true);
        await restoreBackup(analyticsBakDir, analyticsRstDir, { overwrite: true });

        const restoredAnalytics = new DatabaseManager(analyticsRstDir, { walCheckpointIntervalMs: 0 });
        await restoredAnalytics.open();
        try {
            expect(restoredAnalytics.hasDatabase('analytics')).toBe(true);
            expect(restoredAnalytics.getDatabaseMeta('analytics').owner).toBe('db_admin');

            const rAdmin = restoredAnalytics.getRole('db_admin');
            const rAnalyst = restoredAnalytics.getRole('analyst_user');
            expect(rAdmin).not.toBeNull();
            expect(rAdmin.passwordHash).toBe(expectedAdminHash);
            expect(rAnalyst).not.toBeNull();
            expect(rAnalyst.passwordHash).toBe(expectedAnalystHash);
            expect(rAnalyst.memberOf.has('db_admin')).toBe(true);

            const metricRows = await readAllTableRows(restoredAnalytics.getDatabase('analytics'), 'metrics');
            expect(metricRows).toEqual([[7, 'kpi']]);
        } finally {
            await restoredAnalytics.closeAll();
        }
    });
});
