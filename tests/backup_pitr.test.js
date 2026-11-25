import { execFile } from 'node:child_process';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { createBackup, restoreBackup, verifyBackup, BACKUP_META_FILENAME } from '../storage/lsm/BackupManager.js';
import { encodeVersionedKey } from '../storage/lsm/mvccUtils.js';
import { buildRowKey, buildRowScanRange } from '../storage/lsm/keyUtils.js';
import { toStorageRow, fromStorageRow, serializeKeyValue } from '../execution-engine/ValueUtils.js';
import { WalArchive } from '../storage/lsm/WalArchive.js';
import { parseWalArchiveConfig } from '../utils/config.js';
import { LOCK_FILENAME } from '../utils/DataDirLock.js';

const execFileAsync = promisify(execFile);
const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

const TABLE_ITEMS_SCHEMA = {
    name: 'items',
    schema: 'public',
    columns: [
        { name: 'id', dataType: 'INTEGER', primaryKey: true },
        { name: 'tag', dataType: 'VARCHAR', primaryKey: false },
        { name: 'payload', dataType: 'TEXT', primaryKey: false }
    ],
    primaryKey: ['id'],
    indexes: new Map()
};

const TABLE_ITEMS_INDEX = {
    name: 'idx_items_tag',
    tableName: 'items',
    schema: 'public',
    columns: ['tag'],
    unique: false
};

/**
 * Sleep helper for distinct wall-clock PITR timestamp boundaries.
 * @param {number} ms - Milliseconds to pause
 * @returns {Promise<void>}
 */
function delay(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Write a versioned primary row + secondary index entries atomically via UnifiedWal.
 * @param {Object} ctx - DatabaseManager database context
 * @param {Object} table - Table schema descriptor
 * @param {number} id - Integer primary key
 * @param {string} tag - Indexed tag column value
 * @param {string} payload - Text payload
 * @returns {Promise<number>} Committed MVCC timestamp
 */
async function commitItemPut(ctx, table, id, tag, payload) {
    return ctx.commitMutex.runExclusive(async () => {
        const commitTs = await ctx.txManager.allocateCommitTs();
        ctx.txManager.registerPendingCommit(commitTs);
        try {
            const row = [id, tag, payload];
            const encodedPK = serializeKeyValue(id);
            const rowKey = buildRowKey(table.name, encodedPK, table.schema);
            const versionedRowKey = encodeVersionedKey(rowKey, commitTs);

            const batches = new Map([
                ['primary', [{ type: 'put', key: versionedRowKey, value: toStorageRow(row) }]]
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
 * Scan all currently visible rows of `public.items` at latest committed state.
 * @param {Object} ctx - DatabaseManager database context
 * @returns {Promise<Map<number, { tag: string, payload: string }>>}
 */
async function readAllItems(ctx) {
    const { startKey, endKey } = buildRowScanRange('items', 'public');
    const result = new Map();
    for await (const entry of ctx.lsm.scanVersioned(startKey, endKey, Infinity)) {
        const row = fromStorageRow(entry.value);
        result.set(row[0], { tag: row[1], payload: row[2] });
    }
    return result;
}

/**
 * Lookup rows in `public.items` through secondary index `idx_items_tag`.
 * @param {Object} ctx - DatabaseManager database context
 * @param {Object} table - Table schema descriptor
 * @param {string} tagValue - Exact tag value to match
 * @returns {Promise<Array<number>>} Matching item IDs
 */
async function lookupItemsByTag(ctx, table, tagValue) {
    const index = ctx.indexManager.getIndex('idx_items_tag', 'public');
    const ids = [];
    for await (const rawRow of ctx.indexManager.lookupByIndex(index, tagValue, table, 'items', ctx.lsm, 'public', Infinity)) {
        const row = fromStorageRow(rawRow);
        ids.push(row[0]);
    }
    return ids.sort((a, b) => a - b);
}

describe('Hot Online Backup, Integrity Verification, and WAL Archiving (PITR)', () => {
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

    test('createBackup supports concurrent writes, compaction, blobs, secondary indexes, and multi-DB restore', async () => {
        const rootDir = await makeTempDir('rel-hot-src-');
        const backupDir = await makeTempDir('rel-hot-bak-');
        const restoreDir = await makeTempDir('rel-hot-rst-');

        const dbm = new DatabaseManager(rootDir, { walCheckpointIntervalMs: 0 });
        await dbm.open();

        try {
            await dbm.createRole('backup_tester', { canLogin: true, password: 'secret' });
            await dbm.createDatabase('analytics');

            const ctx = dbm.getDatabase('relational');
            const table = await ctx.catalog.createTable(
                'public',
                'items',
                TABLE_ITEMS_SCHEMA.columns,
                { primaryKeyColumns: ['id'] }
            );
            await ctx.catalog.createIndex(TABLE_ITEMS_INDEX);
            const idx = await ctx.indexManager.createIndex(TABLE_ITEMS_INDEX, table, ctx.lsm);
            ctx.unifiedWal.register('idx:public.idx_items_tag', idx.lsm);

            const analyticsCtx = dbm.getDatabase('analytics');
            const metricsTable = await analyticsCtx.catalog.createTable(
                'public',
                'metrics',
                [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'val', dataType: 'TEXT', primaryKey: false }
                ],
                { primaryKeyColumns: ['id'] }
            );

            // Seed initial rows with >8KB values to exercise .blob storage files
            const largeBlobA = `BLOB_A_${'x'.repeat(9000)}`;
            const largeBlobB = `BLOB_B_${'y'.repeat(9000)}`;
            for (let id = 1; id <= 25; id++) {
                await commitItemPut(ctx, table, id, `tag-${id % 5}`, id % 2 === 0 ? largeBlobA : largeBlobB);
            }

            // Write row into secondary database
            await analyticsCtx.commitMutex.runExclusive(async () => {
                const ts = await analyticsCtx.txManager.allocateCommitTs();
                const rowKey = buildRowKey(
                    metricsTable.name,
                    serializeKeyValue(100),
                    'public'
                );
                await analyticsCtx.unifiedWal.multiLSMBatch(
                    new Map([['primary', [{ type: 'put', key: encodeVersionedKey(rowKey, ts), value: toStorageRow([100, 'ok']) }]]])
                );
                analyticsCtx.txManager.publishCommitTs(ts);
            });

            // Trigger multiple flushes and background compaction while backup runs
            await ctx.unifiedWal.checkpointAll();
            for (let round = 0; round < 3; round++) {
                await commitItemPut(ctx, table, 100 + round, 'compact-tag', largeBlobA);
                await ctx.lsm.flushLocal();
            }

            // Run concurrent writer loop alongside compaction and hot online backup
            let stopWriters = false;
            let nextId = 200;
            const committedDuringRun = [];
            const writerLoop = (async () => {
                while (!stopWriters && nextId < 260) {
                    const id = nextId++;
                    await commitItemPut(ctx, table, id, 'concurrent', id % 3 === 0 ? largeBlobB : 'small');
                    committedDuringRun.push(id);
                    await delay(2);
                }
            })();

            const compactionPromise = ctx.lsm.compact().catch(() => {});
            const backupSummary = await dbm.backup(backupDir, { overwrite: true });
            stopWriters = true;
            await writerLoop;
            await compactionPromise;

            expect(backupSummary.scope).toBe('cluster');
            expect(backupSummary.databases.relational).toBeDefined();
            expect(backupSummary.databases.analytics).toBeDefined();
            expect(backupSummary.fileCount).toBeGreaterThan(0);

            const verification = await verifyBackup(backupDir);
            expect(verification.valid).toBe(true);
            expect(verification.fileCount).toBe(backupSummary.fileCount);
        } finally {
            await dbm.closeAll();
        }

        // Restore into clean target directory and verify full cluster state
        const restoreRes = await restoreBackup(backupDir, restoreDir, { overwrite: true });
        expect(restoreRes.pitrApplied).toBe(false);

        const restoredDbm = new DatabaseManager(restoreDir, { walCheckpointIntervalMs: 0 });
        await restoredDbm.open();
        try {
            expect(restoredDbm.getRole('backup_tester')).not.toBeNull();
            expect(restoredDbm.hasDatabase('analytics')).toBe(true);

            const rCtx = restoredDbm.getDatabase('relational');
            const rTable = rCtx.catalog.resolveTable('public', 'items');
            expect(rTable).not.toBeNull();

            const items = await readAllItems(rCtx);
            expect(items.size).toBeGreaterThanOrEqual(28);
            expect(items.get(2)?.payload).toBe(`BLOB_A_${'x'.repeat(9000)}`);
            expect(items.get(3)?.payload).toBe(`BLOB_B_${'y'.repeat(9000)}`);
            expect(items.get(100)?.tag).toBe('compact-tag');

            const compactIds = await lookupItemsByTag(rCtx, rTable, 'compact-tag');
            expect(compactIds).toEqual([100, 101, 102]);

            // Verify analytics DB restored
            const aCtx = restoredDbm.getDatabase('analytics');
            const analyticsKey = buildRowKey('metrics', serializeKeyValue(100), 'public');
            const metricVal = await aCtx.lsm.getVersioned(analyticsKey, Infinity);
            expect(fromStorageRow(metricVal)).toEqual([100, 'ok']);

            // Verify database-scoped backup & restore of single database
            const singleDbBackupDir = await makeTempDir('rel-single-bak-');
            const singleDbRestoreDir = await makeTempDir('rel-single-rst-');
            const singleSummary = await restoredDbm.backup(singleDbBackupDir, {
                scope: 'database',
                database: 'analytics',
                overwrite: true
            });
            expect(Object.keys(singleSummary.databases)).toEqual(['analytics']);
            await restoreBackup(singleDbBackupDir, singleDbRestoreDir, { overwrite: true });

            await restoredDbm.closeAll();

            const singleRestored = new DatabaseManager(singleDbRestoreDir, { walCheckpointIntervalMs: 0 });
            await singleRestored.open();
            try {
                expect(singleRestored.hasDatabase('analytics')).toBe(true);
                const saCtx = singleRestored.getDatabase('analytics');
                const val = await saCtx.lsm.getVersioned(analyticsKey, Infinity);
                expect(fromStorageRow(val)).toEqual([100, 'ok']);
            } finally {
                await singleRestored.closeAll();
            }
        } finally {
            await restoredDbm.closeAll().catch(() => {});
        }
    });

    test('verifyBackup detects file tampering and safety guards block invalid backup/restore targets', async () => {
        const rootDir = await makeTempDir('rel-verify-src-');
        const backupDir = await makeTempDir('rel-verify-bak-');
        const restoreDir = await makeTempDir('rel-verify-rst-');

        const dbm = new DatabaseManager(rootDir, { walCheckpointIntervalMs: 0 });
        await dbm.open();
        try {
            const ctx = dbm.getDatabase('relational');
            await ctx.catalog.createTable(
                'public',
                't1',
                [{ name: 'id', dataType: 'INTEGER', primaryKey: true }],
                { primaryKeyColumns: ['id'] }
            );

            // Refuse backing up into live rootDataDir or subdirectory
            await expect(dbm.backup(rootDir, { overwrite: true })).rejects.toThrow(/cannot match or overlap/);
            await expect(dbm.backup(path.join(rootDir, 'nested_bak'))).rejects.toThrow(/cannot match or overlap/);

            await dbm.backup(backupDir, { overwrite: true });

            // Refuse non-empty backup target without overwrite
            await expect(dbm.backup(backupDir)).rejects.toThrow(/already exists and is not empty/);
        } finally {
            await dbm.closeAll();
        }

        // Refuse restore into a directory held by a live postmaster.pid
        await fs.writeFile(
            path.join(restoreDir, LOCK_FILENAME),
            JSON.stringify({ pid: process.pid, startedAt: new Date().toISOString() })
        );
        await expect(restoreBackup(backupDir, restoreDir, { overwrite: true })).rejects.toThrow(/locked by a running database process/);
        await fs.unlink(path.join(restoreDir, LOCK_FILENAME));

        // Flip 1 byte in a backed-up SST/MANIFEST file and ensure verify + restore both fail
        const metaRaw = await fs.readFile(path.join(backupDir, BACKUP_META_FILENAME), 'utf8');
        const meta = JSON.parse(metaRaw);
        const manifestEntry = meta.files.find((f) => f.path === 'MANIFEST');
        expect(manifestEntry).toBeDefined();

        const targetFile = path.join(backupDir, manifestEntry.path);
        const origBytes = await fs.readFile(targetFile);
        const corrupted = Buffer.from(origBytes);
        corrupted[0] = corrupted[0] ^ 0xFF;
        await fs.writeFile(targetFile, corrupted);

        await expect(verifyBackup(backupDir)).rejects.toThrow(/SHA-256 checksum mismatch/);
        await expect(restoreBackup(backupDir, restoreDir, { overwrite: true })).rejects.toThrow(/SHA-256 checksum mismatch/);
    });

    test('WAL archiving and PITR recover accurately by targetTxId, targetTime, and full catch-up', async () => {
        expect(() => parseWalArchiveConfig({ WAL_ARCHIVE_COMMAND: 'cp %p /tmp/' })).toThrow(/requires WAL_ARCHIVE_DIR/);
        expect(parseWalArchiveConfig({ WAL_ARCHIVE_DIR: '/tmp/wal', WAL_ARCHIVE_COMMAND: 'true %p %f' })).toEqual({
            archiveDir: '/tmp/wal',
            archiveCommand: 'true %p %f'
        });

        const rootDir = await makeTempDir('rel-pitr-src-');
        const archiveDir = await makeTempDir('rel-pitr-wal-');
        const commandLogDir = await makeTempDir('rel-pitr-cmd-');
        const backupDir = await makeTempDir('rel-pitr-bak-');

        const cmdLogFile = path.join(commandLogDir, 'archived.log');
        const archiveCommand = `printf '%s|%s\\n' %p %f >> ${JSON.stringify(cmdLogFile)}`;

        const dbm = new DatabaseManager(rootDir, {
            walCheckpointIntervalMs: 0,
            walArchiveDir: archiveDir,
            walArchiveCommand: archiveCommand
        });
        await dbm.open();

        let txBeforeBackup;
        let txAfterBatch1;
        let timeAfterBatch1;
        let timeAfterBatch2;

        try {
            const ctx = dbm.getDatabase('relational');
            const table = await ctx.catalog.createTable(
                'public',
                'items',
                TABLE_ITEMS_SCHEMA.columns,
                { primaryKeyColumns: ['id'] }
            );
            await ctx.catalog.createIndex(TABLE_ITEMS_INDEX);
            const idx = await ctx.indexManager.createIndex(TABLE_ITEMS_INDEX, table, ctx.lsm);
            ctx.unifiedWal.register('idx:public.idx_items_tag', idx.lsm);

            txBeforeBackup = await commitItemPut(ctx, table, 1, 'base', 'v1-base');
            await createBackup(dbm, backupDir, { overwrite: true });

            // Batch 1 (segment 1)
            txAfterBatch1 = await commitItemPut(ctx, table, 2, 'b1', 'v2-batch1');
            await ctx.unifiedWal.checkpointAll();
            await delay(40);
            timeAfterBatch1 = Date.now();
            await delay(40);

            // Batch 2 (segment 2)
            await commitItemPut(ctx, table, 3, 'b2', 'v3-batch2');
            await ctx.unifiedWal.checkpointAll();
            await delay(40);
            timeAfterBatch2 = Date.now();
            await delay(40);

            // Batch 3: overwrite row 1 and insert row 4 (archived on close or failed-cmd test)
            await commitItemPut(ctx, table, 1, 'b3', 'v1-updated-b3');
            await commitItemPut(ctx, table, 4, 'b3', 'v4-batch3');

            // Verify archiveCommand failure blocks WAL truncation so no WAL data is lost
            const walBeforeFail = ctx.unifiedWal.wal.sizeBytes;
            expect(walBeforeFail).toBeGreaterThan(0);
            const origCmd = ctx.walArchive.archiveCommand;
            ctx.walArchive.archiveCommand = 'exit 1';
            await expect(ctx.unifiedWal.checkpointAll()).rejects.toThrow(/WAL archive failed/);
            expect(ctx.unifiedWal.wal.sizeBytes).toBe(walBeforeFail);
            ctx.walArchive.archiveCommand = origCmd;
        } finally {
            await dbm.closeAll();
        }

        // Verify archive index & shell archiveCommand execution
        const archivedSegments = await WalArchive.readIndex(archiveDir, 'relational');
        expect(archivedSegments.length).toBeGreaterThanOrEqual(4);
        const cmdLogLines = (await fs.readFile(cmdLogFile, 'utf8')).trim().split('\n');
        expect(cmdLogLines.length).toBe(archivedSegments.length);

        // Validation guards on restoreBackup PITR options
        const badRestoreDir = await makeTempDir('rel-pitr-bad-');
        await expect(
            restoreBackup(backupDir, badRestoreDir, { targetTxId: 99 })
        ).rejects.toThrow(/requires walArchiveDir/);
        await expect(
            restoreBackup(backupDir, badRestoreDir, { walArchiveDir: archiveDir, targetTxId: txAfterBatch1, targetTime: timeAfterBatch1 })
        ).rejects.toThrow(/Cannot specify both targetTxId and targetTime/);
        await expect(
            restoreBackup(backupDir, badRestoreDir, { walArchiveDir: archiveDir, targetTxId: txBeforeBackup - 1 })
        ).rejects.toThrow(/earlier than base backup commit timestamp/);

        // PITR 1: Recover strictly up to txAfterBatch1 (id=1 'base' + id=2 'b1'; id=3,4 absent)
        const rstByTxDir = await makeTempDir('rel-pitr-tx-');
        const txPitr = await restoreBackup(backupDir, rstByTxDir, {
            walArchiveDir: archiveDir,
            targetTxId: txAfterBatch1,
            overwrite: true
        });
        expect(txPitr.pitrApplied).toBe(true);

        const dbTx = new DatabaseManager(rstByTxDir, { walCheckpointIntervalMs: 0 });
        await dbTx.open();
        try {
            const ctx = dbTx.getDatabase('relational');
            const table = ctx.catalog.resolveTable('public', 'items');
            const rows = await readAllItems(ctx);
            expect([...rows.keys()].sort((a, b) => a - b)).toEqual([1, 2]);
            expect(rows.get(1)?.payload).toBe('v1-base');
            expect(rows.get(2)?.payload).toBe('v2-batch1');
            expect(await lookupItemsByTag(ctx, table, 'b1')).toEqual([2]);
            expect(await lookupItemsByTag(ctx, table, 'b2')).toEqual([]);
        } finally {
            await dbTx.closeAll();
        }

        // PITR 2: Recover by wall-clock targetTime after Batch 2 (id=1 'base', id=2, id=3 present; batch 3 absent)
        const rstByTimeDir = await makeTempDir('rel-pitr-time-');
        await restoreBackup(backupDir, rstByTimeDir, {
            walArchiveDir: archiveDir,
            targetTime: new Date(timeAfterBatch2).toISOString(),
            overwrite: true
        });

        const dbTime = new DatabaseManager(rstByTimeDir, { walCheckpointIntervalMs: 0 });
        await dbTime.open();
        try {
            const ctx = dbTime.getDatabase('relational');
            const table = ctx.catalog.resolveTable('public', 'items');
            const rows = await readAllItems(ctx);
            expect([...rows.keys()].sort((a, b) => a - b)).toEqual([1, 2, 3]);
            expect(rows.get(1)?.payload).toBe('v1-base');
            expect(await lookupItemsByTag(ctx, table, 'b2')).toEqual([3]);
            expect(await lookupItemsByTag(ctx, table, 'b3')).toEqual([]);
        } finally {
            await dbTime.closeAll();
        }

        // PITR 3: Full WAL archive roll-forward (no stop target) recovers all 4 writes + overwrite
        const rstFullDir = await makeTempDir('rel-pitr-full-');
        await restoreBackup(backupDir, rstFullDir, {
            walArchiveDir: archiveDir,
            overwrite: true
        });

        const dbFull = new DatabaseManager(rstFullDir, { walCheckpointIntervalMs: 0 });
        await dbFull.open();
        try {
            const ctx = dbFull.getDatabase('relational');
            const table = ctx.catalog.resolveTable('public', 'items');
            const rows = await readAllItems(ctx);
            expect([...rows.keys()].sort((a, b) => a - b)).toEqual([1, 2, 3, 4]);
            expect(rows.get(1)?.payload).toBe('v1-updated-b3');
            expect(await lookupItemsByTag(ctx, table, 'b3')).toEqual([1, 4]);
        } finally {
            await dbFull.closeAll();
        }
    });

    test('CLI bin/backup.js and bin/restore.js plus SQL BACKUP TO work end-to-end', async () => {
        const cliDataDir = await makeTempDir('rel-cli-src-');
        const cliBackupDir = await makeTempDir('rel-cli-bak-');
        const cliRestoreDir = await makeTempDir('rel-cli-rst-');

        // Seed data and close before running offline CLI backup
        const dbm = new DatabaseManager(cliDataDir, { walCheckpointIntervalMs: 0 });
        await dbm.open();
        try {
            const ctx = dbm.getDatabase('relational');
            const table = await ctx.catalog.createTable(
                'public',
                'items',
                TABLE_ITEMS_SCHEMA.columns,
                { primaryKeyColumns: ['id'] }
            );
            await commitItemPut(ctx, table, 42, 'cli', 'hello-cli');
        } finally {
            await dbm.closeAll();
        }

        const bakStdout = await execFileAsync(
            process.execPath,
            [path.join(REPO_ROOT, 'bin/backup.js'), '--data-dir', cliDataDir, '--target', cliBackupDir, '--overwrite'],
            { cwd: REPO_ROOT }
        );
        const bakJson = JSON.parse(bakStdout.stdout);
        expect(bakJson.backupDir).toBe(path.resolve(cliBackupDir));

        const verifyStdout = await execFileAsync(
            process.execPath,
            [path.join(REPO_ROOT, 'bin/restore.js'), '--backup', cliBackupDir, '--verify-only'],
            { cwd: REPO_ROOT }
        );
        expect(JSON.parse(verifyStdout.stdout).valid).toBe(true);

        const rstStdout = await execFileAsync(
            process.execPath,
            [path.join(REPO_ROOT, 'bin/restore.js'), '--backup', cliBackupDir, '--target', cliRestoreDir, '--overwrite'],
            { cwd: REPO_ROOT }
        );
        expect(JSON.parse(rstStdout.stdout).restoredDir).toBe(path.resolve(cliRestoreDir));

        const reopened = new DatabaseManager(cliRestoreDir, { walCheckpointIntervalMs: 0 });
        await reopened.open();
        try {
            const rows = await readAllItems(reopened.getDatabase('relational'));
            expect(rows.get(42)?.payload).toBe('hello-cli');
        } finally {
            await reopened.closeAll();
        }

        // Verify SQL BACKUP TO via isolated execution-engine import on dedicated tempDir
        const sqlDataDir = await makeTempDir('rel-sql-src-');
        const sqlBackupDir = await makeTempDir('rel-sql-bak-');
        const prevDataDir = process.env.DATA_DIR;
        process.env.DATA_DIR = sqlDataDir;

        const { default: parseSql } = await import('../parser/index.js');
        const { default: executeSql, shutdown } = await import('../execution-engine/index.js');
        try {
            const superSession = { transaction: null, searchPath: ['public'], user: 'postgres', sessionUser: 'postgres' };
            await executeSql(parseSql('CREATE TABLE orders (id INT PRIMARY KEY, note TEXT);'), superSession);
            await executeSql(parseSql("INSERT INTO orders VALUES (7, 'backed-up-via-sql');"), superSession);

            await executeSql(parseSql('CREATE ROLE non_super WITH LOGIN;'), superSession);
            const userSession = { transaction: null, searchPath: ['public'], user: 'non_super', sessionUser: 'non_super' };
            await expect(
                executeSql(parseSql(`BACKUP TO '${sqlBackupDir}';`), userSession)
            ).rejects.toThrow(/must be superuser to execute BACKUP/);

            const resRaw = await executeSql(parseSql(`BACKUP TO '${sqlBackupDir}';`), superSession);
            expect(JSON.parse(resRaw.slice(0, -1))).toEqual({ status: 'ok' });

            const verifyRes = await verifyBackup(sqlBackupDir);
            expect(verifyRes.valid).toBe(true);
        } finally {
            await shutdown();
            if (prevDataDir === undefined) {
                delete process.env.DATA_DIR;
            } else {
                process.env.DATA_DIR = prevDataDir;
            }
        }
    });
});
