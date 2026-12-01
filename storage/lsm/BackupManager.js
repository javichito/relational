import fs from 'node:fs/promises';
import path from 'node:path';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { isProcessAlive, LOCK_FILENAME } from '../../utils/DataDirLock.js';
import { Catalog } from '../../catalog/Catalog.js';
import { TransactionManager, TX_EPOCH_FILENAME } from '../../execution-engine/TransactionManager.js';
import { serializeAclMap, createDefaultDatabaseAcl } from '../../execution-engine/AccessControl.js';
import { formatBlobFilename } from './BlobFile.js';
import { IndexManager } from './IndexManager.js';
import { LSMTree } from './LSMTree.js';
import { UnifiedWal, UNIFIED_WAL_FILENAME } from './UnifiedWal.js';
import { formatSstFilename, fsyncDirectory, MANIFEST_FILENAME } from './VersionSet.js';
import { Wal } from './Wal.js';
import {
    computeFileSha256,
    copyFileAtomicWithSha256,
    writeFileAtomicWithSha256,
    WalArchive
} from './WalArchive.js';
import { decodeVersionedKey } from './mvccUtils.js';

export const BACKUP_META_FILENAME = 'BACKUP_META.json';
export const BACKUP_FORMAT_VERSION = 1;
const DEFAULT_DB_NAME = 'relational';

/**
 * Convert an OS path into POSIX forward-slash relative form for portable manifest storage.
 * @param {string} relPath - Relative filesystem path
 * @returns {string}
 */
function toPosixRelative(relPath) {
    return relPath.split(path.sep).join('/');
}

/**
 * Check whether `candidate` equals or lies inside `parent` using resolved canonical paths.
 * @param {string} parent - Parent directory path
 * @param {string} candidate - Candidate directory path
 * @returns {boolean}
 */
function isSameOrSubpath(parent, candidate) {
    const rel = path.relative(path.resolve(parent), path.resolve(candidate));
    return rel === '' || (!rel.startsWith('..') && !path.isAbsolute(rel));
}

/**
 * Resolve a directory path safely even if it does not yet exist on disk.
 * Resolves the deepest existing ancestor via `fs.realpath` so symlink aliases (e.g. `/var` vs `/private/var`)
 * are normalized accurately when comparing cluster root vs backup target directories.
 * @param {string} targetPath - Directory path to canonicalize
 * @returns {Promise<string>}
 */
async function resolveCanonicalMaybeMissing(targetPath) {
    const resolved = path.resolve(targetPath);
    const missingParts = [];
    let cursor = resolved;

    while (true) {
        try {
            // eslint-disable-next-line no-await-in-loop
            const real = await fs.realpath(cursor);
            return path.join(real, ...missingParts.reverse());
        } catch (err) {
            if (err.code !== 'ENOENT') {
                return resolved;
            }
            const parent = path.dirname(cursor);
            if (parent === cursor) {
                return resolved;
            }
            missingParts.push(path.basename(cursor));
            cursor = parent;
        }
    }
}

/**
 * Verify that `dirPath` does not hold a live `postmaster.pid` lockfile from an active instance.
 * @param {string} dirPath - Directory to inspect
 */
async function assertNoLiveLockfile(dirPath) {
    const lockPath = path.join(dirPath, LOCK_FILENAME);
    let raw;
    try {
        raw = await fs.readFile(lockPath, 'utf8');
    } catch (err) {
        if (err.code === 'ENOENT') {
            return;
        }
        throw err;
    }

    let parsed = null;
    try {
        if (raw.trim()) {
            parsed = JSON.parse(raw.trim());
        }
    } catch {
        parsed = null;
    }

    if (Number.isSafeInteger(parsed?.pid) && parsed.pid > 0 && isProcessAlive(parsed.pid)) {
        throw new ValidationError(
            `Target directory "${dirPath}" is currently locked by a running database process (PID ${parsed.pid})`,
            '55000'
        );
    }
}

/**
 * Prepare an empty or explicitly overwritable target directory for backup or restore output.
 * @param {string} targetDir - Target output directory
 * @param {boolean} overwrite - Whether non-empty directory contents may be replaced
 */
async function prepareTargetDirectory(targetDir, overwrite) {
    let entries = null;
    try {
        entries = await fs.readdir(targetDir);
    } catch (err) {
        if (err.code !== 'ENOENT') {
            throw err;
        }
    }

    if (entries !== null) {
        await assertNoLiveLockfile(targetDir);
        if (entries.length > 0 && !overwrite) {
            throw new ValidationError(
                `Target directory "${targetDir}" already exists and is not empty`,
                '22023'
            );
        }
        if (overwrite) {
            await Promise.all(
                entries.map((entry) => fs.rm(path.join(targetDir, entry), { recursive: true, force: true }))
            );
        }
    }

    await fs.mkdir(targetDir, { recursive: true });
}

/**
 * Read raw file bytes if present, returning `null` if the file does not exist.
 * @param {string} filePath - Path to read
 * @returns {Promise<Buffer|null>}
 */
async function readOptionalFileBuffer(filePath) {
    try {
        return await fs.readFile(filePath);
    } catch (err) {
        if (err.code === 'ENOENT') {
            return null;
        }
        throw err;
    }
}

/**
 * Synchronously pin all live SSTables and BlobFiles on an LSM tree so background compaction
 * cannot unlink them while backup copies stream to disk.
 * @param {import('./LSMTree.js').LSMTree} lsm
 * @returns {{ sstables: Array, blobSnapshot: Map, fileIds: number[], blobIds: number[], nextSstId: number, nextBlobId: number, directory: string }}
 */
function pinLsmFiles(lsm) {
    const sstables = [...lsm.sstables];
    const acquiredSsts = [];
    let blobSnapshot = null;

    try {
        for (const sst of sstables) {
            sst.acquire();
            acquiredSsts.push(sst);
        }
        blobSnapshot = lsm.blobStore.acquireAll();
    } catch (err) {
        for (const sst of acquiredSsts) {
            sst.release();
        }
        if (blobSnapshot) {
            lsm.blobStore.releaseAll(blobSnapshot);
        }
        throw err;
    }

    const fileIds = sstables.map((s) => s.id).sort((a, b) => b - a);
    const blobIds = [...blobSnapshot.keys()].sort((a, b) => b - a);
    const maxSstId = fileIds.length > 0 ? fileIds[0] : 0;
    const maxBlobId = blobIds.length > 0 ? blobIds[0] : 0;

    return {
        directory: lsm.directory,
        sstables,
        blobSnapshot,
        fileIds,
        blobIds,
        nextSstId: Math.max(lsm.versionSet.nextSstId, maxSstId + 1),
        nextBlobId: Math.max(lsm.versionSet.nextBlobId, maxBlobId + 1)
    };
}

/**
 * Release all pinned SSTables and BlobFiles held for an LSM snapshot.
 * @param {Object|null} pin - Snapshot returned by `pinLsmFiles()`
 */
function releaseLsmFiles(pin) {
    if (!pin) return;
    for (const sst of pin.sstables) {
        sst.release();
    }
    if (pin.blobSnapshot) {
        for (const blob of pin.blobSnapshot.values()) {
            blob.release();
        }
    }
}

/**
 * Release all primary and secondary index pins captured for one database.
 * @param {Object|null} snapshot - Database snapshot object containing `primaryPin` and `indexPins`
 */
function releaseDatabasePins(snapshot) {
    if (!snapshot) return;
    releaseLsmFiles(snapshot.primaryPin);
    for (const idxPin of snapshot.indexPins || []) {
        releaseLsmFiles(idxPin.pin);
    }
}

/**
 * Copy all immutable `.sst` and `.blob` files plus synthetic `LSM_MANIFEST` SNAPSHOT
 * for a single pinned LSM tree into `targetLsmDir`, recording SHA-256 digests in `fileRecords`.
 * @param {Object} pin - Snapshot produced by `pinLsmFiles()`
 * @param {string} targetLsmDir - Target directory for this LSM tree
 * @param {string} backupRootDir - Backup root for computing portable relative paths
 * @param {Array<{ path: string, sizeBytes: number, sha256: string }>} fileRecords - Accumulator array
 * @returns {Promise<void>}
 */
async function copyPinnedLsmToBackup(pin, targetLsmDir, backupRootDir, fileRecords) {
    await fs.mkdir(targetLsmDir, { recursive: true });

    const manifestRecord = {
        type: 'SNAPSHOT',
        nextSstId: pin.nextSstId,
        nextBlobId: pin.nextBlobId,
        files: pin.fileIds,
        blobs: pin.blobIds
    };
    const manifestDest = path.join(targetLsmDir, MANIFEST_FILENAME);
    const manifestHash = await writeFileAtomicWithSha256(manifestDest, `${JSON.stringify(manifestRecord)}\n`);
    fileRecords.push({
        path: toPosixRelative(path.relative(backupRootDir, manifestDest)),
        sizeBytes: manifestHash.sizeBytes,
        sha256: manifestHash.sha256
    });

    for (const sst of pin.sstables) {
        const filename = formatSstFilename(sst.id);
        const destPath = path.join(targetLsmDir, filename);
        // eslint-disable-next-line no-await-in-loop
        const { sha256, sizeBytes } = await copyFileAtomicWithSha256(sst.filePath, destPath);
        fileRecords.push({
            path: toPosixRelative(path.relative(backupRootDir, destPath)),
            sizeBytes,
            sha256
        });
    }

    for (const blob of pin.blobSnapshot.values()) {
        const filename = formatBlobFilename(blob.id);
        const destPath = path.join(targetLsmDir, filename);
        // eslint-disable-next-line no-await-in-loop
        const { sha256, sizeBytes } = await copyFileAtomicWithSha256(blob.filePath, destPath);
        fileRecords.push({
            path: toPosixRelative(path.relative(backupRootDir, destPath)),
            sizeBytes,
            sha256
        });
    }

    await fsyncDirectory(targetLsmDir);
}

/**
 * Create a consistent, hot online backup of the entire cluster (or a single named database)
 * into `targetDir`, with SHA-256 integrity checksums and WAL archive watermark metadata.
 * Concurrent queries, commits, and background compactions continue running via SSTable/BlobFile ref-counting.
 * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager} databaseManager
 * @param {string} targetDir - Destination directory for the backup
 * @param {Object} [options]
 * @param {'cluster'|'database'} [options.scope='cluster'] - Backup scope (`cluster` or single `database`)
 * @param {string|null} [options.database=null] - Database name when `scope === 'database'`
 * @param {boolean} [options.overwrite=false] - Replace existing non-empty backup directory contents
 * @returns {Promise<{ backupDir: string, createdAt: string, createdAtMs: number, scope: string, databases: Object, fileCount: number, totalBytes: number }>}
 */
export async function createBackup(databaseManager, targetDir, options = {}) {
    if (typeof targetDir !== 'string' || targetDir.trim().length === 0) {
        throw new ValidationError('Backup target directory path cannot be empty', '22023');
    }

    const scope = options.scope === 'database' ? 'database' : 'cluster';
    const overwrite = Boolean(options.overwrite);
    const requestedDb = options.database ?? null;

    if (scope === 'database') {
        if (!requestedDb || !databaseManager.hasDatabase(requestedDb)) {
            throw new ValidationError(`Database "${requestedDb}" does not exist`, '3D000');
        }
    }

    const resolvedTarget = path.resolve(targetDir);
    const [canonicalTarget, canonicalRoot] = await Promise.all([
        resolveCanonicalMaybeMissing(resolvedTarget),
        resolveCanonicalMaybeMissing(databaseManager.rootDataDir)
    ]);

    if (isSameOrSubpath(canonicalRoot, canonicalTarget) || isSameOrSubpath(canonicalTarget, canonicalRoot)) {
        throw new ValidationError(
            `Backup target directory "${targetDir}" cannot match or overlap cluster data directory "${databaseManager.rootDataDir}"`,
            '22023'
        );
    }

    await prepareTargetDirectory(resolvedTarget, overwrite);

    // Phase 1: Flush catalog stats and checkpoint WAL outside per-DB commit locks so heavy I/O
    // completes before taking the brief atomic snapshot of metadata + ref-counted LSM files.
    const initialDbNames = scope === 'database' ? [requestedDb] : databaseManager.listDatabases();
    for (const dbName of initialDbNames) {
        const ctx = databaseManager.getDatabase(dbName);
        if (!ctx) continue;
        // eslint-disable-next-line no-await-in-loop
        await ctx.catalog.flushStats();
        // eslint-disable-next-line no-await-in-loop
        await ctx.unifiedWal.checkpointAll();
    }

    // Phase 2: Snapshot cluster manifest under DDL/manifest locks, then snapshot each database
    // under commitMutex -> _checkpointMutex -> _writeMutex and copy immutable files lock-free.
    let dbNames;
    let clusterManifestBytes = null;
    if (scope === 'cluster') {
        await databaseManager._ddlMutex.runExclusive(async () => {
            dbNames = databaseManager.listDatabases();
            clusterManifestBytes = await databaseManager._manifestMutex.runExclusive(async () => {
                return await readOptionalFileBuffer(databaseManager.manifestPath);
            });
        });
    } else {
        dbNames = [requestedDb];
        if (requestedDb !== DEFAULT_DB_NAME) {
            const meta = databaseManager.getDatabaseMeta(requestedDb);
            const edit = {
                type: 'CREATE_DATABASE',
                name: requestedDb,
                owner: meta.owner || 'postgres',
                tablespace: meta.tablespace || 'pg_default',
                acl: serializeAclMap(meta.acl ?? createDefaultDatabaseAcl()),
                grantOptions: serializeAclMap(meta.grantOptions ?? new Map())
            };
            clusterManifestBytes = Buffer.from(`${JSON.stringify(edit)}\n`, 'utf8');
        }
    }

    const fileRecords = [];
    const databaseSummaries = {};

    for (const dbName of dbNames) {
        const ctx = databaseManager.getDatabase(dbName);
        if (!ctx) {
            throw new ValidationError(`Database "${dbName}" is unavailable during backup`, '55000');
        }

        let snapshot = null;
        try {
            // Checkpoint any database created concurrently between Phase 1 and Phase 2
            if (!initialDbNames.includes(dbName)) {
                // eslint-disable-next-line no-await-in-loop
                await ctx.catalog.flushStats();
                // eslint-disable-next-line no-await-in-loop
                await ctx.unifiedWal.checkpointAll();
            }

            // eslint-disable-next-line no-await-in-loop
            snapshot = await ctx.commitMutex.runExclusive(async () => {
                return ctx.unifiedWal._checkpointMutex.runExclusive(async () => {
                    return ctx.unifiedWal._writeMutex.runExclusive(async () => {
                        await ctx.unifiedWal.wal.flushPending();

                        const catalogManifestBytes = await ctx.catalog._manifestMutex.runExclusive(async () => {
                            return await readOptionalFileBuffer(ctx.catalog.manifestPath);
                        });

                        const rawEpochBytes = await readOptionalFileBuffer(path.join(ctx.dataDir, TX_EPOCH_FILENAME));
                        const minEpoch = Math.max(ctx.txManager.persistedCeiling, ctx.txManager.lastCommittedTs);
                        const epochBytes = rawEpochBytes ?? Buffer.from(`${JSON.stringify({ ceiling: minEpoch })}\n`, 'utf8');
                        const walDeltaBytes = await readOptionalFileBuffer(ctx.unifiedWal.wal.path);

                        const primaryPin = pinLsmFiles(ctx.lsm);
                        const indexPins = [];
                        try {
                            for (const idx of ctx.indexManager.getAllIndexes()) {
                                const idxSchema = idx.indexDef.schema ?? 'public';
                                indexPins.push({
                                    qualifiedName: `${idxSchema}.${idx.indexDef.name}`,
                                    dirBasename: path.basename(idx.directory),
                                    pin: pinLsmFiles(idx.lsm)
                                });
                            }
                        } catch (err) {
                            releaseLsmFiles(primaryPin);
                            for (const idxEntry of indexPins) {
                                releaseLsmFiles(idxEntry.pin);
                            }
                            throw err;
                        }

                        return {
                            catalogManifestBytes,
                            epochBytes,
                            walDeltaBytes,
                            lastCommittedTs: ctx.txManager.lastCommittedTs,
                            epochCeiling: ctx.txManager.persistedCeiling,
                            baseArchiveSeq: ctx.unifiedWal.getLastArchivedSeq(),
                            primaryPin,
                            indexPins
                        };
                    });
                });
            });

            // All database write/checkpoint locks are now released; stream immutable files lock-free.
            const relativeDir = dbName === DEFAULT_DB_NAME ? '.' : path.join('databases', dbName);
            const targetDbDir = relativeDir === '.' ? resolvedTarget : path.join(resolvedTarget, relativeDir);
            // eslint-disable-next-line no-await-in-loop
            await fs.mkdir(targetDbDir, { recursive: true });

            if (snapshot.catalogManifestBytes !== null) {
                const catalogDest = path.join(targetDbDir, 'MANIFEST');
                // eslint-disable-next-line no-await-in-loop
                const hashRes = await writeFileAtomicWithSha256(catalogDest, snapshot.catalogManifestBytes);
                fileRecords.push({
                    path: toPosixRelative(path.relative(resolvedTarget, catalogDest)),
                    sizeBytes: hashRes.sizeBytes,
                    sha256: hashRes.sha256
                });
            }

            const epochDest = path.join(targetDbDir, TX_EPOCH_FILENAME);
            // eslint-disable-next-line no-await-in-loop
            const epochHash = await writeFileAtomicWithSha256(epochDest, snapshot.epochBytes);
            fileRecords.push({
                path: toPosixRelative(path.relative(resolvedTarget, epochDest)),
                sizeBytes: epochHash.sizeBytes,
                sha256: epochHash.sha256
            });

            const hasWalDelta = Boolean(snapshot.walDeltaBytes && snapshot.walDeltaBytes.length > 0);
            if (hasWalDelta) {
                const walDest = path.join(targetDbDir, UNIFIED_WAL_FILENAME);
                // eslint-disable-next-line no-await-in-loop
                const walHash = await writeFileAtomicWithSha256(walDest, snapshot.walDeltaBytes);
                fileRecords.push({
                    path: toPosixRelative(path.relative(resolvedTarget, walDest)),
                    sizeBytes: walHash.sizeBytes,
                    sha256: walHash.sha256
                });
            }

            // eslint-disable-next-line no-await-in-loop
            await copyPinnedLsmToBackup(snapshot.primaryPin, targetDbDir, resolvedTarget, fileRecords);

            const targetIndexesDir = path.join(targetDbDir, 'indexes');
            // eslint-disable-next-line no-await-in-loop
            await fs.mkdir(targetIndexesDir, { recursive: true });
            const indexMetaList = [];
            for (const idxEntry of snapshot.indexPins) {
                const targetIdxDir = path.join(targetIndexesDir, idxEntry.dirBasename);
                // eslint-disable-next-line no-await-in-loop
                await copyPinnedLsmToBackup(idxEntry.pin, targetIdxDir, resolvedTarget, fileRecords);
                indexMetaList.push(idxEntry.qualifiedName);
            }
            // eslint-disable-next-line no-await-in-loop
            await fsyncDirectory(targetIndexesDir);
            // eslint-disable-next-line no-await-in-loop
            await fsyncDirectory(targetDbDir);

            databaseSummaries[dbName] = {
                relativeDir: toPosixRelative(relativeDir),
                lastCommittedTs: snapshot.lastCommittedTs,
                epochCeiling: snapshot.epochCeiling,
                baseArchiveSeq: snapshot.baseArchiveSeq,
                hasWalDelta,
                indexes: indexMetaList.sort()
            };
        } finally {
            releaseDatabasePins(snapshot);
        }
    }

    if (clusterManifestBytes !== null) {
        const clusterManifestDest = path.join(resolvedTarget, 'DATABASES_MANIFEST');
        const clusterHash = await writeFileAtomicWithSha256(clusterManifestDest, clusterManifestBytes);
        fileRecords.push({
            path: 'DATABASES_MANIFEST',
            sizeBytes: clusterHash.sizeBytes,
            sha256: clusterHash.sha256
        });
    }

    const createdAtMs = Date.now();
    const createdAt = new Date(createdAtMs).toISOString();
    const totalBytes = fileRecords.reduce((acc, f) => acc + f.sizeBytes, 0);

    const backupMeta = {
        version: BACKUP_FORMAT_VERSION,
        createdAt,
        createdAtMs,
        scope,
        ...(scope === 'database' ? { database: requestedDb } : {}),
        databases: databaseSummaries,
        fileCount: fileRecords.length,
        totalBytes,
        files: fileRecords
    };

    const metaDest = path.join(resolvedTarget, BACKUP_META_FILENAME);
    await writeFileAtomicWithSha256(metaDest, `${JSON.stringify(backupMeta, null, 2)}\n`);
    await fsyncDirectory(resolvedTarget);

    return {
        backupDir: resolvedTarget,
        createdAt,
        createdAtMs,
        scope,
        databases: databaseSummaries,
        fileCount: fileRecords.length,
        totalBytes
    };
}

/**
 * Load and structurally validate `BACKUP_META.json` from `backupDir`.
 * @param {string} backupDir - Backup directory path
 * @returns {Promise<{ resolvedBackupDir: string, meta: Object }>}
 */
async function loadBackupMetadata(backupDir) {
    if (typeof backupDir !== 'string' || backupDir.trim().length === 0) {
        throw new ValidationError('Backup directory path cannot be empty', '22023');
    }
    const resolvedBackupDir = path.resolve(backupDir);
    const metaPath = path.join(resolvedBackupDir, BACKUP_META_FILENAME);

    let raw;
    try {
        raw = await fs.readFile(metaPath, 'utf8');
    } catch (err) {
        if (err.code === 'ENOENT') {
            throw new Error(`Invalid backup directory "${resolvedBackupDir}": missing ${BACKUP_META_FILENAME}`, { cause: err });
        }
        throw err;
    }

    let meta;
    try {
        meta = JSON.parse(raw);
    } catch (err) {
        throw new Error(`Corrupt ${BACKUP_META_FILENAME} in "${resolvedBackupDir}": ${err.message}`, { cause: err });
    }

    if (
        !meta ||
        meta.version !== BACKUP_FORMAT_VERSION ||
        typeof meta.databases !== 'object' ||
        meta.databases === null ||
        !Array.isArray(meta.files)
    ) {
        throw new Error(`Unsupported or corrupt ${BACKUP_META_FILENAME} in "${resolvedBackupDir}"`);
    }

    return { resolvedBackupDir, meta };
}

/**
 * Verify `BACKUP_META.json` and recompute SHA-256 checksums + byte sizes for every file in a backup.
 * @param {string} backupDir - Path to an existing backup directory
 * @returns {Promise<{ valid: true, meta: Object, fileCount: number, totalBytes: number }>}
 */
export async function verifyBackup(backupDir) {
    const { resolvedBackupDir, meta } = await loadBackupMetadata(backupDir);
    let totalBytes = 0;

    for (const fileEntry of meta.files) {
        if (!fileEntry || typeof fileEntry.path !== 'string' || path.isAbsolute(fileEntry.path)) {
            throw new Error(`Invalid file entry path in ${BACKUP_META_FILENAME}: ${fileEntry?.path}`);
        }
        const resolvedFile = path.resolve(resolvedBackupDir, fileEntry.path);
        if (!isSameOrSubpath(resolvedBackupDir, resolvedFile)) {
            throw new Error(`Illegal path traversal detected in ${BACKUP_META_FILENAME}: ${fileEntry.path}`);
        }

        // eslint-disable-next-line no-await-in-loop
        const { sha256, sizeBytes } = await computeFileSha256(resolvedFile);
        if (sizeBytes !== fileEntry.sizeBytes) {
            throw new Error(
                `Backup file size mismatch for ${fileEntry.path}: expected ${fileEntry.sizeBytes}, got ${sizeBytes}`
            );
        }
        if (sha256 !== fileEntry.sha256) {
            throw new Error(
                `Backup file SHA-256 checksum mismatch for ${fileEntry.path}: expected ${fileEntry.sha256}, got ${sha256}`
            );
        }
        totalBytes += sizeBytes;
    }

    return {
        valid: true,
        meta,
        fileCount: meta.files.length,
        totalBytes
    };
}

/**
 * Replay archived WAL segments for a single restored database up to `effectiveTargetTxId`
 * (or full archive catch-up when `Infinity`), then flush and checkpoint the restored storage.
 * @param {string} dbName - Database name
 * @param {string} dbDir - Restored database filesystem directory
 * @param {Object} dbMeta - Base backup metadata for this database
 * @param {Array<Object>} segments - Verified archive index entries sorted ascending by `seq`
 * @param {string} walArchiveDir - Root WAL archive directory
 * @param {number} effectiveTargetTxId - Inclusive MVCC commit timestamp stop target
 * @returns {Promise<{ targetTxId: number|null, segmentsReplayed: number, entriesApplied: number, entriesSkipped: number }>}
 */
async function replayArchivedSegmentsForDatabase(
    dbName,
    dbDir,
    dbMeta,
    segments,
    walArchiveDir,
    effectiveTargetTxId
) {
    let txManager = null;
    let lsm = null;
    let catalog = null;
    let indexManager = null;
    let unifiedWal = null;
    let replayedSegments = 0;
    let entriesApplied = 0;
    let entriesSkipped = 0;

    try {
        txManager = new TransactionManager(dbDir);
        await txManager.open();
        const getSafeGcTs = () => txManager.getSafeGcTs();
        const isCommitInvisible = (txId) => txManager.isCommitInvisible(txId);
        const isCommitAborted = (txId) => txManager.isCommitAborted(txId);
        const getAbortedCommitTs = () => txManager.getAbortedCommitTs();

        lsm = new LSMTree(dbDir, {
            externalWal: true,
            getSafeGcTs,
            isCommitInvisible,
            isCommitAborted,
            getAbortedCommitTs
        });
        await lsm.open();

        catalog = new Catalog(dbDir);
        await catalog.open();

        unifiedWal = new UnifiedWal(dbDir, {
            isCommitAborted,
            getAbortedCommitTs,
            onReplayEntry: (entry) => {
                const { txId, isVersioned } = decodeVersionedKey(entry.key);
                if (isVersioned) {
                    txManager.observeReplayedTs(txId);
                }
            }
        });
        unifiedWal.register('primary', lsm);

        indexManager = new IndexManager(dbDir, {
            getSafeGcTs,
            isCommitInvisible,
            isCommitAborted,
            getAbortedCommitTs
        });
        await indexManager.init(catalog.tables);
        for (const index of indexManager.getAllIndexes()) {
            const idxSchema = index.indexDef.schema ?? 'public';
            unifiedWal.register(`idx:${idxSchema}.${index.indexDef.name}`, index.lsm);
        }

        // Open UnifiedWal first so any base backup `unified.log` delta replays ahead of archive segments.
        await unifiedWal.open();

        const dbArchiveDir = path.join(path.resolve(walArchiveDir), dbName);
        let sawBeyondTarget = false;

        const applyArchiveEntry = async (lsmName, entry) => {
            const { txId, isVersioned } = decodeVersionedKey(entry.key);
            if (isVersioned) {
                if (txId > effectiveTargetTxId) {
                    sawBeyondTarget = true;
                    entriesSkipped += 1;
                    return;
                }
                txManager.observeReplayedTs(txId);
                if (txManager.isCommitAborted(txId)) {
                    entriesSkipped += 1;
                    return;
                }
            } else if (sawBeyondTarget) {
                entriesSkipped += 1;
                return;
            }

            const targetLsm = unifiedWal.lsmRegistry.get(lsmName);
            if (!targetLsm) {
                return;
            }
            if (typeof targetLsm.applyExternalBatchSync === 'function') {
                targetLsm.applyExternalBatchSync([entry]);
            } else {
                await targetLsm.memtable.batchPut([entry], { skipWal: true });
            }
            entriesApplied += 1;
        };

        for (const seg of segments) {
            if (seg.minTxId !== null && seg.minTxId > effectiveTargetTxId) {
                break;
            }

            const segWal = new Wal(dbArchiveDir, seg.filename);
            // eslint-disable-next-line no-await-in-loop
            await segWal.replay(
                async (entry) => applyArchiveEntry('primary', entry),
                async (lsmName, entry) => applyArchiveEntry(lsmName, entry),
                { readOnly: true }
            );
            replayedSegments += 1;
        }

        // Ensure restored epoch ceiling and memtables are durably flushed to SSTables without re-archiving.
        if (dbMeta.lastCommittedTs > 0) {
            txManager.observeReplayedTs(dbMeta.lastCommittedTs);
        }
        await txManager.finalizeRecovery();
        await unifiedWal.checkpointAll();
        await catalog.flushStats();

        return {
            targetTxId: Number.isFinite(effectiveTargetTxId) ? effectiveTargetTxId : null,
            segmentsReplayed: replayedSegments,
            entriesApplied,
            entriesSkipped
        };
    } finally {
        if (txManager) {
            txManager.close();
        }
        if (unifiedWal && unifiedWal.state !== 'CLOSED') {
            await unifiedWal.close().catch(() => {});
        }
        if (indexManager && indexManager.state !== 'CLOSED') {
            await indexManager.close().catch(() => {});
        }
        if (lsm) {
            await lsm.close().catch(() => {});
        }
        if (catalog && catalog.state !== Catalog.State.CLOSED) {
            await catalog.close().catch(() => {});
        }
    }
}

/**
 * Resolve the inclusive MVCC commit timestamp stop target for PITR replay of `dbName`.
 * @param {string} dbName - Database name
 * @param {Object} dbMeta - Base backup database metadata
 * @param {Object} backupMeta - Root `BACKUP_META.json` object
 * @param {Array<Object>} segments - Candidate WAL archive segments newer than `dbMeta.baseArchiveSeq`
 * @param {string} walArchiveDir - Root WAL archive directory
 * @param {number|undefined} targetTxId - Explicit MVCC transaction stop target
 * @param {number|null} targetTimeMs - Explicit wall-clock millisecond stop target
 * @returns {Promise<number>}
 */
async function resolvePitrTargetTxId(
    dbName,
    dbMeta,
    backupMeta,
    segments,
    walArchiveDir,
    targetTxId,
    targetTimeMs
) {
    if (targetTxId !== undefined) {
        if (targetTxId < (dbMeta.lastCommittedTs ?? 0)) {
            throw new ValidationError(
                `Cannot restore database "${dbName}" to targetTxId ${targetTxId} earlier than base backup commit timestamp ${dbMeta.lastCommittedTs}`,
                '22023'
            );
        }
        return targetTxId;
    }

    if (targetTimeMs !== null) {
        if (targetTimeMs < backupMeta.createdAtMs) {
            throw new ValidationError(
                `Cannot restore to targetTime earlier than base backup timestamp ${backupMeta.createdAt}`,
                '22023'
            );
        }

        let resolvedTxId = dbMeta.lastCommittedTs ?? 0;
        for (const seg of segments) {
            // eslint-disable-next-line no-await-in-loop
            const segMeta = await WalArchive.readSegmentMeta(walArchiveDir, dbName, seg.seq);
            if (Array.isArray(segMeta?.txCommitTimes) && segMeta.txCommitTimes.length > 0) {
                for (const [txId, commitMs] of segMeta.txCommitTimes) {
                    if (commitMs <= targetTimeMs && txId > resolvedTxId) {
                        resolvedTxId = txId;
                    }
                }
            } else if (seg.archivedAtMs <= targetTimeMs && seg.maxTxId !== null && seg.maxTxId > resolvedTxId) {
                resolvedTxId = seg.maxTxId;
            }
        }
        return resolvedTxId;
    }

    return Infinity;
}

/**
 * Restore a backup created by `createBackup()` into `targetDataDir`, optionally replaying
 * archived WAL segments for Point-in-Time Recovery (`targetTxId` or `targetTime`).
 * Must be executed offline before opening a `DatabaseManager` against `targetDataDir`.
 * @param {string} backupDir - Source backup directory
 * @param {string} targetDataDir - Destination cluster data directory
 * @param {Object} [options]
 * @param {string|null} [options.walArchiveDir=null] - Root WAL archive directory for PITR / roll-forward
 * @param {number} [options.targetTxId] - Inclusive MVCC commit timestamp stop target (requires `walArchiveDir`)
 * @param {string|number|Date} [options.targetTime] - Inclusive wall-clock PITR timestamp stop target (requires `walArchiveDir`)
 * @param {boolean} [options.overwrite=false] - Allow overwriting a non-empty `targetDataDir`
 * @param {boolean} [options.verify=true] - Verify all backup file SHA-256 checksums before restoring
 * @returns {Promise<{ restoredDir: string, backupMeta: Object, pitrApplied: boolean, databases: Object }>}
 */
export async function restoreBackup(backupDir, targetDataDir, options = {}) {
    if (typeof targetDataDir !== 'string' || targetDataDir.trim().length === 0) {
        throw new ValidationError('Restore target data directory path cannot be empty', '22023');
    }

    const {
        walArchiveDir = null,
        targetTxId = undefined,
        targetTime = undefined,
        overwrite = false,
        verify = true
    } = options;

    if (targetTxId !== undefined && targetTime !== undefined) {
        throw new ValidationError('Cannot specify both targetTxId and targetTime for restore', '22023');
    }
    if ((targetTxId !== undefined || targetTime !== undefined) && !walArchiveDir) {
        throw new ValidationError('Point-in-Time Recovery (targetTxId or targetTime) requires walArchiveDir', '22023');
    }
    if (targetTxId !== undefined && (!Number.isSafeInteger(targetTxId) || targetTxId < 0)) {
        throw new ValidationError(`Invalid targetTxId "${targetTxId}": expected non-negative safe integer`, '22023');
    }

    let targetTimeMs = null;
    if (targetTime !== undefined) {
        if (targetTime instanceof Date) {
            targetTimeMs = targetTime.getTime();
        } else if (typeof targetTime === 'number') {
            targetTimeMs = targetTime;
        } else {
            const rawStr = String(targetTime).trim();
            targetTimeMs = /^\d+$/.test(rawStr) ? Number(rawStr) : Date.parse(rawStr);
        }
        if (!Number.isFinite(targetTimeMs)) {
            throw new ValidationError(`Invalid targetTime "${targetTime}": expected ISO-8601 timestamp or epoch ms`, '22023');
        }
    }

    const resolvedTargetDir = path.resolve(targetDataDir);
    const { resolvedBackupDir, meta } = verify
        ? { resolvedBackupDir: path.resolve(backupDir), meta: (await verifyBackup(backupDir)).meta }
        : await loadBackupMetadata(backupDir);

    const canonicalBackup = await resolveCanonicalMaybeMissing(resolvedBackupDir);
    const canonicalTarget = await resolveCanonicalMaybeMissing(resolvedTargetDir);
    if (isSameOrSubpath(canonicalBackup, canonicalTarget) || isSameOrSubpath(canonicalTarget, canonicalBackup)) {
        throw new ValidationError(
            'Restore target directory cannot match or overlap source backup directory',
            '22023'
        );
    }

    await prepareTargetDirectory(resolvedTargetDir, overwrite);

    // Stage 1: Copy base backup files verbatim with fsync durability (never copying lockfiles).
    const createdDirs = new Set();
    for (const fileEntry of meta.files) {
        if (path.basename(fileEntry.path) === LOCK_FILENAME) {
            continue;
        }
        const srcPath = path.resolve(resolvedBackupDir, fileEntry.path);
        const destPath = path.resolve(resolvedTargetDir, fileEntry.path);
        const destDir = path.dirname(destPath);
        if (!createdDirs.has(destDir)) {
            // eslint-disable-next-line no-await-in-loop
            await fs.mkdir(destDir, { recursive: true });
            createdDirs.add(destDir);
        }
        // eslint-disable-next-line no-await-in-loop
        const copied = await copyFileAtomicWithSha256(srcPath, destPath);
        if (copied.sha256 !== fileEntry.sha256) {
            throw new Error(`Checksum verification failed while copying ${fileEntry.path}`);
        }
    }
    await fs.mkdir(path.join(resolvedTargetDir, 'databases'), { recursive: true });

    // Stage 2: Replay archived WAL segments after base backup for each restored database.
    const perDbRecoverySummary = {};
    if (walArchiveDir) {
        for (const [dbName, dbMeta] of Object.entries(meta.databases)) {
            // eslint-disable-next-line no-await-in-loop
            const allSegments = await WalArchive.readIndex(walArchiveDir, dbName);
            const candidateSegments = allSegments.filter((seg) => seg.seq > (dbMeta.baseArchiveSeq ?? 0));

            for (const seg of candidateSegments) {
                const segPath = path.join(path.resolve(walArchiveDir), dbName, seg.filename);
                // eslint-disable-next-line no-await-in-loop
                await WalArchive.verifySegment(segPath, seg.sha256);
            }

            // eslint-disable-next-line no-await-in-loop
            const effectiveTargetTxId = await resolvePitrTargetTxId(
                dbName,
                dbMeta,
                meta,
                candidateSegments,
                walArchiveDir,
                targetTxId,
                targetTimeMs
            );

            const dbDir = dbMeta.relativeDir === '.'
                ? resolvedTargetDir
                : path.join(resolvedTargetDir, dbMeta.relativeDir);

            // eslint-disable-next-line no-await-in-loop
            perDbRecoverySummary[dbName] = await replayArchivedSegmentsForDatabase(
                dbName,
                dbDir,
                dbMeta,
                candidateSegments,
                walArchiveDir,
                effectiveTargetTxId
            );
        }
    }

    return {
        restoredDir: resolvedTargetDir,
        backupMeta: meta,
        pitrApplied: Boolean(walArchiveDir),
        databases: perDbRecoverySummary
    };
}
