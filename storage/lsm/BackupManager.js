import path from 'node:path';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { isProcessAlive, LOCK_FILENAME } from '../../utils/DataDirLock.js';
import { formatManifestLine } from '../../utils/ManifestIo.js';
import { defaultRealEnv } from '../../utils/env/index.js';
import { Catalog } from '../../catalog/Catalog.js';
import { TransactionManager, TX_EPOCH_FILENAME } from '../../execution-engine/TransactionManager.js';
import { serializeAclMap, createDefaultDatabaseAcl } from '../../execution-engine/AccessControl.js';
import { formatBlobFilename } from './BlobFile.js';
import { IndexManager } from './IndexManager.js';
import { buildRowScanRange, parseRowKey } from './keyUtils.js';
import { LSMTree } from './LSMTree.js';
import { UnifiedWal, UNIFIED_WAL_FILENAME } from './UnifiedWal.js';
import { formatSstFilename, fsyncDirectory, MANIFEST_FILENAME, writeAll } from './VersionSet.js';
import { Wal } from './Wal.js';
import {
    computeFileSha256,
    copyFileAtomicWithSha256,
    formatWalManifestFilename,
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
async function resolveCanonicalMaybeMissing(targetPath, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    const resolved = path.resolve(targetPath);
    const missingParts = [];
    let cursor = resolved;

    while (true) {
        try {
            // eslint-disable-next-line no-await-in-loop
            const real = await runtime.fs.realpath(cursor);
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
 * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [env=defaultRealEnv]
 */
async function assertNoLiveLockfile(dirPath, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    const lockPath = path.join(dirPath, LOCK_FILENAME);
    let raw;
    try {
        raw = await runtime.fs.readFile(lockPath, 'utf8');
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

    if (runtime.isSimulated) {
        if (parsed && Number.isSafeInteger(parsed.simBootId) && parsed.simBootId === runtime.bootId) {
            throw new ValidationError(
                `Target directory "${dirPath}" is currently locked by an active simulated instance (bootId ${runtime.bootId})`,
                '55000'
            );
        }
        return;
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
 * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [env=defaultRealEnv]
 */
async function prepareTargetDirectory(targetDir, overwrite, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    let entries = null;
    try {
        entries = await runtime.fs.readdir(targetDir);
    } catch (err) {
        if (err.code !== 'ENOENT') {
            throw err;
        }
    }

    if (entries !== null) {
        await assertNoLiveLockfile(targetDir, runtime);
        if (entries.length > 0 && !overwrite) {
            throw new ValidationError(
                `Target directory "${targetDir}" already exists and is not empty`,
                '22023'
            );
        }
        if (overwrite) {
            await Promise.all(
                entries.map((entry) => runtime.fs.rm(path.join(targetDir, entry), { recursive: true, force: true }))
            );
        }
    }

    await runtime.fs.mkdir(targetDir, { recursive: true });
}

/**
 * Validate a restore target directory BEFORE touching or mutating its contents.
 * @param {string} targetDir - Destination directory path
 * @param {boolean} overwrite - Whether existing non-empty contents may be atomically replaced
 * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [env=defaultRealEnv]
 * @returns {Promise<{ existed: boolean, mode: number|null }>}
 */
async function validateRestoreTargetDirectory(targetDir, overwrite, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    let stat;
    try {
        stat = await runtime.fs.stat(targetDir);
    } catch (err) {
        if (err.code === 'ENOENT') {
            return { existed: false, mode: null };
        }
        throw err;
    }

    if (!stat.isDirectory()) {
        throw new ValidationError(
            `Restore target "${targetDir}" already exists and is not a directory`,
            '22023'
        );
    }

    await assertNoLiveLockfile(targetDir, runtime);
    const entries = await runtime.fs.readdir(targetDir);
    if (entries.length > 0 && !overwrite) {
        throw new ValidationError(
            `Target directory "${targetDir}" already exists and is not empty`,
            '22023'
        );
    }

    return { existed: true, mode: stat.mode & 0o777 };
}

/**
 * Recursively fsync a directory tree so all staged files and directory entries are durable
 * before an atomic directory swap.
 * @param {string} dirPath - Root directory to fsync
 * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [env=defaultRealEnv]
 * @returns {Promise<void>}
 */
export async function fsyncDirectoryTree(dirPath, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    const entries = await runtime.fs.readdir(dirPath, { withFileTypes: true });
    for (const entry of entries) {
        if (entry.isDirectory()) {
            // eslint-disable-next-line no-await-in-loop
            await fsyncDirectoryTree(path.join(dirPath, entry.name), runtime);
        }
    }
    await fsyncDirectory(dirPath, runtime);
}

/**
 * Atomically replace `targetDir` with `stagingDir`, keeping any pre-existing `targetDir` intact
 * in a sibling backup path until the swap rename succeeds and rolling back on rename failure.
 * @param {string} stagingDir - Fully staged and fsynced sibling temporary directory
 * @param {string} targetDir - Final destination directory
 * @param {number|null} targetMode - Optional POSIX mode to apply to `stagingDir`
 * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [env=defaultRealEnv]
 * @returns {Promise<void>}
 */
async function atomicSwapStagingDir(stagingDir, targetDir, targetMode, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    const parentDir = path.dirname(targetDir);
    const baseName = path.basename(targetDir);

    await runtime.fs.chmod(stagingDir, targetMode ?? 0o755);
    await assertNoLiveLockfile(targetDir, runtime);

    const backupOldDir = path.join(
        parentDir,
        `.${baseName}.restore-old-${runtime.clock.now()}-${process.pid}-${runtime.rng.randomUUID().slice(0, 8)}`
    );
    let movedOld = false;
    try {
        await runtime.fs.rename(targetDir, backupOldDir);
        movedOld = true;
    } catch (err) {
        if (err.code !== 'ENOENT') {
            throw err;
        }
    }

    try {
        await runtime.fs.rename(stagingDir, targetDir);
    } catch (swapErr) {
        if (movedOld) {
            await runtime.fs.rename(backupOldDir, targetDir).catch(() => {});
        }
        throw swapErr;
    }

    await fsyncDirectory(parentDir, runtime);
    if (movedOld) {
        await runtime.fs.rm(backupOldDir, { recursive: true, force: true }).catch(() => {});
    }
}

/**
 * Read raw file bytes if present, returning `null` if the file does not exist.
 * @param {string} filePath - Path to read
 * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [env=defaultRealEnv]
 * @returns {Promise<Buffer|null>}
 */
export async function readOptionalFileBuffer(filePath, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    try {
        return await runtime.fs.readFile(filePath);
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

    const sstById = new Map();
    for (const sst of sstables) {
        sstById.set(sst.id, sst);
    }
    const fileIds = [...sstById.keys()].sort((a, b) => b - a);
    const filesMeta = fileIds.map((id) => {
        const sst = sstById.get(id);
        const vsMeta = lsm.versionSet.getFileMeta(id);
        const level = Number.isInteger(vsMeta?.level) && vsMeta.level >= 0
            ? vsMeta.level
            : (Number.isInteger(sst?.level) && sst.level >= 0 ? sst.level : 0);
        const fileSize = Number.isFinite(sst?.fileSize) && sst.fileSize >= 0
            ? sst.fileSize
            : (Number.isFinite(vsMeta?.fileSize) && vsMeta.fileSize >= 0 ? vsMeta.fileSize : 0);
        const minKey = typeof sst?.minKey === 'string'
            ? sst.minKey
            : (typeof vsMeta?.minKey === 'string' ? vsMeta.minKey : null);
        const maxKey = typeof sst?.maxKey === 'string'
            ? sst.maxKey
            : (typeof vsMeta?.maxKey === 'string' ? vsMeta.maxKey : null);
        const rawBlobBytes = vsMeta?.blobBytes ?? sst?.blobBytes ?? null;
        const blobBytes = rawBlobBytes && typeof rawBlobBytes === 'object' && !Array.isArray(rawBlobBytes)
            ? { ...rawBlobBytes }
            : null;
        return blobBytes
            ? { id, level, fileSize, minKey, maxKey, blobBytes }
            : { id, level, fileSize, minKey, maxKey };
    });
    const blobIds = [...blobSnapshot.keys()].sort((a, b) => b - a);
    const maxSstId = fileIds.length > 0 ? fileIds[0] : 0;
    const maxBlobId = blobIds.length > 0 ? blobIds[0] : 0;

    return {
        directory: lsm.directory,
        sstables,
        blobSnapshot,
        fileIds,
        filesMeta,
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
export function releaseDatabasePins(snapshot) {
    if (!snapshot) return;
    releaseLsmFiles(snapshot.primaryPin);
    for (const idxPin of snapshot.indexPins || []) {
        releaseLsmFiles(idxPin.pin);
    }
}

/**
 * Serializes the synthetic `LSM_MANIFEST` SNAPSHOT buffer for a pinned LSM tree.
 * @param {Object} pin - Snapshot produced by `pinLsmFiles()`
 * @returns {Buffer}
 */
export function buildLsmSnapshotManifestBuffer(pin) {
    const manifestRecord = {
        type: 'SNAPSHOT',
        nextSstId: pin.nextSstId,
        nextBlobId: pin.nextBlobId,
        files: pin.fileIds,
        filesMeta: pin.filesMeta,
        blobs: pin.blobIds
    };
    return Buffer.from(`${JSON.stringify(manifestRecord)}\n`, 'utf8');
}

/**
 * Captures a consistent, ref-counted snapshot of a single database's metadata, WAL delta,
 * primary LSM files, and secondary index LSM files while briefly holding commit/WAL locks.
 * Callers must pass the returned snapshot to `releaseDatabasePins()` in a `finally` block.
 * @param {Object} ctx - Live database context from `DatabaseManager`
 * @returns {Promise<Object>}
 */
export async function captureDatabaseSnapshot(ctx) {
    return ctx.commitMutex.runExclusive(async () => {
        return ctx.unifiedWal._checkpointMutex.runExclusive(async () => {
            return ctx.unifiedWal._writeMutex.runExclusive(async () => {
                await ctx.unifiedWal.wal.flushPending();

                const ctxEnv = ctx.lsm?.env || ctx.catalog?.env || defaultRealEnv;
                const catalogManifestBytes = await ctx.catalog._manifestMutex.runExclusive(async () => {
                    return await readOptionalFileBuffer(ctx.catalog.manifestPath, ctxEnv);
                });

                const rawEpochBytes = await readOptionalFileBuffer(path.join(ctx.dataDir, TX_EPOCH_FILENAME), ctxEnv);
                const minEpoch = Math.max(ctx.txManager.persistedCeiling, ctx.txManager.lastCommittedTs);
                const epochBytes = rawEpochBytes ?? Buffer.from(`${JSON.stringify({ ceiling: minEpoch })}\n`, 'utf8');
                const walDeltaBytes = await readOptionalFileBuffer(ctx.unifiedWal.wal.path, ctxEnv);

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
                    baseDdlSeq: ctx.walArchive?.getLastDdlSeq() ?? 0,
                    primaryPin,
                    indexPins
                };
            });
        });
    });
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
async function copyPinnedLsmToBackup(pin, targetLsmDir, backupRootDir, fileRecords, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    await runtime.fs.mkdir(targetLsmDir, { recursive: true });

    const manifestDest = path.join(targetLsmDir, MANIFEST_FILENAME);
    const manifestHash = await writeFileAtomicWithSha256(manifestDest, buildLsmSnapshotManifestBuffer(pin), runtime);
    fileRecords.push({
        path: toPosixRelative(path.relative(backupRootDir, manifestDest)),
        sizeBytes: manifestHash.sizeBytes,
        sha256: manifestHash.sha256
    });

    for (const sst of pin.sstables) {
        const filename = formatSstFilename(sst.id);
        const destPath = path.join(targetLsmDir, filename);
        // eslint-disable-next-line no-await-in-loop
        const { sha256, sizeBytes } = await copyFileAtomicWithSha256(sst.filePath, destPath, runtime);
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
        const { sha256, sizeBytes } = await copyFileAtomicWithSha256(blob.filePath, destPath, runtime);
        fileRecords.push({
            path: toPosixRelative(path.relative(backupRootDir, destPath)),
            sizeBytes,
            sha256
        });
    }

    await fsyncDirectory(targetLsmDir, runtime);
}

/**
 * Serialize cluster-wide roles, role memberships, and single-database metadata into a
 * `DATABASES_MANIFEST` payload so single-database backups preserve cluster roles and ACLs.
 * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager} databaseManager
 * @param {string} requestedDb - Backed-up database name
 * @returns {Buffer}
 */
function buildSingleDatabaseClusterManifest(databaseManager, requestedDb) {
    const edits = [];
    if (Number.isSafeInteger(databaseManager.nextRoleOid)) {
        edits.push({ type: 'NEXT_ROLE_OID', nextRoleOid: databaseManager.nextRoleOid });
    }
    const roles = typeof databaseManager.listRoles === 'function' ? databaseManager.listRoles() : [];

    const postgresRole = roles.find((r) => r.name === 'postgres');
    if (postgresRole) {
        edits.push({
            type: 'ALTER_ROLE',
            name: 'postgres',
            isSuperuser: Boolean(postgresRole.isSuperuser),
            canInherit: postgresRole.canInherit !== undefined ? Boolean(postgresRole.canInherit) : true,
            canCreateRole: Boolean(postgresRole.canCreateRole),
            canCreateDb: Boolean(postgresRole.canCreateDb),
            canLogin: postgresRole.canLogin !== undefined ? Boolean(postgresRole.canLogin) : true,
            canReplication: Boolean(postgresRole.canReplication),
            connLimit: postgresRole.connLimit ?? -1,
            bypassRls: Boolean(postgresRole.bypassRls),
            passwordHash: postgresRole.passwordHash ?? null
        });
    }

    for (const role of roles) {
        if (role.name === 'postgres') continue;
        edits.push({
            type: 'CREATE_ROLE',
            oid: role.oid,
            name: role.name,
            isSuperuser: Boolean(role.isSuperuser),
            canInherit: role.canInherit !== undefined ? Boolean(role.canInherit) : true,
            canCreateRole: Boolean(role.canCreateRole),
            canCreateDb: Boolean(role.canCreateDb),
            canLogin: role.canLogin !== undefined ? Boolean(role.canLogin) : true,
            canReplication: Boolean(role.canReplication),
            connLimit: role.connLimit ?? -1,
            bypassRls: Boolean(role.bypassRls),
            passwordHash: role.passwordHash ?? null
        });
    }

    for (const role of roles) {
        for (const parentRole of role.memberOf || []) {
            edits.push({
                type: 'GRANT_ROLE',
                role: parentRole,
                grantee: role.name
            });
        }
    }

    const meta = databaseManager.getDatabaseMeta(requestedDb);
    if (requestedDb !== DEFAULT_DB_NAME) {
        edits.push({
            type: 'CREATE_DATABASE',
            name: requestedDb,
            owner: meta.owner || 'postgres',
            tablespace: meta.tablespace || 'pg_default',
            acl: serializeAclMap(meta.acl ?? createDefaultDatabaseAcl()),
            grantOptions: serializeAclMap(meta.grantOptions ?? new Map())
        });
    } else {
        edits.push({
            type: 'ALTER_DATABASE',
            name: DEFAULT_DB_NAME,
            owner: meta.owner || 'postgres',
            tablespace: meta.tablespace || 'pg_default'
        });
        edits.push({
            type: 'UPDATE_DATABASE_ACL',
            name: DEFAULT_DB_NAME,
            acl: serializeAclMap(meta.acl ?? createDefaultDatabaseAcl()),
            grantOptions: serializeAclMap(meta.grantOptions ?? new Map())
        });
    }

    return edits.length > 0
        ? Buffer.concat(edits.map((e) => formatManifestLine(e)))
        : Buffer.alloc(0);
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

    const runtime = options.env || databaseManager?.env || defaultRealEnv;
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
        resolveCanonicalMaybeMissing(resolvedTarget, runtime),
        resolveCanonicalMaybeMissing(databaseManager.rootDataDir, runtime)
    ]);

    if (isSameOrSubpath(canonicalRoot, canonicalTarget) || isSameOrSubpath(canonicalTarget, canonicalRoot)) {
        throw new ValidationError(
            `Backup target directory "${targetDir}" cannot match or overlap cluster data directory "${databaseManager.rootDataDir}"`,
            '22023'
        );
    }

    await prepareTargetDirectory(resolvedTarget, overwrite, runtime);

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
    let baseClusterDdlSeq = 0;
    await databaseManager._ddlMutex.runExclusive(async () => {
        if (databaseManager.walArchiveDir) {
            baseClusterDdlSeq = await WalArchive.getLastClusterDdlSeq(databaseManager.walArchiveDir, runtime);
        }
        if (scope === 'cluster') {
            dbNames = databaseManager.listDatabases();
            clusterManifestBytes = await databaseManager._manifestMutex.runExclusive(async () => {
                return await readOptionalFileBuffer(databaseManager.manifestPath, runtime);
            });
        } else {
            if (!databaseManager.hasDatabase(requestedDb)) {
                throw new ValidationError(`Database "${requestedDb}" does not exist`, '3D000');
            }
            dbNames = [requestedDb];
            clusterManifestBytes = buildSingleDatabaseClusterManifest(databaseManager, requestedDb);
        }
    });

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
            snapshot = await captureDatabaseSnapshot(ctx);

            // All database write/checkpoint locks are now released; stream immutable files lock-free.
            const relativeDir = dbName === DEFAULT_DB_NAME ? '.' : path.join('databases', dbName);
            const targetDbDir = relativeDir === '.' ? resolvedTarget : path.join(resolvedTarget, relativeDir);
            // eslint-disable-next-line no-await-in-loop
            await runtime.fs.mkdir(targetDbDir, { recursive: true });

            if (snapshot.catalogManifestBytes !== null) {
                const catalogDest = path.join(targetDbDir, 'MANIFEST');
                // eslint-disable-next-line no-await-in-loop
                const hashRes = await writeFileAtomicWithSha256(catalogDest, snapshot.catalogManifestBytes, runtime);
                fileRecords.push({
                    path: toPosixRelative(path.relative(resolvedTarget, catalogDest)),
                    sizeBytes: hashRes.sizeBytes,
                    sha256: hashRes.sha256
                });
            }

            const epochDest = path.join(targetDbDir, TX_EPOCH_FILENAME);
            // eslint-disable-next-line no-await-in-loop
            const epochHash = await writeFileAtomicWithSha256(epochDest, snapshot.epochBytes, runtime);
            fileRecords.push({
                path: toPosixRelative(path.relative(resolvedTarget, epochDest)),
                sizeBytes: epochHash.sizeBytes,
                sha256: epochHash.sha256
            });

            const hasWalDelta = Boolean(snapshot.walDeltaBytes && snapshot.walDeltaBytes.length > 0);
            if (hasWalDelta) {
                const walDest = path.join(targetDbDir, UNIFIED_WAL_FILENAME);
                // eslint-disable-next-line no-await-in-loop
                const walHash = await writeFileAtomicWithSha256(walDest, snapshot.walDeltaBytes, runtime);
                fileRecords.push({
                    path: toPosixRelative(path.relative(resolvedTarget, walDest)),
                    sizeBytes: walHash.sizeBytes,
                    sha256: walHash.sha256
                });
            }

            // eslint-disable-next-line no-await-in-loop
            await copyPinnedLsmToBackup(snapshot.primaryPin, targetDbDir, resolvedTarget, fileRecords, runtime);

            const targetIndexesDir = path.join(targetDbDir, 'indexes');
            // eslint-disable-next-line no-await-in-loop
            await runtime.fs.mkdir(targetIndexesDir, { recursive: true });
            const indexMetaList = [];
            for (const idxEntry of snapshot.indexPins) {
                const targetIdxDir = path.join(targetIndexesDir, idxEntry.dirBasename);
                // eslint-disable-next-line no-await-in-loop
                await copyPinnedLsmToBackup(idxEntry.pin, targetIdxDir, resolvedTarget, fileRecords, runtime);
                indexMetaList.push(idxEntry.qualifiedName);
            }
            // eslint-disable-next-line no-await-in-loop
            await fsyncDirectory(targetIndexesDir, runtime);
            // eslint-disable-next-line no-await-in-loop
            await fsyncDirectory(targetDbDir, runtime);

            databaseSummaries[dbName] = {
                relativeDir: toPosixRelative(relativeDir),
                lastCommittedTs: snapshot.lastCommittedTs,
                epochCeiling: snapshot.epochCeiling,
                baseArchiveSeq: snapshot.baseArchiveSeq,
                baseDdlSeq: snapshot.baseDdlSeq,
                hasWalDelta,
                indexes: indexMetaList.sort()
            };
        } finally {
            releaseDatabasePins(snapshot);
        }
    }

    if (clusterManifestBytes !== null) {
        const clusterManifestDest = path.join(resolvedTarget, 'DATABASES_MANIFEST');
        const clusterHash = await writeFileAtomicWithSha256(clusterManifestDest, clusterManifestBytes, runtime);
        fileRecords.push({
            path: 'DATABASES_MANIFEST',
            sizeBytes: clusterHash.sizeBytes,
            sha256: clusterHash.sha256
        });
    }

    const createdAtMs = runtime.clock.now();
    const createdAt = new Date(createdAtMs).toISOString();
    const totalBytes = fileRecords.reduce((acc, f) => acc + f.sizeBytes, 0);

    const backupMeta = {
        version: BACKUP_FORMAT_VERSION,
        createdAt,
        createdAtMs,
        scope,
        ...(scope === 'database' ? { database: requestedDb } : {}),
        baseClusterDdlSeq,
        databases: databaseSummaries,
        fileCount: fileRecords.length,
        totalBytes,
        files: fileRecords
    };

    const metaDest = path.join(resolvedTarget, BACKUP_META_FILENAME);
    await writeFileAtomicWithSha256(metaDest, `${JSON.stringify(backupMeta, null, 2)}\n`, runtime);
    await fsyncDirectory(resolvedTarget, runtime);
    await fsyncDirectory(path.dirname(resolvedTarget), runtime).catch(() => {});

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
async function loadBackupMetadata(backupDir, env = defaultRealEnv) {
    const runtime = env || defaultRealEnv;
    if (typeof backupDir !== 'string' || backupDir.trim().length === 0) {
        throw new ValidationError('Backup directory path cannot be empty', '22023');
    }
    const resolvedBackupDir = path.resolve(backupDir);
    const metaPath = path.join(resolvedBackupDir, BACKUP_META_FILENAME);

    let raw;
    try {
        raw = await runtime.fs.readFile(metaPath, 'utf8');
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

    for (const fileEntry of meta.files) {
        if (!fileEntry || typeof fileEntry.path !== 'string' || path.isAbsolute(fileEntry.path)) {
            throw new Error(`Invalid file entry path in ${BACKUP_META_FILENAME}: ${fileEntry?.path}`);
        }
        const resolvedFile = path.resolve(resolvedBackupDir, fileEntry.path);
        if (!isSameOrSubpath(resolvedBackupDir, resolvedFile)) {
            throw new Error(`Illegal path traversal detected in ${BACKUP_META_FILENAME}: ${fileEntry.path}`);
        }
    }

    return { resolvedBackupDir, meta };
}

/**
 * Verify `BACKUP_META.json` and recompute SHA-256 checksums + byte sizes for every file in a backup.
 * @param {string} backupDir - Path to an existing backup directory
 * @returns {Promise<{ valid: true, meta: Object, fileCount: number, totalBytes: number }>}
 */
export async function verifyBackup(backupDir, options = {}) {
    const runtime = options?.env || defaultRealEnv;
    const { resolvedBackupDir, meta } = await loadBackupMetadata(backupDir, runtime);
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
        const { sha256, sizeBytes } = await computeFileSha256(resolvedFile, runtime);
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
 * Replay the backup's own `unified.log` delta, archived WAL segments, and tagged catalog DDL
 * edits for a single restored database up to `effectiveTargetTxId` / `targetTimeMs`, then flush
 * and checkpoint the restored storage.
 *
 * DDL granularity:
 * - When `DDL_ARCHIVE.jsonl` is present, each catalog edit is tagged with `(afterTxId, timeMs)`
 *   where `afterTxId` is the highest committed or pending MVCC timestamp preceding the DDL edit.
 *   In `targetTxId` mode, DDL edits with `afterTxId < effectiveTargetTxId` replay before WAL entries
 *   of `txId > afterTxId`; in `targetTime` mode, DDL edits with `timeMs <= targetTimeMs` replay.
 * - When `DDL_ARCHIVE.jsonl` is absent (legacy segment-only archive), PITR falls back to the
 *   archived `XXXXXXXX.manifest` snapshot of the last segment whose boundary fits the target.
 * - Any WAL row or secondary-index entry referencing a table or index absent from the restored
 *   catalog (outside legitimately dropped objects) throws an explicit error rather than skipping.
 *
 * @param {string} dbName - Database name
 * @param {string} dbDir - Restored database filesystem directory
 * @param {Object} dbMeta - Base backup metadata for this database
 * @param {Array<Object>} segments - Verified archive index entries sorted ascending by `seq`
 * @param {string} walArchiveDir - Root WAL archive directory
 * @param {number} effectiveTargetTxId - Inclusive MVCC commit timestamp stop target
 * @param {Object} [options={}]
 * @param {Array<Object>} [options.ddlEntries=[]] - Verified `DDL_ARCHIVE.jsonl` entries newer than `dbMeta.baseDdlSeq`
 * @param {number|null} [options.targetTimeMs=null] - Explicit wall-clock PITR stop timestamp (ms)
 * @returns {Promise<{ targetTxId: number|null, segmentsReplayed: number, ddlApplied: number, entriesApplied: number, entriesSkipped: number }>}
 */
async function replayArchivedSegmentsForDatabase(
    dbName,
    dbDir,
    dbMeta,
    segments,
    walArchiveDir,
    effectiveTargetTxId,
    options = {}
) {
    const {
        ddlEntries = [],
        targetTimeMs = null,
        env = defaultRealEnv
    } = options;
    const runtime = env || defaultRealEnv;

    let txManager = null;
    let lsm = null;
    let catalog = null;
    let indexManager = null;
    let unifiedWal = null;
    let replayedSegments = 0;
    let ddlApplied = 0;
    let entriesApplied = 0;
    let entriesSkipped = 0;

    const dbArchiveDir = path.join(path.resolve(walArchiveDir), dbName);
    const indexesToRebuild = new Set();
    const droppedTables = new Set();
    const droppedSchemas = new Set();
    const droppedIndexes = new Set();

    // Determine eligible DDL edits up to the target cutoff before replaying WAL records.
    const eligibleDdl = [];
    for (const ddlEntry of ddlEntries) {
        const eligible = targetTimeMs !== null
            ? (Number.isFinite(ddlEntry.timeMs) && ddlEntry.timeMs <= targetTimeMs)
            : (Number.isFinite(effectiveTargetTxId)
                ? (ddlEntry.afterTxId ?? 0) < effectiveTargetTxId
                : true);
        if (!eligible) {
            break;
        }
        eligibleDdl.push(ddlEntry);
    }

    // Legacy fallback: when no DDL_ARCHIVE.jsonl exists, adopt the catalog snapshot from the last
    // archived WAL segment whose boundary does not exceed the PITR target.
    if (ddlEntries.length === 0) {
        let fallbackSegment = null;
        for (const seg of segments) {
            if (!seg.catalogManifestFile) continue;
            const fitsBoundary = targetTimeMs !== null
                ? (Number.isFinite(seg.archivedAtMs) && seg.archivedAtMs <= targetTimeMs)
                : (seg.maxTxId !== null ? seg.maxTxId <= effectiveTargetTxId : true);
            if (!fitsBoundary) {
                break;
            }
            fallbackSegment = seg;
        }
        if (fallbackSegment) {
            const manifestSrc = path.join(
                dbArchiveDir,
                fallbackSegment.catalogManifestFile || formatWalManifestFilename(fallbackSegment.seq)
            );
            const manifestDest = path.join(dbDir, 'MANIFEST');
            await copyFileAtomicWithSha256(manifestSrc, manifestDest, runtime);
        }
    }

    try {
        txManager = new TransactionManager(dbDir, { env: runtime });
        await txManager.open();
        const getSafeGcTs = () => txManager.getSafeGcTs();
        const isCommitInvisible = (txId) => txManager.isCommitInvisible(txId);
        const isCommitAborted = (txId) => txManager.isCommitAborted(txId);
        const getAbortedCommitTs = () => txManager.getAbortedCommitTs();

        lsm = new LSMTree(dbDir, {
            env: runtime,
            externalWal: true,
            getSafeGcTs,
            isCommitInvisible,
            isCommitAborted,
            getAbortedCommitTs
        });
        await lsm.open();

        catalog = new Catalog(dbDir, { env: runtime });
        await catalog.open();

        unifiedWal = new UnifiedWal(dbDir, {
            env: runtime,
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
            env: runtime,
            getSafeGcTs,
            isCommitInvisible,
            isCommitAborted,
            getAbortedCommitTs
        });
        await indexManager.init(catalog.tables);
        const baseIndexSet = new Set(dbMeta.indexes || []);
        for (const index of indexManager.getAllIndexes()) {
            const idxSchema = index.indexDef.schema ?? 'public';
            const qualifiedIdx = `${idxSchema}.${index.indexDef.name}`;
            if (ddlEntries.length === 0 && !baseIndexSet.has(qualifiedIdx)) {
                // Segment-snapshot fallback adopted a post-backup index without its standalone SSTables.
                // eslint-disable-next-line no-await-in-loop
                await indexManager.dropIndex(index.indexDef.name, true, idxSchema);
                indexesToRebuild.add(qualifiedIdx);
            } else {
                unifiedWal.register(`idx:${qualifiedIdx}`, index.lsm);
            }
        }

        const applySingleDdlEdit = async (edit) => {
            if (!edit || typeof edit !== 'object') return;
            if (edit.type === 'CREATE_INDEX') {
                const schemaName = edit.schema ?? edit.index?.schema ?? 'public';
                const indexName = edit.index?.name;
                const qualifiedIdx = `${schemaName}.${indexName}`;
                await catalog.applyReplicatedEdit(edit);
                if (indexManager.getIndex(indexName, schemaName)) {
                    unifiedWal.unregister(`idx:${qualifiedIdx}`);
                    await indexManager.dropIndex(indexName, true, schemaName);
                }
                droppedIndexes.delete(qualifiedIdx);
                indexesToRebuild.add(qualifiedIdx);
                ddlApplied += 1;
                return;
            }
            if (edit.type === 'DROP_INDEX') {
                const schemaName = edit.schema ?? 'public';
                const qualifiedIdx = `${schemaName}.${edit.name}`;
                unifiedWal.unregister(`idx:${qualifiedIdx}`);
                await indexManager.dropIndex(edit.name, true, schemaName);
                await catalog.applyReplicatedEdit(edit);
                indexesToRebuild.delete(qualifiedIdx);
                droppedIndexes.add(qualifiedIdx);
                ddlApplied += 1;
                return;
            }
            if (edit.type === 'DROP_TABLE') {
                const schemaName = edit.schema ?? 'public';
                const tableIndexes = catalog.getIndexesForTable(edit.name, schemaName);
                for (const idx of tableIndexes) {
                    const qualifiedIdx = `${schemaName}.${idx.name}`;
                    unifiedWal.unregister(`idx:${qualifiedIdx}`);
                    // eslint-disable-next-line no-await-in-loop
                    await indexManager.dropIndex(idx.name, true, schemaName);
                    indexesToRebuild.delete(qualifiedIdx);
                    droppedIndexes.add(qualifiedIdx);
                }
                await catalog.applyReplicatedEdit(edit);
                droppedTables.add(`${schemaName}.${edit.name}`);
                const { startKey, endKey } = buildRowScanRange(edit.name, schemaName);
                const delBatch = [];
                for await (const rowEntry of lsm.scanRaw(startKey, endKey, { resolveBlobs: false })) {
                    delBatch.push({ type: 'del', key: rowEntry.key });
                }
                if (delBatch.length > 0) {
                    lsm.applyExternalBatchSync(delBatch);
                }
                ddlApplied += 1;
                return;
            }
            if (edit.type === 'CREATE_TABLE') {
                const schemaName = edit.schema ?? 'public';
                droppedTables.delete(`${schemaName}.${edit.name}`);
                droppedSchemas.delete(schemaName);
                await catalog.applyReplicatedEdit(edit);
                ddlApplied += 1;
                return;
            }
            if (edit.type === 'DROP_SCHEMA') {
                const schema = catalog.getSchema(edit.name);
                if (schema) {
                    for (const tbl of schema.tables.values()) {
                        droppedTables.add(`${edit.name}.${tbl.name}`);
                        for (const idx of tbl.indexes.values()) {
                            const qualifiedIdx = `${edit.name}.${idx.name}`;
                            unifiedWal.unregister(`idx:${qualifiedIdx}`);
                            // eslint-disable-next-line no-await-in-loop
                            await indexManager.dropIndex(idx.name, true, edit.name);
                            indexesToRebuild.delete(qualifiedIdx);
                            droppedIndexes.add(qualifiedIdx);
                        }
                    }
                }
                droppedSchemas.add(edit.name);
                await catalog.applyReplicatedEdit(edit);
                const delBatch = [];
                for await (const rowEntry of lsm.scanRaw(`row:${edit.name}.`, `row:${edit.name}/`, { resolveBlobs: false })) {
                    delBatch.push({ type: 'del', key: rowEntry.key });
                }
                if (delBatch.length > 0) {
                    lsm.applyExternalBatchSync(delBatch);
                }
                ddlApplied += 1;
                return;
            }
            if (edit.type === 'CREATE_SCHEMA') {
                droppedSchemas.delete(edit.name);
                await catalog.applyReplicatedEdit(edit);
                ddlApplied += 1;
                return;
            }

            await catalog.applyReplicatedEdit(edit);
            ddlApplied += 1;
        };

        let ddlCursor = 0;
        const advanceDdlBeforeTx = async (txId) => {
            while (ddlCursor < eligibleDdl.length && (eligibleDdl[ddlCursor].afterTxId ?? 0) < txId) {
                // eslint-disable-next-line no-await-in-loop
                await applySingleDdlEdit(eligibleDdl[ddlCursor].edit);
                ddlCursor += 1;
            }
        };

        let sawBeyondTarget = false;

        const applyWalEntry = async (lsmName, entry) => {
            const { logicalKey, txId, isVersioned } = decodeVersionedKey(entry.key);
            if (isVersioned) {
                if (txId > effectiveTargetTxId) {
                    sawBeyondTarget = true;
                    entriesSkipped += 1;
                    return;
                }
                await advanceDdlBeforeTx(txId);
                txManager.observeReplayedTs(txId);
                if (txManager.isCommitAborted(txId)) {
                    entriesSkipped += 1;
                    return;
                }
            } else if (sawBeyondTarget) {
                entriesSkipped += 1;
                return;
            }

            if (lsmName === 'primary') {
                const parsed = parseRowKey(logicalKey);
                if (parsed !== null) {
                    const schemaName = parsed.schemaName ?? 'public';
                    const qualifiedTable = `${schemaName}.${parsed.tableName}`;
                    const table = catalog.resolveTable(schemaName, parsed.tableName);
                    if (!table) {
                        if (
                            entry.type === 'del' &&
                            (droppedTables.has(qualifiedTable) || droppedSchemas.has(schemaName))
                        ) {
                            lsm.applyExternalBatchSync([entry]);
                            entriesApplied += 1;
                            return;
                        }
                        throw new Error(
                            `PITR failed for database "${dbName}": WAL entry at txId ${txId} references table "${qualifiedTable}" which has no schema in the restored catalog`
                        );
                    }
                    if (
                        entry.type === 'del' &&
                        !droppedTables.has(qualifiedTable) &&
                        !droppedSchemas.has(schemaName)
                    ) {
                        // Ignore raw physical deletions from a post-target DROP TABLE/SCHEMA whose DDL
                        // fell beyond the PITR cutoff, preserving pre-drop rows intact.
                        entriesSkipped += 1;
                        return;
                    }
                }
                lsm.applyExternalBatchSync([entry]);
                entriesApplied += 1;
                return;
            }

            if (lsmName.startsWith('idx:')) {
                const qualifiedIdx = lsmName.slice(4);
                if (indexesToRebuild.has(qualifiedIdx) || droppedIndexes.has(qualifiedIdx)) {
                    return;
                }
                const targetLsm = unifiedWal.lsmRegistry.get(lsmName);
                if (!targetLsm) {
                    throw new Error(
                        `PITR failed for database "${dbName}": WAL entry at txId ${txId} references index "${qualifiedIdx}" which has no schema in the restored catalog`
                    );
                }
                targetLsm.applyExternalBatchSync([entry]);
                entriesApplied += 1;
                return;
            }

            const targetLsm = unifiedWal.lsmRegistry.get(lsmName);
            if (!targetLsm) {
                throw new Error(
                    `PITR failed for database "${dbName}": WAL entry at txId ${txId} references unknown LSM "${lsmName}"`
                );
            }
            targetLsm.applyExternalBatchSync([entry]);
            entriesApplied += 1;
        };

        // Replay the base backup's own `unified.log` delta with the exact same targetTxId/schema checks
        // instead of letting `unifiedWal.open()` replay unconditionally past the PITR cutoff.
        const deltaWalStat = await runtime.fs.stat(path.join(dbDir, UNIFIED_WAL_FILENAME)).catch((err) => {
            if (err.code === 'ENOENT') return null;
            throw err;
        });
        if (deltaWalStat && deltaWalStat.size > 0) {
            const deltaWal = new Wal(dbDir, UNIFIED_WAL_FILENAME, { env: runtime });
            await deltaWal.replay(
                async (entry) => applyWalEntry('primary', entry),
                async (lsmName, entry) => applyWalEntry(lsmName, entry),
                { readOnly: false }
            );
        }

        for (const seg of segments) {
            if (seg.minTxId !== null && seg.minTxId > effectiveTargetTxId) {
                break;
            }

            const segWal = new Wal(dbArchiveDir, seg.filename, { env: runtime });
            // eslint-disable-next-line no-await-in-loop
            await segWal.replay(
                async (entry) => applyWalEntry('primary', entry),
                async (lsmName, entry) => applyWalEntry(lsmName, entry),
                { readOnly: true }
            );
            replayedSegments += 1;
        }

        // Apply any remaining eligible DDL edits that occurred after the last replayed transaction.
        while (ddlCursor < eligibleDdl.length) {
            // eslint-disable-next-line no-await-in-loop
            await applySingleDdlEdit(eligibleDdl[ddlCursor].edit);
            ddlCursor += 1;
        }

        // Backfill any indexes created/rebuilt after the base backup from the restored primary LSM
        // (CREATE INDEX writes its initial backfill directly to index.lsm, bypassing unified.log).
        const backfillCommitTs = txManager.lastCommittedTs > 0 ? txManager.lastCommittedTs : 1;
        for (const qualifiedIdx of indexesToRebuild) {
            const dotIdx = qualifiedIdx.indexOf('.');
            const schemaName = dotIdx !== -1 ? qualifiedIdx.slice(0, dotIdx) : 'public';
            const indexName = dotIdx !== -1 ? qualifiedIdx.slice(dotIdx + 1) : qualifiedIdx;
            const indexDef = catalog.resolveIndex(schemaName, indexName);
            if (!indexDef) continue;
            const table = catalog.resolveTable(schemaName, indexDef.tableName);
            if (!table) {
                throw new Error(
                    `PITR failed for database "${dbName}": index "${qualifiedIdx}" references missing table "${schemaName}.${indexDef.tableName}"`
                );
            }
            // eslint-disable-next-line no-await-in-loop
            const createdIndex = await indexManager.createIndex(
                { ...indexDef.toJSON(), schema: schemaName },
                table,
                lsm,
                { readTs: Infinity, commitTs: backfillCommitTs }
            );
            unifiedWal.register(`idx:${qualifiedIdx}`, createdIndex.lsm);
        }

        await unifiedWal.open({ skipReplay: true });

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
            ddlApplied,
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
    targetTimeMs,
    env = defaultRealEnv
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
            const segMeta = await WalArchive.readSegmentMeta(walArchiveDir, dbName, seg.seq, env);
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
        verify = true,
        env = defaultRealEnv
    } = options;
    const runtime = env || defaultRealEnv;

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
    const parentDir = path.dirname(resolvedTargetDir);
    if (parentDir === resolvedTargetDir) {
        throw new ValidationError(`Cannot restore directly into filesystem root "${resolvedTargetDir}"`, '22023');
    }

    // Preflight 1: Verify backup metadata & file checksums BEFORE touching targetDataDir.
    const { resolvedBackupDir, meta } = verify
        ? { resolvedBackupDir: path.resolve(backupDir), meta: (await verifyBackup(backupDir, { env: runtime })).meta }
        : await loadBackupMetadata(backupDir, runtime);

    const canonicalBackup = await resolveCanonicalMaybeMissing(resolvedBackupDir, runtime);
    const canonicalTarget = await resolveCanonicalMaybeMissing(resolvedTargetDir, runtime);
    if (isSameOrSubpath(canonicalBackup, canonicalTarget) || isSameOrSubpath(canonicalTarget, canonicalBackup)) {
        throw new ValidationError(
            'Restore target directory cannot match or overlap source backup directory',
            '22023'
        );
    }

    if (walArchiveDir) {
        const canonicalArchive = await resolveCanonicalMaybeMissing(path.resolve(walArchiveDir), runtime);
        if (isSameOrSubpath(canonicalTarget, canonicalArchive)) {
            throw new ValidationError(
                'Restore target directory cannot enclose walArchiveDir',
                '22023'
            );
        }
    }

    // Preflight 2: Validate target directory state (existence, lockfile, overwrite) without mutating it.
    const targetState = await validateRestoreTargetDirectory(resolvedTargetDir, overwrite, runtime);

    // Preflight 3: Verify cluster/per-DB DDL archives, WAL segment checksums, and PITR stop targets
    // BEFORE creating staging or touching targetDataDir.
    const eligibleClusterDdl = [];
    const databasesToRestore = {};
    for (const [dbName, dbMeta] of Object.entries(meta.databases)) {
        databasesToRestore[dbName] = { ...dbMeta };
    }
    const droppedDatabases = new Set();
    const pitrPlanByDb = new Map();

    if (walArchiveDir) {
        if (targetTimeMs !== null && targetTimeMs < meta.createdAtMs) {
            throw new ValidationError(
                `Cannot restore to targetTime earlier than base backup timestamp ${meta.createdAt}`,
                '22023'
            );
        }

        const allClusterDdl = await WalArchive.readClusterDdlArchive(walArchiveDir, { verify: true, env: runtime });
        const baseClusterDdlSeq = meta.baseClusterDdlSeq ?? 0;
        const candidateClusterDdl = allClusterDdl.filter((entry) => entry.seq > baseClusterDdlSeq);

        const scopeDbSet = new Set(Object.keys(meta.databases));
        for (const entry of candidateClusterDdl) {
            let eligible;
            if (targetTimeMs !== null) {
                eligible = Number.isFinite(entry.timeMs) && entry.timeMs <= targetTimeMs;
            } else if (targetTxId !== undefined) {
                let maxWm = 0;
                for (const [wmDb, wmVal] of Object.entries(entry.dbWatermarks || {})) {
                    if (scopeDbSet.has(wmDb) && wmVal > maxWm) {
                        maxWm = wmVal;
                    }
                }
                eligible = maxWm < targetTxId;
            } else {
                eligible = true;
            }
            if (!eligible) {
                break;
            }
            eligibleClusterDdl.push(entry);
            if (meta.scope === 'cluster') {
                const edit = entry.edit;
                if (edit?.type === 'CREATE_DATABASE' && edit.name) {
                    droppedDatabases.delete(edit.name);
                    scopeDbSet.add(edit.name);
                    if (!databasesToRestore[edit.name]) {
                        databasesToRestore[edit.name] = {
                            relativeDir: path.posix.join('databases', edit.name),
                            lastCommittedTs: 0,
                            epochCeiling: 0,
                            baseArchiveSeq: 0,
                            baseDdlSeq: 0,
                            hasWalDelta: false,
                            indexes: []
                        };
                    }
                } else if (edit?.type === 'DROP_DATABASE' && edit.name) {
                    droppedDatabases.add(edit.name);
                    delete databasesToRestore[edit.name];
                }
            }
        }

        for (const [dbName, dbMeta] of Object.entries(databasesToRestore)) {
            // eslint-disable-next-line no-await-in-loop
            const allSegments = await WalArchive.readIndex(walArchiveDir, dbName, runtime);
            const candidateSegments = allSegments.filter((seg) => seg.seq > (dbMeta.baseArchiveSeq ?? 0));

            for (const seg of candidateSegments) {
                const segPath = path.join(path.resolve(walArchiveDir), dbName, seg.filename);
                // eslint-disable-next-line no-await-in-loop
                await WalArchive.verifySegment(segPath, seg.sha256, runtime);
                if (seg.catalogManifestFile && seg.catalogManifestSha256) {
                    const manifestPath = path.join(path.resolve(walArchiveDir), dbName, seg.catalogManifestFile);
                    // eslint-disable-next-line no-await-in-loop
                    await WalArchive.verifySegment(manifestPath, seg.catalogManifestSha256, runtime);
                }
            }

            // eslint-disable-next-line no-await-in-loop
            const allDdl = await WalArchive.readDdlArchive(walArchiveDir, dbName, { verify: true, env: runtime });
            const ddlEntries = allDdl.filter((entry) => entry.seq > (dbMeta.baseDdlSeq ?? 0));

            // eslint-disable-next-line no-await-in-loop
            const effectiveTargetTxId = await resolvePitrTargetTxId(
                dbName,
                dbMeta,
                meta,
                candidateSegments,
                walArchiveDir,
                targetTxId,
                targetTimeMs,
                runtime
            );

            pitrPlanByDb.set(dbName, {
                dbMeta,
                candidateSegments,
                ddlEntries,
                effectiveTargetTxId
            });
        }
    }

    // Stage into a sibling temp directory so any failure leaves `resolvedTargetDir` completely intact.
    await runtime.fs.mkdir(parentDir, { recursive: true });
    const stagingDir = await runtime.fs.mkdtemp(path.join(parentDir, `.${path.basename(resolvedTargetDir)}.restore-staging-`));
    let swapSucceeded = false;

    try {
        // Stage 1: Copy base backup files verbatim with fsync durability (never copying lockfiles).
        const createdDirs = new Set();
        for (const fileEntry of meta.files) {
            if (path.basename(fileEntry.path) === LOCK_FILENAME) {
                continue;
            }
            const srcPath = path.resolve(resolvedBackupDir, fileEntry.path);
            const destPath = path.resolve(stagingDir, fileEntry.path);
            const destDir = path.dirname(destPath);
            if (!createdDirs.has(destDir)) {
                // eslint-disable-next-line no-await-in-loop
                await runtime.fs.mkdir(destDir, { recursive: true });
                createdDirs.add(destDir);
            }
            // eslint-disable-next-line no-await-in-loop
            const copied = await copyFileAtomicWithSha256(srcPath, destPath, runtime);
            if (copied.sha256 !== fileEntry.sha256) {
                throw new Error(`Checksum verification failed while copying ${fileEntry.path}`);
            }
        }
        await runtime.fs.mkdir(path.join(stagingDir, 'databases'), { recursive: true });

        // Stage 2: Replay cluster DDL edits and per-database WAL/DDL archives inside stagingDir.
        const perDbRecoverySummary = {};
        if (walArchiveDir) {
            const roleEditTypes = new Set(['CREATE_ROLE', 'ALTER_ROLE', 'DROP_ROLE', 'GRANT_ROLE', 'REVOKE_ROLE']);
            const clusterEditsToAppend = [];
            for (const entry of eligibleClusterDdl) {
                const edit = entry.edit;
                if (!edit) continue;
                if (meta.scope === 'cluster') {
                    clusterEditsToAppend.push(edit);
                } else if (
                    roleEditTypes.has(edit.type) ||
                    ((edit.type === 'ALTER_DATABASE' || edit.type === 'UPDATE_DATABASE_ACL') && edit.name === meta.database)
                ) {
                    clusterEditsToAppend.push(edit);
                }
            }

            if (clusterEditsToAppend.length > 0) {
                const clusterManifestPath = path.join(stagingDir, 'DATABASES_MANIFEST');
                const appendPayload = Buffer.concat(clusterEditsToAppend.map((e) => formatManifestLine(e)));
                const handle = await runtime.fs.open(clusterManifestPath, 'a+');
                try {
                    await writeAll(handle, appendPayload, clusterManifestPath);
                    await handle.sync();
                } finally {
                    await handle.close();
                }
            }

            if (meta.scope === 'cluster') {
                for (const droppedDb of droppedDatabases) {
                    if (droppedDb === DEFAULT_DB_NAME) continue;
                    // eslint-disable-next-line no-await-in-loop
                    await runtime.fs.rm(path.join(stagingDir, 'databases', droppedDb), { recursive: true, force: true });
                }
            }

            for (const [dbName, plan] of pitrPlanByDb) {
                const dbDir = plan.dbMeta.relativeDir === '.'
                    ? stagingDir
                    : path.join(stagingDir, plan.dbMeta.relativeDir);
                // eslint-disable-next-line no-await-in-loop
                await runtime.fs.mkdir(dbDir, { recursive: true });

                // eslint-disable-next-line no-await-in-loop
                perDbRecoverySummary[dbName] = await replayArchivedSegmentsForDatabase(
                    dbName,
                    dbDir,
                    plan.dbMeta,
                    plan.candidateSegments,
                    walArchiveDir,
                    plan.effectiveTargetTxId,
                    {
                        ddlEntries: plan.ddlEntries,
                        targetTimeMs,
                        env: runtime
                    }
                );
            }
        }

        await fsyncDirectoryTree(stagingDir, runtime);
        await atomicSwapStagingDir(stagingDir, resolvedTargetDir, targetState.mode, runtime);
        swapSucceeded = true;

        return {
            restoredDir: resolvedTargetDir,
            backupMeta: meta,
            pitrApplied: Boolean(walArchiveDir),
            databases: perDbRecoverySummary
        };
    } finally {
        if (!swapSucceeded) {
            await runtime.fs.rm(stagingDir, { recursive: true, force: true }).catch(() => {});
        }
    }
}
