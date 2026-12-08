import path from 'path';
import Mutex from '../utils/Mutex.js';
import { defaultRealEnv } from '../utils/env/index.js';
import { fsyncDirectory, writeAll } from '../storage/lsm/VersionSet.js';
import {
    formatManifestLine,
    openManifestHandle,
    replayJsonlManifest,
    writeManifestSnapshotAtomically
} from '../utils/ManifestIo.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { BlockCache } from '../storage/lsm/BlockCache.js';
import { FdCache } from '../storage/lsm/FdCache.js';
import { RateLimiter } from '../storage/lsm/WriteController.js';
import { normalizeCompressionConfig } from '../storage/lsm/BlockCompression.js';
import { Catalog } from '../catalog/Catalog.js';
import {
    reservoirSample,
    computeColumnStats,
    MAX_SAMPLE_SIZE,
    DEFAULT_NUM_BUCKETS
} from '../catalog/Statistics.js';
import { POSTGRES_ROLE_OID, ROLE_OID_BASE } from '../catalog/oid.js';
import { IndexManager } from '../storage/lsm/IndexManager.js';
import { UnifiedWal } from '../storage/lsm/UnifiedWal.js';
import { buildRowScanRange } from '../storage/lsm/keyUtils.js';
import { decodeVersionedKey } from '../storage/lsm/mvccUtils.js';
import { ReplicationManager } from '../storage/replication/ReplicationManager.js';
import { REPLICATION_DIRNAME } from '../storage/replication/ReplicationLog.js';
import { PlanExecutor } from './PlanExecutor.js';
import { TransactionManager } from './TransactionManager.js';
import { LockManager } from './LockManager.js';
import { SsiManager } from './SsiManager.js';
import { migrateTablePrimaryKey } from './AlterTableManager.js';
import ValidationError from './errors/ValidationError.js';
import { DataDirLock, LOCK_FILENAME } from '../utils/DataDirLock.js';
import {
    parseWalCheckpointBytes,
    parseWalCheckpointIntervalMs,
    parseWalGroupCommitConfig,
    parseWalArchiveConfig,
    parseWalArchiveTimeoutMs,
    parseReplicationConfig,
    parseBlockCacheSize,
    parseMaxOpenFiles,
    parseSstableCompressionConfig,
    parseTombstoneRetentionMs,
    parseWriteControllerConfig
} from '../utils/config.js';
import { copyFileAtomicWithSha256, fsyncFile, WalArchive } from '../storage/lsm/WalArchive.js';
import { createBackup, fsyncDirectoryTree } from '../storage/lsm/BackupManager.js';
import { sweepStaleSpillDirs } from '../query-processor/physical-plan/SpillUtils.js';
import { hashPasswordScramSha256 } from '../networking/pgwire/Authenticator.js';
import { getSessionRegistry } from './SessionRegistry.js';
import {
    PUBLIC_GRANTEE,
    createDefaultDatabaseAcl,
    serializeAclMap,
    deserializeAclMap,
    cloneAclMap
} from './AccessControl.js';

export const DEFAULT_DATABASE = 'relational';

const MAX_DATABASE_NAME_LENGTH = 63;
const VALID_DATABASE_NAME_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const DEFAULT_DATABASES_MANIFEST_COMPACT_THRESHOLD = 1000;

/**
 * Computes a salted SCRAM-SHA-256 password verifier so role credentials are never stored in plaintext.
 * @param {string|null|undefined} password - Cleartext password
 * @param {string} _roleName - Role identifier
 * @returns {string|null}
 */
function hashRolePassword(password, _roleName) {
    if (password === null || password === undefined) {
        return null;
    }
    // Preserve pre-hashed verifiers if passed directly
    if (typeof password === 'string' && password.startsWith('SCRAM-SHA-256$')) {
        return password;
    }
    return hashPasswordScramSha256(password);
}

/**
 * Compute the highest committed or pending MVCC commit timestamp for a database.
 * @param {TransactionManager|null|undefined} txManager
 * @returns {number}
 */
function getTxWatermark(txManager) {
    if (!txManager) return 0;
    let watermark = txManager.lastCommittedTs ?? 0;
    for (const pending of txManager.pendingCommits || []) {
        if (pending.ts > watermark) {
            watermark = pending.ts;
        }
    }
    return watermark;
}

/**
 * Manages isolated database instances (Catalog, LSMTree, IndexManager, UnifiedWal, PlanExecutor)
 * and cluster-wide roles/databases under a cluster data directory with crash-safe manifest persistence.
 */
export class DatabaseManager {
    /**
     * Create a new DatabaseManager rooted at the given cluster data directory.
     * @param {string} rootDataDir - Base data directory for the cluster
     * @param {Object} [options={}] - Optional checkpoint configuration overrides
     * @param {number|string} [options.walCheckpointBytes] - Byte threshold for size-based auto-checkpointing (`0` disables)
     * @param {number|string} [options.walCheckpointIntervalMs] - Interval in ms for periodic auto-checkpointing (`0` disables)
     * @param {import('../utils/env/RealEnv.js').RealEnv|import('../utils/env/SimEnv.js').SimEnv} [options.env=defaultRealEnv]
     * @param {Object|null} [options.lsmOptions=null] - Optional LSMTree tuning overrides
     */
    constructor(rootDataDir, options = {}) {
        this.rootDataDir = rootDataDir;
        this.env = options.env || defaultRealEnv;
        this.lsmOptions = options.lsmOptions || null;
        this.databasesDir = path.join(rootDataDir, 'databases');
        this.manifestPath = path.join(rootDataDir, 'DATABASES_MANIFEST');
        this.manifestCompactThreshold = options.manifestCompactThreshold ?? DEFAULT_DATABASES_MANIFEST_COMPACT_THRESHOLD;
        this._editsSinceCompaction = 0;
        this.walCheckpointBytes = parseWalCheckpointBytes(
            options.walCheckpointBytes ?? process.env.WAL_CHECKPOINT_BYTES
        );
        this.walCheckpointIntervalMs = parseWalCheckpointIntervalMs(
            options.walCheckpointIntervalMs ?? process.env.WAL_CHECKPOINT_INTERVAL_MS
        );
        this.blockCacheBytes = parseBlockCacheSize(
            options.blockCacheBytes ?? process.env.BLOCK_CACHE_BYTES
        );
        this.blockCache = this.blockCacheBytes > 0 ? new BlockCache(this.blockCacheBytes) : null;
        this.maxOpenFiles = parseMaxOpenFiles(
            options.maxOpenFiles ?? process.env.MAX_OPEN_FILES
        );
        this.fdCache = options.fdCache !== undefined
            ? options.fdCache
            : (this.maxOpenFiles > 0 ? new FdCache(this.maxOpenFiles, { env: this.env }) : null);
        this.sstableCompression = options.sstableCompression
            ? normalizeCompressionConfig(options.sstableCompression)
            : parseSstableCompressionConfig(process.env);
        this.tombstoneRetentionMs = parseTombstoneRetentionMs(
            options.tombstoneRetentionMs ?? process.env.TOMBSTONE_RETENTION_MS
        );
        const parsedWriteCfg = parseWriteControllerConfig(process.env);
        this.writeControllerConfig = options.writeController !== undefined
            ? options.writeController
            : parsedWriteCfg.writeController;
        this.rateLimiterConfig = options.rateLimiter !== undefined
            ? options.rateLimiter
            : parsedWriteCfg.rateLimiter;
        // Share a single cluster-wide RateLimiter instance across primary and index LSMs so total I/O stays bounded.
        if (this.rateLimiterConfig instanceof RateLimiter) {
            this.rateLimiter = this.rateLimiterConfig;
        } else if (this.rateLimiterConfig && this.rateLimiterConfig.bytesPerSecond > 0) {
            this.rateLimiter = new RateLimiter(this.rateLimiterConfig.bytesPerSecond, this.rateLimiterConfig);
        } else {
            this.rateLimiter = null;
        }
        this.walGroupCommit = options.walGroupCommit ?? parseWalGroupCommitConfig(process.env);
        const archiveCfg = parseWalArchiveConfig(process.env);
        this.walArchiveDir = options.walArchiveDir !== undefined ? options.walArchiveDir : archiveCfg.archiveDir;
        this.walArchiveCommand = options.walArchiveCommand !== undefined ? options.walArchiveCommand : archiveCfg.archiveCommand;
        if (this.walArchiveCommand && !this.walArchiveDir) {
            throw new Error('walArchiveCommand requires walArchiveDir to be configured');
        }
        if (options.walArchiveTimeoutMs !== undefined) {
            this.walArchiveTimeoutMs = parseWalArchiveTimeoutMs(options.walArchiveTimeoutMs, 0);
        } else if (!this.walArchiveDir) {
            this.walArchiveTimeoutMs = 0;
        } else if (options.walCheckpointIntervalMs === 0 && process.env.WAL_ARCHIVE_TIMEOUT_MS === undefined) {
            this.walArchiveTimeoutMs = 0;
        } else {
            this.walArchiveTimeoutMs = parseWalArchiveTimeoutMs(process.env.WAL_ARCHIVE_TIMEOUT_MS);
        }
        this.databases = new Map();
        this.persistedDatabases = new Set([DEFAULT_DATABASE]);
        this.databaseMeta = new Map();
        this.roles = new Map();
        this.nextRoleOid = ROLE_OID_BASE;
        this.pendingOps = new Map();
        this.lastReplicatedClusterLsn = 0n;
        this._manifestHandle = null;
        this._manifestMutex = new Mutex();
        this._ddlMutex = new Mutex();
        this._dirLock = new DataDirLock(rootDataDir, { env: this.env });
        const replCfg = options.replication !== undefined
            ? { ...parseReplicationConfig(process.env), ...options.replication }
            : parseReplicationConfig(process.env);
        replCfg.walGroupCommit = this.walGroupCommit;
        this.replicationManager = new ReplicationManager({
            databaseManager: this,
            rootDataDir,
            config: replCfg,
            env: this.env
        });
        this._seedDefaultClusterMetadata();
    }

    /**
     * Initialize built-in superuser role and default database metadata.
     * @private
     */
    _seedDefaultClusterMetadata() {
        this.roles.clear();
        this.roles.set('postgres', {
            oid: POSTGRES_ROLE_OID,
            name: 'postgres',
            isSuperuser: true,
            canInherit: true,
            canCreateRole: true,
            canCreateDb: true,
            canLogin: true,
            canReplication: true,
            connLimit: -1,
            bypassRls: true,
            passwordHash: null,
            memberOf: new Set()
        });
        this.nextRoleOid = ROLE_OID_BASE;
        this.databaseMeta.clear();
        this.databaseMeta.set(DEFAULT_DATABASE, {
            owner: 'postgres',
            tablespace: 'pg_default',
            acl: createDefaultDatabaseAcl(),
            grantOptions: new Map()
        });
    }

    /**
     * Validate a user-supplied role identifier against PostgreSQL limits and reserved prefixes.
     * @param {string} name - Candidate role name
     */
    validateRoleName(name) {
        if (typeof name !== 'string' || name.length === 0) {
            throw new ValidationError('Role name cannot be empty', '42602');
        }
        if (name.length > MAX_DATABASE_NAME_LENGTH) {
            throw new ValidationError(
                `Role name '${name}' exceeds maximum length (${MAX_DATABASE_NAME_LENGTH})`,
                '42602'
            );
        }
        if (name.startsWith('rel_') || name.startsWith('pg_')) {
            throw new ValidationError(`Role name '${name}' uses a reserved prefix`, '42939');
        }
        if (name.toLowerCase() === 'public') {
            throw new ValidationError('Role name "public" is reserved', '42939');
        }
    }

    /**
     * Validate a user-supplied database identifier against reserved prefixes,
     * PostgreSQL identifier limits, and path-traversal hazards.
     * @param {string} name - Candidate database name
     */
    validateDatabaseName(name) {
        if (typeof name !== 'string' || name.length === 0) {
            throw new ValidationError('Database name cannot be empty');
        }
        if (name.length > MAX_DATABASE_NAME_LENGTH) {
            throw new ValidationError(
                `Database name '${name}' exceeds maximum length (${MAX_DATABASE_NAME_LENGTH})`
            );
        }
        if (name.startsWith('rel_')) {
            throw new ValidationError("Database name cannot start with reserved prefix 'rel_'");
        }
        if (!VALID_DATABASE_NAME_RE.test(name)) {
            throw new ValidationError(`Invalid database name '${name}'`);
        }

        const resolvedBase = path.resolve(this.databasesDir);
        const resolvedTarget = path.resolve(resolvedBase, name);
        if (path.dirname(resolvedTarget) !== resolvedBase) {
            throw new ValidationError(`Invalid database path for '${name}'`);
        }
    }

    /**
     * Open the cluster manifest, recover incomplete database DDL, and open all live databases.
     */
    async open() {
        if (this._manifestHandle) {
            throw new Error('DatabaseManager is already open');
        }

        await this._dirLock.acquire();
        try {
            if (!this.env.isSimulated) {
                await sweepStaleSpillDirs().catch(() => {});
            }
            await this.env.fs.mkdir(this.rootDataDir, { recursive: true });
            await this.env.fs.mkdir(this.databasesDir, { recursive: true });
            await fsyncDirectory(this.rootDataDir, this.env);

            this._manifestHandle = await openManifestHandle(this.manifestPath, this.rootDataDir, this.env);
            await this._replayManifest();

            // Roll forward/back incomplete database DDL before opening surviving databases
            for (const [name, op] of [...this.pendingOps.entries()]) {
                if (name !== DEFAULT_DATABASE && VALID_DATABASE_NAME_RE.test(name)) {
                    const dbDir = path.join(this.databasesDir, name);
                    // eslint-disable-next-line no-await-in-loop
                    await this.env.fs.rm(dbDir, { recursive: true, force: true });
                }
                this.persistedDatabases.delete(name);
                this.pendingOps.delete(name);
                if (op === 'CREATE' || op === 'DROP') {
                    // eslint-disable-next-line no-await-in-loop
                    await this._appendEdit({ type: 'DROP_DATABASE', name });
                    // eslint-disable-next-line no-await-in-loop
                    await this._maybeCompactManifest();
                }
            }

            this.persistedDatabases.add(DEFAULT_DATABASE);

            // Keep the default 'relational' database rooted at rootDataDir so existing
            // single-database tools and storage layout expectations remain compatible.
            const defaultCtx = await this._initDatabaseContext(DEFAULT_DATABASE, this.rootDataDir);
            this.databases.set(DEFAULT_DATABASE, defaultCtx);

            for (const dbName of this.persistedDatabases) {
                if (dbName === DEFAULT_DATABASE) continue;
                const dbDir = path.join(this.databasesDir, dbName);
                // eslint-disable-next-line no-await-in-loop
                const ctx = await this._initDatabaseContext(dbName, dbDir);
                this.databases.set(dbName, ctx);
            }

            await this.replicationManager.open();
        } catch (err) {
            await this.closeAll().catch(() => {});
            throw err;
        }
    }

    /**
     * Apply a single parsed DATABASES_MANIFEST edit record in memory.
     * Shared between startup recovery and standby replication replay.
     * @param {Object} edit - Cluster manifest edit record
     * @private
     */
    _applyManifestEditInMemory(edit) {
        if (edit._replLsn !== undefined && edit._replLsn !== null) {
            const replLsn = BigInt(edit._replLsn);
            if (replLsn > this.lastReplicatedClusterLsn) {
                this.lastReplicatedClusterLsn = replLsn;
            }
        }
        switch (edit.type) {
            case 'REPL_LSN':
                if (edit.lsn !== undefined && edit.lsn !== null) {
                    const replLsn = BigInt(edit.lsn);
                    if (replLsn > this.lastReplicatedClusterLsn) {
                        this.lastReplicatedClusterLsn = replLsn;
                    }
                }
                break;
            case 'NEXT_ROLE_OID':
                if (typeof edit.nextRoleOid === 'number' && edit.nextRoleOid > this.nextRoleOid) {
                    this.nextRoleOid = edit.nextRoleOid;
                }
                break;
            case 'BEGIN_CREATE_DATABASE':
                this.pendingOps.set(edit.name, 'CREATE');
                break;
            case 'CREATE_DATABASE':
                this.pendingOps.delete(edit.name);
                this.persistedDatabases.add(edit.name);
                this.databaseMeta.set(edit.name, {
                    owner: edit.owner || 'postgres',
                    tablespace: edit.tablespace || 'pg_default',
                    acl: edit.acl !== undefined ? deserializeAclMap(edit.acl) : createDefaultDatabaseAcl(),
                    grantOptions: edit.grantOptions !== undefined ? deserializeAclMap(edit.grantOptions) : new Map()
                });
                break;
            case 'BEGIN_DROP_DATABASE':
                this.pendingOps.set(edit.name, 'DROP');
                break;
            case 'DROP_DATABASE':
                this.pendingOps.delete(edit.name);
                this.persistedDatabases.delete(edit.name);
                this.databaseMeta.delete(edit.name);
                break;
            case 'ALTER_DATABASE': {
                const existingMeta = this.databaseMeta.get(edit.name) || {
                    owner: 'postgres',
                    tablespace: 'pg_default',
                    acl: createDefaultDatabaseAcl(),
                    grantOptions: new Map()
                };
                this.databaseMeta.set(edit.name, {
                    owner: edit.owner ?? existingMeta.owner,
                    tablespace: edit.tablespace ?? existingMeta.tablespace,
                    acl: existingMeta.acl ?? createDefaultDatabaseAcl(),
                    grantOptions: existingMeta.grantOptions ?? new Map()
                });
                break;
            }
            case 'UPDATE_DATABASE_ACL': {
                const existingMeta = this.databaseMeta.get(edit.name) || {
                    owner: 'postgres',
                    tablespace: 'pg_default'
                };
                this.databaseMeta.set(edit.name, {
                    owner: existingMeta.owner,
                    tablespace: existingMeta.tablespace,
                    acl: deserializeAclMap(edit.acl),
                    grantOptions: deserializeAclMap(edit.grantOptions)
                });
                break;
            }
            case 'CREATE_ROLE': {
                const oid = typeof edit.oid === 'number' ? edit.oid : this.nextRoleOid++;
                if (oid >= this.nextRoleOid) {
                    this.nextRoleOid = oid + 1;
                }
                this.roles.set(edit.name, {
                    oid,
                    name: edit.name,
                    isSuperuser: Boolean(edit.isSuperuser),
                    canInherit: edit.canInherit !== undefined ? Boolean(edit.canInherit) : true,
                    canCreateRole: Boolean(edit.canCreateRole),
                    canCreateDb: Boolean(edit.canCreateDb),
                    canLogin: edit.canLogin !== undefined ? Boolean(edit.canLogin) : true,
                    canReplication: Boolean(edit.canReplication),
                    connLimit: edit.connLimit ?? -1,
                    bypassRls: Boolean(edit.bypassRls),
                    passwordHash: edit.passwordHash ?? null,
                    memberOf: new Set()
                });
                break;
            }
            case 'ALTER_ROLE': {
                const existingRole = this.roles.get(edit.name);
                if (existingRole) {
                    if (edit.isSuperuser !== undefined) existingRole.isSuperuser = Boolean(edit.isSuperuser);
                    if (edit.canInherit !== undefined) existingRole.canInherit = Boolean(edit.canInherit);
                    if (edit.canCreateRole !== undefined) existingRole.canCreateRole = Boolean(edit.canCreateRole);
                    if (edit.canCreateDb !== undefined) existingRole.canCreateDb = Boolean(edit.canCreateDb);
                    if (edit.canLogin !== undefined) existingRole.canLogin = Boolean(edit.canLogin);
                    if (edit.canReplication !== undefined) existingRole.canReplication = Boolean(edit.canReplication);
                    if (edit.connLimit !== undefined) existingRole.connLimit = edit.connLimit;
                    if (edit.bypassRls !== undefined) existingRole.bypassRls = Boolean(edit.bypassRls);
                    if (edit.passwordHash !== undefined) existingRole.passwordHash = edit.passwordHash;
                }
                break;
            }
            case 'DROP_ROLE': {
                this.roles.delete(edit.name);
                for (const r of this.roles.values()) {
                    r.memberOf.delete(edit.name);
                }
                break;
            }
            case 'GRANT_ROLE': {
                const grantee = this.roles.get(edit.grantee);
                if (grantee && this.roles.has(edit.role)) {
                    grantee.memberOf.add(edit.role);
                }
                break;
            }
            case 'REVOKE_ROLE': {
                const grantee = this.roles.get(edit.grantee);
                if (grantee) {
                    grantee.memberOf.delete(edit.role);
                }
                break;
            }
        }
    }

    /**
     * Replay DATABASES_MANIFEST to reconstruct persisted database membership, roles, and pending DDL.
     * @private
     */
    async _replayManifest() {
        this.persistedDatabases = new Set([DEFAULT_DATABASE]);
        this.pendingOps.clear();
        this.lastReplicatedClusterLsn = 0n;
        this._seedDefaultClusterMetadata();

        const { replayedCount } = await replayJsonlManifest(
            this._manifestHandle,
            this.manifestPath,
            (edit) => this._applyManifestEditInMemory(edit),
            { section: 'databases manifest', label: 'DatabaseManager' }
        );
        this._editsSinceCompaction = replayedCount;
    }

    /**
     * Append a durable edit to DATABASES_MANIFEST with fsync.
     * @param {Object} edit - Manifest edit record
     * @param {Object} [options={}]
     * @param {boolean} [options.skipReplication=false] - Skip recording to ReplicationLog (used on standby replay)
     * @private
     */
    async _appendEdit(edit, options = {}) {
        await this._manifestMutex.runExclusive(async () => {
            const lineBuf = formatManifestLine(edit);
            await writeAll(this._manifestHandle, lineBuf, `DATABASES_MANIFEST in ${this.rootDataDir}`);
            await this._manifestHandle.sync();
            this._editsSinceCompaction += 1;
        });
        if (!options.skipReplication && !options.skipArchive && this.walArchiveDir && !this.isStandby()) {
            const dbWatermarks = {};
            for (const [dbName, ctx] of this.databases) {
                dbWatermarks[dbName] = getTxWatermark(ctx.txManager);
            }
            await WalArchive.archiveClusterDdlEdit(this.walArchiveDir, edit, {
                timeMs: this.env.clock.now(),
                dbWatermarks,
                env: this.env
            });
        }
        if (!options.skipReplication && this.replicationManager?.opened && this.replicationManager.isPrimary()) {
            const rec = this.replicationManager.recordClusterEdit(edit);
            if (rec?.flushPromise) {
                await rec.flushPromise;
                await this.replicationManager.waitForSyncReplication(rec.lsn);
            }
        }
    }

    async _maybeCompactManifest() {
        if (
            !this._manifestHandle ||
            this.manifestCompactThreshold <= 0 ||
            this._editsSinceCompaction < this.manifestCompactThreshold
        ) {
            return;
        }
        await this._manifestMutex.runExclusive(async () => {
            if (
                this._manifestHandle &&
                this.manifestCompactThreshold > 0 &&
                this._editsSinceCompaction >= this.manifestCompactThreshold
            ) {
                await this._compactManifestUnlocked();
            }
        });
    }

    /**
     * Compact `DATABASES_MANIFEST` into a minimal atomic snapshot of live cluster roles,
     * databases, and pending DDL operations.
     */
    async compactManifest() {
        return this._manifestMutex.runExclusive(async () => {
            if (!this._manifestHandle) {
                throw new Error('Cannot compact DATABASES_MANIFEST when DatabaseManager is closed');
            }
            await this._compactManifestUnlocked();
        });
    }

    async _compactManifestUnlocked() {
        const edits = [{ type: 'NEXT_ROLE_OID', nextRoleOid: this.nextRoleOid }];
        if (this.lastReplicatedClusterLsn > 0n) {
            edits.push({ type: 'REPL_LSN', lsn: this.lastReplicatedClusterLsn.toString() });
        }

        for (const role of this.roles.values()) {
            edits.push({
                type: 'CREATE_ROLE',
                oid: role.oid,
                name: role.name,
                isSuperuser: role.isSuperuser,
                canInherit: role.canInherit,
                canCreateRole: role.canCreateRole,
                canCreateDb: role.canCreateDb,
                canLogin: role.canLogin,
                canReplication: role.canReplication,
                connLimit: role.connLimit,
                bypassRls: role.bypassRls,
                passwordHash: role.passwordHash
            });
        }

        for (const role of this.roles.values()) {
            for (const parentRole of role.memberOf) {
                edits.push({
                    type: 'GRANT_ROLE',
                    role: parentRole,
                    grantee: role.name
                });
            }
        }

        for (const dbName of this.persistedDatabases) {
            const meta = this.getDatabaseMeta(dbName);
            edits.push({
                type: 'CREATE_DATABASE',
                name: dbName,
                owner: meta.owner || 'postgres',
                tablespace: meta.tablespace || 'pg_default',
                acl: serializeAclMap(meta.acl ?? createDefaultDatabaseAcl()),
                ...(meta.grantOptions?.size > 0 && { grantOptions: serializeAclMap(meta.grantOptions) })
            });
        }

        for (const [name, op] of this.pendingOps.entries()) {
            if (op === 'CREATE') {
                edits.push({ type: 'BEGIN_CREATE_DATABASE', name });
            } else if (op === 'DROP') {
                edits.push({ type: 'BEGIN_DROP_DATABASE', name });
            }
        }

        await writeManifestSnapshotAtomically(
            this.manifestPath,
            edits,
            this._manifestHandle,
            this.rootDataDir,
            (handle) => {
                this._manifestHandle = handle;
            },
            this.env
        );
        this._editsSinceCompaction = 0;
    }

    /**
     * Initialize storage, catalog, WAL, indexes, and executor for a single database directory.
     * @param {string} name - Database name
     * @param {string} dbDir - Filesystem directory for this database
     * @returns {Promise<Object>} Initialized database context
     * @private
     */
    async _initDatabaseContext(name, dbDir) {
        let lsm = null;
        let catalog = null;
        let unifiedWal = null;
        let indexManager = null;
        let txManager = null;
        let lockManager = null;
        let ssiManager = null;

        try {
            txManager = new TransactionManager(dbDir, { env: this.env });
            await txManager.open();
            const getSafeGcTs = () => txManager.getSafeGcTs();
            const isCommitInvisible = (txId) => txManager.isCommitInvisible(txId);
            const isCommitAborted = (txId) => txManager.isCommitAborted(txId);
            const getAbortedCommitTs = () => txManager.getAbortedCommitTs();

            // Primary LSM is WAL-managed by UnifiedWal so it never collides on memtable.log
            lsm = new LSMTree(dbDir, {
                env: this.env,
                externalWal: true,
                getSafeGcTs,
                isCommitInvisible,
                isCommitAborted,
                getAbortedCommitTs,
                blockCache: this.blockCache,
                fdCache: this.fdCache,
                tombstoneRetentionMs: this.tombstoneRetentionMs,
                writeController: this.writeControllerConfig,
                rateLimiter: this.rateLimiter,
                ...this.sstableCompression,
                ...(this.lsmOptions || {})
            });
            await lsm.open();

            catalog = new Catalog(dbDir, { env: this.env });
            catalog.listDatabases = () => this.listDatabases();
            catalog.getDatabaseMeta = (dbName) => this.getDatabaseMeta(dbName);
            catalog.listRoles = () => this.listRoles();
            catalog.getRole = (roleName) => this.getRole(roleName);
            await catalog.open();

            const tables = catalog.getTablesView();

            let walArchive = null;
            if (this.walArchiveDir) {
                walArchive = new WalArchive(this.walArchiveDir, name, {
                    archiveCommand: this.walArchiveCommand,
                    env: this.env
                });
                await walArchive.open();
            }

            unifiedWal = new UnifiedWal(dbDir, {
                env: this.env,
                maxWalSizeBytes: this.walCheckpointBytes,
                checkpointIntervalMs: this.walCheckpointIntervalMs,
                archiveTimeoutMs: this.walArchiveTimeoutMs,
                walGroupCommit: this.walGroupCommit,
                walArchive,
                isCommitAborted,
                getAbortedCommitTs,
                getCatalogManifestBytes: () => catalog.readManifestBytes(),
                onStagedRollbackIncomplete: (txIds) => {
                    for (const ts of txIds) {
                        txManager.markAbortedInSstable(ts);
                    }
                },
                onAfterCheckpoint: async (abortedBeforeCheckpoint, walFullyTruncated = true) => {
                    await catalog.flushStats();
                    // Only forget dropped-index markers once no concurrent tail survived trimPrefix.
                    if (walFullyTruncated) {
                        catalog.clearDroppedIndexLsms();
                    }
                    if (Array.isArray(abortedBeforeCheckpoint) && abortedBeforeCheckpoint.length > 0) {
                        const prevUnreclaimedSize = txManager.unreclaimedAbortedTs.size;
                        txManager.reclaimWalAbortedCommits(abortedBeforeCheckpoint);
                        if (txManager.unreclaimedAbortedTs.size !== prevUnreclaimedSize) {
                            await txManager.persistAbortedCommits().catch(() => {});
                        }
                    }
                },
                onStageBatch: (lsmBatches, maxCommitTs) => {
                    return this.replicationManager.recordWalBatch(name, lsmBatches, maxCommitTs);
                },
                onWaitSync: (lsn, syncCommitMode) => {
                    return this.replicationManager.waitForSyncReplication(lsn, syncCommitMode);
                },
                onReplayEntry: (entry) => {
                    const { txId, isVersioned } = decodeVersionedKey(entry.key);
                    if (isVersioned) {
                        txManager.observeReplayedTs(txId);
                    }
                }
            });
            catalog.setManifestEditHook(async (edit) => {
                if (
                    edit.type === 'STATS_SNAPSHOT' ||
                    edit.type === 'COLUMN_STATS_SNAPSHOT' ||
                    edit.type === 'BEGIN_TX_DDL' ||
                    edit.type === 'END_TX_DDL' ||
                    edit.type === 'ABORT_TX_DDL' ||
                    edit.type === 'DROPPED_INDEX_LSMS'
                ) {
                    return;
                }
                if (walArchive && !this.isStandby()) {
                    await walArchive.archiveDdlEdit(edit, {
                        afterTxId: getTxWatermark(txManager),
                        timeMs: this.env.clock.now()
                    });
                }
                const rec = this.replicationManager.recordCatalogEdit(name, edit);
                if (rec?.flushPromise) {
                    await rec.flushPromise;
                    await this.replicationManager.waitForSyncReplication(rec.lsn);
                }
            });
            unifiedWal.register('primary', lsm);

            indexManager = new IndexManager(dbDir, {
                env: this.env,
                getSafeGcTs,
                isCommitInvisible,
                isCommitAborted,
                getAbortedCommitTs,
                blockCache: this.blockCache,
                fdCache: this.fdCache,
                sstableCompression: this.sstableCompression,
                tombstoneRetentionMs: this.tombstoneRetentionMs,
                writeController: this.writeControllerConfig,
                rateLimiter: this.rateLimiter
            });
            await indexManager.init(catalog.tables);
            for (const index of indexManager.getAllIndexes()) {
                const idxSchema = index.indexDef.schema ?? 'public';
                unifiedWal.register(`idx:${idxSchema}.${index.indexDef.name}`, index.lsm);
            }

            const deleteLsmKeysByRange = async (startKey, endKey, beforeTs = null) => {
                let deleteBatch = [];
                const BATCH_SIZE = 1000;
                const writeDeletes = async (batch) => {
                    // Route deletions through UnifiedWal when open so DROP TABLE/SCHEMA stays WAL-durable
                    if (unifiedWal.state === 'OPEN') {
                        await unifiedWal.multiLSMBatch(new Map([['primary', batch]]));
                    } else {
                        await lsm.batch(batch);
                    }
                };
                // Scan raw keys so every historical MVCC version and tombstone is physically removed
                for await (const entry of lsm.scanRaw(startKey, endKey)) {
                    if (beforeTs !== null) {
                        const { txId } = decodeVersionedKey(entry.key);
                        if (txId >= beforeTs) {
                            continue;
                        }
                    }
                    deleteBatch.push({ type: 'del', key: entry.key });
                    if (deleteBatch.length >= BATCH_SIZE) {
                        await writeDeletes(deleteBatch);
                        deleteBatch = [];
                    }
                }
                if (deleteBatch.length > 0) {
                    await writeDeletes(deleteBatch);
                }
            };

            const droppedIndexLsms = catalog.getDroppedIndexLsms();

            // Roll back any unclosed transactional DDL commit before opening UnifiedWal so
            // uncommitted staged MVCC rows become invisible and orphan index dirs are purged.
            for (const incompleteTx of catalog.getIncompleteTxDdls()) {
                const allocated = incompleteTx.allocatedTs || [];
                for (const ts of allocated) {
                    txManager.markCommitAborted(ts, { unreclaimed: true, inSstable: true });
                }
                if (allocated.length > 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await txManager.persistAbortedCommits();
                }
                for (const idx of incompleteTx.createdIndexes || []) {
                    droppedIndexLsms.add(`idx:${idx.schema ?? 'public'}.${idx.name}`);
                    // eslint-disable-next-line no-await-in-loop
                    await indexManager.cleanupOrphanedIndex(idx.name, idx.schema ?? 'public');
                }
                // eslint-disable-next-line no-await-in-loop
                await catalog.abortTxDdl(incompleteTx.txId);
            }

            const pendingSchemaDrops = [];
            const pendingTableDrops = [];
            const pendingAlterPks = [];

            // Complete or roll back any interrupted DDL recorded in this database's MANIFEST
            for (const pending of catalog.getPendingOps()) {
                if (pending.type === 'CREATE') {
                    const idxSchema = pending.schema ?? pending.indexDef?.schema ?? 'public';
                    droppedIndexLsms.add(`idx:${idxSchema}.${pending.name}`);
                    // eslint-disable-next-line no-await-in-loop
                    await indexManager.cleanupOrphanedIndex(pending.name, idxSchema);
                    // eslint-disable-next-line no-await-in-loop
                    await catalog.dropIndex(pending.name, true, idxSchema);
                } else if (pending.type === 'DROP') {
                    const idxSchema = pending.schema ?? 'public';
                    droppedIndexLsms.add(`idx:${idxSchema}.${pending.name}`);
                    unifiedWal.unregister(`idx:${idxSchema}.${pending.name}`);
                    // eslint-disable-next-line no-await-in-loop
                    await indexManager.cleanupOrphanedIndex(pending.name, idxSchema);
                    // eslint-disable-next-line no-await-in-loop
                    await catalog.dropIndex(pending.name, true, idxSchema);
                } else if (pending.type === 'DROP_TABLE') {
                    const tblSchema = pending.schema ?? 'public';
                    for (const idxName of pending.indexNames || []) {
                        if (!catalog.resolveIndex(tblSchema, idxName)) {
                            droppedIndexLsms.add(`idx:${tblSchema}.${idxName}`);
                            unifiedWal.unregister(`idx:${tblSchema}.${idxName}`);
                            // eslint-disable-next-line no-await-in-loop
                            await indexManager.cleanupOrphanedIndex(idxName, tblSchema);
                        }
                    }
                    if (!pending.droppedLogical && catalog.resolveTable(tblSchema, pending.name)) {
                        // eslint-disable-next-line no-await-in-loop
                        await catalog.dropTable(pending.name, true, tblSchema);
                    }
                    pendingTableDrops.push({ schema: tblSchema, name: pending.name, beforeTs: pending.beforeTs ?? null });
                } else if (pending.type === 'DROP_SCHEMA') {
                    const schemaName = pending.schemaName;
                    for (const idxName of pending.indexNames || []) {
                        if (!catalog.resolveIndex(schemaName, idxName)) {
                            droppedIndexLsms.add(`idx:${schemaName}.${idxName}`);
                            unifiedWal.unregister(`idx:${schemaName}.${idxName}`);
                            // eslint-disable-next-line no-await-in-loop
                            await indexManager.cleanupOrphanedIndex(idxName, schemaName);
                        }
                    }
                    if (!pending.droppedLogical && catalog.getSchema(schemaName)) {
                        // eslint-disable-next-line no-await-in-loop
                        await catalog.dropSchema(schemaName, true);
                    }
                    pendingSchemaDrops.push({ schemaName, beforeTs: pending.beforeTs ?? null });
                } else if (pending.type === 'ALTER_PK') {
                    pendingAlterPks.push(pending);
                }
            }

            await unifiedWal.open({
                isDroppedLsm: (lsmName) => droppedIndexLsms.has(lsmName)
            });

            // If TX_EPOCH was missing on disk, scan SSTable keys so recovered MVCC timestamps
            // still advance the watermark above any pre-existing persisted version.
            if (!txManager.hadEpochFile) {
                if (lsm.sstables.length > 0) {
                    for await (const entry of lsm.scanRaw(null, null, { resolveBlobs: false })) {
                        const { txId, isVersioned } = decodeVersionedKey(entry.key);
                        if (isVersioned) {
                            txManager.observeReplayedTs(txId);
                        }
                    }
                }
                for (const index of indexManager.getAllIndexes()) {
                    if (index.lsm.sstables.length > 0) {
                        // eslint-disable-next-line no-await-in-loop
                        for await (const entry of index.lsm.scanRaw(null, null, { resolveBlobs: false })) {
                            const { txId, isVersioned } = decodeVersionedKey(entry.key);
                            if (isVersioned) {
                                txManager.observeReplayedTs(txId);
                            }
                        }
                    }
                }
            }
            await txManager.finalizeRecovery();

            // Delete rows for interrupted DROP TABLE / DROP SCHEMA after UnifiedWal replay so any
            // replayed rows from the dropped relation are also durably removed.
            for (const { schema: tblSchema, name: tblName, beforeTs } of pendingTableDrops) {
                const { startKey, endKey } = buildRowScanRange(tblName, tblSchema);
                // eslint-disable-next-line no-await-in-loop
                await deleteLsmKeysByRange(startKey, endKey, beforeTs);
                // eslint-disable-next-line no-await-in-loop
                await catalog.clearTableDropPending(tblSchema, tblName);
            }

            for (const { schemaName, beforeTs } of pendingSchemaDrops) {
                // eslint-disable-next-line no-await-in-loop
                await deleteLsmKeysByRange(`row:${schemaName}.`, `row:${schemaName}/`, beforeTs);
                // eslint-disable-next-line no-await-in-loop
                await catalog.clearSchemaDropPending(schemaName);
            }

            // Roll forward interrupted ALTER TABLE ADD PRIMARY KEY migrations after UnifiedWal replay
            // and finalizeRecovery() so remaining UUID-keyed rows and indexes migrate idempotently.
            for (const pendingPk of pendingAlterPks) {
                const targetTable = catalog.resolveTable(pendingPk.schema, pendingPk.name);
                if (!targetTable) {
                    // eslint-disable-next-line no-await-in-loop
                    await catalog.clearAlterPkPending(pendingPk.schema, pendingPk.name);
                    continue;
                }
                // eslint-disable-next-line no-await-in-loop
                await migrateTablePrimaryKey({
                    catalog,
                    lsm,
                    indexManager,
                    unifiedWal,
                    txManager,
                    schemaName: pendingPk.schema,
                    table: targetTable,
                    pkColumns: pendingPk.pkColumns,
                    constraintName: pendingPk.constraintName,
                    skipValidation: true
                });
            }

            const commitMutex = new Mutex();
            lockManager = new LockManager({ env: this.env });
            ssiManager = new SsiManager();
            const sessionRegistry = getSessionRegistry();
            catalog.getDatabaseName = () => name;
            catalog.listActiveSessions = () => sessionRegistry.listSessions();
            catalog.findPidByTxId = (txId) => sessionRegistry.findPidByTxId(txId);
            catalog.getLockSnapshot = () => lockManager.getLocksSnapshot();
            catalog.getLockManager = () => lockManager;
            catalog.isTxWaitingOnLock = (txId) => lockManager.isWaiting(txId);
            catalog.isSessionWaitingOnAdvisory = (sessionId) => lockManager.isSessionWaitingOnAdvisory(sessionId);
            catalog.getWaitLockType = (txId) => lockManager.getWaitLockType(txId);
            catalog.getReplicationStandbys = () => this.replicationManager.getStandbyStats();
            catalog.getWalReceiverStats = () => this.replicationManager.getWalReceiverStats();
            catalog.getReplicationSlots = () => this.replicationManager.getReplicationSlots();
            catalog.getReplicationManager = () => this.replicationManager;
            const planExecutor = new PlanExecutor(
                catalog, tables, lsm, indexManager, unifiedWal, commitMutex, txManager, lockManager, ssiManager
            );

            // Non-blocking deferred auto-ANALYZE scheduler: coalesces per table and never blocks commits.
            const autoAnalyzeState = {
                closed: false,
                scheduled: new Map(),
                inFlight: new Map()
            };

            const runAutoAnalyzeForTable = async (statsKey) => {
                if (autoAnalyzeState.closed || catalog.state !== Catalog.State.OPEN) {
                    return;
                }
                const dotIdx = statsKey.indexOf('.');
                const schemaName = dotIdx >= 0 ? statsKey.slice(0, dotIdx) : 'public';
                const tableName = dotIdx >= 0 ? statsKey.slice(dotIdx + 1) : statsKey;
                const table = catalog.resolveTable(schemaName, tableName);
                if (!table || table.isVirtual) return;

                const snapshot = txManager ? txManager.acquireSnapshot() : null;
                try {
                    const { startKey, endKey } = buildRowScanRange(tableName, schemaName);
                    const readTs = snapshot ? snapshot.readTs : Infinity;
                    const scanStream = lsm.scanVersioned(startKey, endKey, readTs);
                    const { sample, totalCount } = await reservoirSample(
                        scanStream,
                        MAX_SAMPLE_SIZE,
                        () => this.env.rng.nextFloat()
                    );

                    if (autoAnalyzeState.closed || catalog.state !== Catalog.State.OPEN) {
                        return;
                    }
                    // Table may have been dropped concurrently while sampling
                    if (!catalog.resolveTable(schemaName, tableName)) {
                        return;
                    }

                    const currentCount = catalog.getRowCount(statsKey);
                    catalog.updateStats(statsKey, totalCount - currentCount, { fromAnalyze: true });
                    catalog.stats.resetMutationCount(statsKey, totalCount);
                    catalog.stats.clearColumnStats(statsKey);
                    for (let colIndex = 0; colIndex < table.columns.length; colIndex++) {
                        const colName = table.columns[colIndex].name;
                        const colStats = computeColumnStats(sample, colIndex, totalCount, {
                            numBuckets: DEFAULT_NUM_BUCKETS
                        });
                        catalog.stats.setColumnStats(statsKey, colName, colStats);
                    }
                    planExecutor.planCache?.invalidateTable(statsKey);
                } catch {
                    // Best-effort background refresh must never crash the server on concurrent drop/close
                } finally {
                    txManager?.releaseSnapshot(snapshot);
                }
            };

            catalog.setAutoAnalyzeHook((statsKey) => {
                if (autoAnalyzeState.closed) return;
                if (autoAnalyzeState.scheduled.has(statsKey) || autoAnalyzeState.inFlight.has(statsKey)) {
                    return;
                }
                const handle = this.env.clock.setImmediate(() => {
                    autoAnalyzeState.scheduled.delete(statsKey);
                    if (autoAnalyzeState.closed) return;
                    const task = runAutoAnalyzeForTable(statsKey).finally(() => {
                        autoAnalyzeState.inFlight.delete(statsKey);
                    });
                    autoAnalyzeState.inFlight.set(statsKey, task);
                });
                if (typeof handle?.unref === 'function') {
                    handle.unref();
                }
                autoAnalyzeState.scheduled.set(statsKey, handle);
            });

            const closeAutoAnalyze = async () => {
                autoAnalyzeState.closed = true;
                for (const handle of autoAnalyzeState.scheduled.values()) {
                    this.env.clock.clearImmediate(handle);
                }
                autoAnalyzeState.scheduled.clear();
                if (autoAnalyzeState.inFlight.size > 0) {
                    await Promise.allSettled([...autoAnalyzeState.inFlight.values()]);
                }
            };

            const waitForAutoAnalyze = async () => {
                // Allow any queued setImmediate callbacks to start before awaiting in-flight scans
                if (autoAnalyzeState.scheduled.size > 0) {
                    await new Promise(resolve => this.env.clock.setImmediate(resolve));
                }
                if (autoAnalyzeState.inFlight.size > 0) {
                    await Promise.allSettled([...autoAnalyzeState.inFlight.values()]);
                }
            };

            return {
                name,
                dataDir: dbDir,
                lsm,
                catalog,
                tables,
                unifiedWal,
                walArchive,
                indexManager,
                commitMutex,
                txManager,
                lockManager,
                ssiManager,
                planExecutor,
                planCache: planExecutor.planCache,
                deleteLsmKeysByRange,
                closeAutoAnalyze,
                waitForAutoAnalyze
            };
        } catch (err) {
            // Release any partially opened handles so failed database creation can delete dbDir cleanly
            if (lockManager) {
                lockManager.close();
            }
            if (ssiManager) {
                ssiManager.close();
            }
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
            throw err;
        }
    }

    /**
     * Create a new isolated database and persist its registration to DATABASES_MANIFEST.
     * @param {string} name - Database name
     * @param {boolean} [ifNotExists=false] - Return existing database without error if already present
     * @param {{ owner?: string, tablespace?: string }} [options={}] - Optional database owner and tablespace
     * @returns {Promise<Object>} Created or existing database context
     */
    async createDatabase(name, ifNotExists = false, options = {}) {
        return this._ddlMutex.runExclusive(async () => {
            this.validateDatabaseName(name);

            if (this.databases.has(name)) {
                if (ifNotExists) {
                    return this.databases.get(name);
                }
                const err = new ValidationError(`Database ${name} already exists`);
                err.sqlState = '42P04';
                throw err;
            }

            const owner = options.owner || 'postgres';
            if (!this.roles.has(owner)) {
                throw new ValidationError(`Role "${owner}" does not exist`, '42704');
            }
            const tablespace = options.tablespace || 'pg_default';

            const dbDir = path.join(this.databasesDir, name);
            await this._appendEdit({ type: 'BEGIN_CREATE_DATABASE', name });

            let ctx;
            try {
                ctx = await this._initDatabaseContext(name, dbDir);
            } catch (err) {
                await this.env.fs.rm(dbDir, { recursive: true, force: true }).catch(() => {});
                this.pendingOps.delete(name);
                await this._appendEdit({ type: 'DROP_DATABASE', name });
                await this._maybeCompactManifest();
                throw err;
            }

            const defaultAcl = createDefaultDatabaseAcl();
            await this._appendEdit({
                type: 'CREATE_DATABASE',
                name,
                owner,
                tablespace,
                acl: serializeAclMap(defaultAcl)
            });
            this.databases.set(name, ctx);
            this.persistedDatabases.add(name);
            this.pendingOps.delete(name);
            this.databaseMeta.set(name, {
                owner,
                tablespace,
                acl: defaultAcl,
                grantOptions: new Map()
            });
            await this._maybeCompactManifest();
            return ctx;
        });
    }

    /**
     * Alter owner or tablespace metadata of an existing database and persist durably.
     * @param {string} name - Target database name
     * @param {{ owner?: string, tablespace?: string }} updates - Attributes to modify
     */
    async alterDatabase(name, updates = {}) {
        return this._ddlMutex.runExclusive(async () => {
            if (!this.databases.has(name)) {
                throw new ValidationError(`Database ${name} doesn't exist`, '3D000');
            }
            if (updates.owner !== undefined && !this.roles.has(updates.owner)) {
                throw new ValidationError(`Role "${updates.owner}" does not exist`, '42704');
            }
            if (updates.tablespace !== undefined && (typeof updates.tablespace !== 'string' || updates.tablespace.length === 0)) {
                throw new ValidationError('Tablespace name cannot be empty', '42602');
            }

            const existingMeta = this.databaseMeta.get(name) || {
                owner: 'postgres',
                tablespace: 'pg_default',
                acl: createDefaultDatabaseAcl(),
                grantOptions: new Map()
            };
            const nextOwner = updates.owner ?? existingMeta.owner;
            const nextTablespace = updates.tablespace ?? existingMeta.tablespace;

            await this._appendEdit({
                type: 'ALTER_DATABASE',
                name,
                owner: nextOwner,
                tablespace: nextTablespace
            });
            this.databaseMeta.set(name, {
                owner: nextOwner,
                tablespace: nextTablespace,
                acl: existingMeta.acl ?? createDefaultDatabaseAcl(),
                grantOptions: existingMeta.grantOptions ?? new Map()
            });
            await this._maybeCompactManifest();
        });
    }

    /**
     * Persists updated ACL and grant-option maps for a database to DATABASES_MANIFEST.
     * @param {string} name - Database name
     * @param {Map<string, Set<string>>} acl - Updated privilege ACL map
     * @param {Map<string, Set<string>>} grantOptions - Updated grant option map
     */
    async updateDatabaseAcl(name, acl, grantOptions) {
        return this._ddlMutex.runExclusive(async () => {
            if (!this.databases.has(name)) {
                throw new ValidationError(`Database ${name} doesn't exist`, '3D000');
            }
            const existingMeta = this.databaseMeta.get(name) || {
                owner: 'postgres',
                tablespace: 'pg_default'
            };
            const nextAcl = cloneAclMap(acl);
            const nextGrantOpt = cloneAclMap(grantOptions);
            await this._appendEdit({
                type: 'UPDATE_DATABASE_ACL',
                name,
                acl: serializeAclMap(nextAcl),
                grantOptions: serializeAclMap(nextGrantOpt)
            });
            this.databaseMeta.set(name, {
                owner: existingMeta.owner,
                tablespace: existingMeta.tablespace,
                acl: nextAcl,
                grantOptions: nextGrantOpt
            });
            await this._maybeCompactManifest();
        });
    }

    /**
     * Drop a database, closing its storage/catalog handles and deleting its data directory.
     * @param {string} name - Database name to drop
     * @param {boolean} [ifExists=false] - Succeed silently if database does not exist
     * @param {string} [activeDatabase=DEFAULT_DATABASE] - Caller's active database (cannot be dropped)
     * @param {Object|null} [callerSession=null] - Caller session excluded from active-session conflict check
     * @returns {Promise<boolean>} True if a database was dropped, false if skipped via IF EXISTS
     */
    async dropDatabase(name, ifExists = false, activeDatabase = DEFAULT_DATABASE, callerSession = null) {
        return this._ddlMutex.runExclusive(async () => {
            if (name === DEFAULT_DATABASE) {
                const err = new ValidationError(`Cannot drop system database ${name}`);
                err.sqlState = '55006';
                throw err;
            }
            if (name === activeDatabase) {
                const err = new ValidationError(`Cannot drop the currently open database ${name}`);
                err.sqlState = '55006';
                throw err;
            }

            const ctx = this.databases.get(name);
            if (!ctx) {
                if (ifExists) {
                    return false;
                }
                const err = new ValidationError(`Database ${name} doesn't exist`);
                err.sqlState = '3D000';
                throw err;
            }

            const sessionRegistry = getSessionRegistry();
            for (const entry of sessionRegistry.sessions.values()) {
                const sess = entry.session;
                if (!sess) {
                    continue;
                }
                if (callerSession && (sess === callerSession || (callerSession.backendPid != null && entry.pid === callerSession.backendPid))) {
                    continue;
                }
                if (sess.databaseManager && sess.databaseManager !== this) {
                    continue;
                }
                const sessDb = sess.currentDatabase || DEFAULT_DATABASE;
                if (sessDb === name) {
                    throw new ValidationError(`database "${name}" is being accessed by other users`, '55006');
                }
            }

            // Wait for any in-flight transactions/DDL on the target database before tearing down files
            await ctx.commitMutex.runExclusive(async () => {
                await this._appendEdit({ type: 'BEGIN_DROP_DATABASE', name });

                this.databases.delete(name);
                this.persistedDatabases.delete(name);
                this.databaseMeta.delete(name);

                // Close auto-ANALYZE and unifiedWal while LSMs are still open so flush/truncate succeeds cleanly
                if (ctx.closeAutoAnalyze) {
                    await ctx.closeAutoAnalyze();
                }
                ctx.lockManager?.close();
                ctx.ssiManager?.close();
                ctx.txManager?.close();
                await ctx.unifiedWal.close();
                await ctx.indexManager.close();
                await ctx.lsm.close();
                await ctx.catalog.close();

                await this.env.fs.rm(ctx.dataDir, { recursive: true, force: true });
                await this._appendEdit({ type: 'DROP_DATABASE', name });
                await this._maybeCompactManifest();
            });

            return true;
        });
    }

    /**
     * Create a new cluster-wide role/user and persist it to DATABASES_MANIFEST.
     * @param {string} name - Role name
     * @param {Object} [options={}] - Role attributes (`password`, `isSuperuser`, `canLogin`, etc.)
     * @returns {Promise<Object>} Created role descriptor
     */
    async createRole(name, options = {}) {
        return this._ddlMutex.runExclusive(async () => {
            this.validateRoleName(name);
            if (this.roles.has(name)) {
                throw new ValidationError(`Role "${name}" already exists`, '42710');
            }

            const oid = this.nextRoleOid++;
            const passwordHash = options.password !== undefined ? hashRolePassword(options.password, name) : null;
            const roleRecord = {
                oid,
                name,
                isSuperuser: Boolean(options.isSuperuser),
                canInherit: options.canInherit !== undefined ? Boolean(options.canInherit) : true,
                canCreateRole: Boolean(options.canCreateRole),
                canCreateDb: Boolean(options.canCreateDb),
                canLogin: options.canLogin !== undefined ? Boolean(options.canLogin) : true,
                canReplication: Boolean(options.canReplication),
                connLimit: options.connLimit ?? -1,
                bypassRls: Boolean(options.bypassRls),
                passwordHash,
                memberOf: new Set()
            };

            await this._appendEdit({
                type: 'CREATE_ROLE',
                oid: roleRecord.oid,
                name: roleRecord.name,
                isSuperuser: roleRecord.isSuperuser,
                canInherit: roleRecord.canInherit,
                canCreateRole: roleRecord.canCreateRole,
                canCreateDb: roleRecord.canCreateDb,
                canLogin: roleRecord.canLogin,
                canReplication: roleRecord.canReplication,
                connLimit: roleRecord.connLimit,
                bypassRls: roleRecord.bypassRls,
                passwordHash: roleRecord.passwordHash
            });

            this.roles.set(name, roleRecord);
            await this._maybeCompactManifest();
            return roleRecord;
        });
    }

    /**
     * Modify attributes of an existing cluster role and persist to DATABASES_MANIFEST.
     * @param {string} name - Role name
     * @param {Object} [options={}] - Updated attributes
     * @returns {Promise<Object>} Updated role descriptor
     */
    async alterRole(name, options = {}) {
        return this._ddlMutex.runExclusive(async () => {
            const role = this.roles.get(name);
            if (!role) {
                throw new ValidationError(`Role "${name}" does not exist`, '42704');
            }

            const edit = { type: 'ALTER_ROLE', name };
            if (options.isSuperuser !== undefined) edit.isSuperuser = Boolean(options.isSuperuser);
            if (options.canInherit !== undefined) edit.canInherit = Boolean(options.canInherit);
            if (options.canCreateRole !== undefined) edit.canCreateRole = Boolean(options.canCreateRole);
            if (options.canCreateDb !== undefined) edit.canCreateDb = Boolean(options.canCreateDb);
            if (options.canLogin !== undefined) edit.canLogin = Boolean(options.canLogin);
            if (options.canReplication !== undefined) edit.canReplication = Boolean(options.canReplication);
            if (options.connLimit !== undefined) edit.connLimit = options.connLimit;
            if (options.bypassRls !== undefined) edit.bypassRls = Boolean(options.bypassRls);
            if (options.password !== undefined) {
                edit.passwordHash = options.password === null ? null : hashRolePassword(options.password, name);
            }

            await this._appendEdit(edit);

            if (edit.isSuperuser !== undefined) role.isSuperuser = edit.isSuperuser;
            if (edit.canInherit !== undefined) role.canInherit = edit.canInherit;
            if (edit.canCreateRole !== undefined) role.canCreateRole = edit.canCreateRole;
            if (edit.canCreateDb !== undefined) role.canCreateDb = edit.canCreateDb;
            if (edit.canLogin !== undefined) role.canLogin = edit.canLogin;
            if (edit.canReplication !== undefined) role.canReplication = edit.canReplication;
            if (edit.connLimit !== undefined) role.connLimit = edit.connLimit;
            if (edit.bypassRls !== undefined) role.bypassRls = edit.bypassRls;
            if (edit.passwordHash !== undefined) role.passwordHash = edit.passwordHash;
            await this._maybeCompactManifest();
            return role;
        });
    }

    /**
     * Drop a cluster role if no database depends on it and persist to DATABASES_MANIFEST.
     * @param {string} name - Role name to drop
     * @param {boolean} [ifExists=false] - Return false cleanly when role is absent
     * @returns {Promise<boolean>} True if dropped, false if absent with IF EXISTS
     */
    async dropRole(name, ifExists = false) {
        return this._ddlMutex.runExclusive(async () => {
            if (name === 'postgres') {
                throw new ValidationError('Cannot drop built-in superuser role "postgres"', '42501');
            }
            if (!this.roles.has(name)) {
                if (ifExists) return false;
                throw new ValidationError(`Role "${name}" does not exist`, '42704');
            }

            // Enforce owner dependency check across databases and intra-database objects
            for (const dbName of this.persistedDatabases) {
                const meta = this.databaseMeta.get(dbName);
                if (meta && meta.owner === name) {
                    throw new ValidationError(
                        `role "${name}" cannot be dropped because some objects depend on it`,
                        '2BP01'
                    );
                }
                const ctx = this.databases.get(dbName);
                if (ctx?.catalog) {
                    const owned = ctx.catalog.findObjectsOwnedBy(name);
                    if (owned.length > 0) {
                        throw new ValidationError(
                            `role "${name}" cannot be dropped because some objects depend on it`,
                            '2BP01'
                        );
                    }
                }
            }

            // Scrub ACL references across databases and intra-database objects before deleting the role
            if (name !== PUBLIC_GRANTEE) {
                for (const dbName of this.persistedDatabases) {
                    const meta = this.databaseMeta.get(dbName);
                    if (meta && (meta.acl?.has(name) || meta.grantOptions?.has(name))) {
                        const nextAcl = cloneAclMap(meta.acl);
                        const nextGrantOpt = cloneAclMap(meta.grantOptions);
                        nextAcl.delete(name);
                        nextGrantOpt.delete(name);
                        // eslint-disable-next-line no-await-in-loop
                        await this._appendEdit({
                            type: 'UPDATE_DATABASE_ACL',
                            name: dbName,
                            acl: serializeAclMap(nextAcl),
                            grantOptions: serializeAclMap(nextGrantOpt)
                        });
                        this.databaseMeta.set(dbName, {
                            owner: meta.owner,
                            tablespace: meta.tablespace,
                            acl: nextAcl,
                            grantOptions: nextGrantOpt
                        });
                    }
                    const ctx = this.databases.get(dbName);
                    if (ctx?.catalog) {
                        const removeAcls = () => ctx.catalog.removeRoleFromAcls(name);
                        // eslint-disable-next-line no-await-in-loop
                        await (ctx.commitMutex ? ctx.commitMutex.runExclusive(removeAcls) : removeAcls());
                    }
                }
            }

            await this._appendEdit({ type: 'DROP_ROLE', name });
            this.roles.delete(name);
            for (const r of this.roles.values()) {
                r.memberOf.delete(name);
            }
            await this._maybeCompactManifest();
            return true;
        });
    }

    /**
     * Grant membership in one or more roles to one or more grantee roles.
     * @param {string[]} roleNames - Roles to grant
     * @param {string[]} granteeNames - Recipient roles
     */
    async grantRoles(roleNames, granteeNames) {
        return this._ddlMutex.runExclusive(async () => {
            for (const roleName of roleNames) {
                if (!this.roles.has(roleName)) {
                    throw new ValidationError(`Role "${roleName}" does not exist`, '42704');
                }
            }
            for (const granteeName of granteeNames) {
                if (!this.roles.has(granteeName)) {
                    throw new ValidationError(`Role "${granteeName}" does not exist`, '42704');
                }
            }

            // Reject direct or transitive circular role membership (PostgreSQL SQLSTATE 0LP01)
            const wouldCycle = (targetRole, candidateGrantee) => {
                if (targetRole === candidateGrantee) return true;
                const visited = new Set([targetRole]);
                const queue = [targetRole];
                while (queue.length > 0) {
                    const curr = queue.shift();
                    const obj = this.roles.get(curr);
                    if (!obj) continue;
                    for (const parent of obj.memberOf) {
                        if (parent === candidateGrantee) return true;
                        if (!visited.has(parent)) {
                            visited.add(parent);
                            queue.push(parent);
                        }
                    }
                }
                return false;
            };

            for (const roleName of roleNames) {
                for (const granteeName of granteeNames) {
                    if (wouldCycle(roleName, granteeName)) {
                        throw new ValidationError(
                            `role "${granteeName}" cannot be a member of "${roleName}"`,
                            '0LP01'
                        );
                    }
                }
            }

            for (const roleName of roleNames) {
                for (const granteeName of granteeNames) {
                    const grantee = this.roles.get(granteeName);
                    if (!grantee.memberOf.has(roleName)) {
                        // eslint-disable-next-line no-await-in-loop
                        await this._appendEdit({ type: 'GRANT_ROLE', role: roleName, grantee: granteeName });
                        grantee.memberOf.add(roleName);
                        // eslint-disable-next-line no-await-in-loop
                        await this._maybeCompactManifest();
                    }
                }
            }
        });
    }

    /**
     * Revoke membership in one or more roles from one or more grantee roles.
     * @param {string[]} roleNames - Roles to revoke
     * @param {string[]} granteeNames - Recipient roles
     */
    async revokeRoles(roleNames, granteeNames) {
        return this._ddlMutex.runExclusive(async () => {
            for (const roleName of roleNames) {
                if (!this.roles.has(roleName)) {
                    throw new ValidationError(`Role "${roleName}" does not exist`, '42704');
                }
            }
            for (const granteeName of granteeNames) {
                if (!this.roles.has(granteeName)) {
                    throw new ValidationError(`Role "${granteeName}" does not exist`, '42704');
                }
            }

            for (const roleName of roleNames) {
                for (const granteeName of granteeNames) {
                    const grantee = this.roles.get(granteeName);
                    if (grantee.memberOf.has(roleName)) {
                        // eslint-disable-next-line no-await-in-loop
                        await this._appendEdit({ type: 'REVOKE_ROLE', role: roleName, grantee: granteeName });
                        grantee.memberOf.delete(roleName);
                        // eslint-disable-next-line no-await-in-loop
                        await this._maybeCompactManifest();
                    }
                }
            }
        });
    }

    /**
     * List all registered cluster roles sorted by OID.
     * @returns {Array<Object>}
     */
    listRoles() {
        return [...this.roles.values()].sort((a, b) => a.oid - b.oid);
    }

    /**
     * Retrieve a single cluster role descriptor by name.
     * @param {string} name - Role name
     * @returns {Object|null}
     */
    getRole(name) {
        return this.roles.get(name) ?? null;
    }

    /**
     * Retrieve owner, tablespace, and ACL metadata for a database.
     * @param {string} name - Database name
     * @returns {{ owner: string, tablespace: string, acl: Map<string, Set<string>>, grantOptions: Map<string, Set<string>> }}
     */
    getDatabaseMeta(name) {
        return this.databaseMeta.get(name) ?? {
            owner: 'postgres',
            tablespace: 'pg_default',
            acl: createDefaultDatabaseAcl(),
            grantOptions: new Map()
        };
    }

    /**
     * Check whether a database exists in the cluster.
     * @param {string} name - Database name
     * @returns {boolean}
     */
    hasDatabase(name) {
        return this.databases.has(name);
    }

    /**
     * Retrieve the runtime context for a database by name.
     * @param {string} [name=DEFAULT_DATABASE] - Database name
     * @returns {Object|null}
     */
    getDatabase(name = DEFAULT_DATABASE) {
        return this.databases.get(name) ?? null;
    }

    /**
     * List all registered database names in sorted order.
     * @returns {string[]}
     */
    listDatabases() {
        return [...this.databases.keys()].sort();
    }

    /**
     * Returns whether this cluster node is running in read-only standby recovery mode.
     * @returns {boolean}
     */
    isStandby() {
        return this.replicationManager?.isStandby() ?? false;
    }

    /**
     * Promotes a read-only standby node to a writable primary.
     * @returns {Promise<{ promoted: boolean, timeline: number, promotedLsn: string }>}
     */
    async promote() {
        return this.replicationManager.promote();
    }

    /**
     * Checks whether a replicated cluster manifest edit has already taken effect in memory
     * so crash recovery or reconnect replays remain idempotent without duplicate manifest writes.
     * @param {Object} edit - Cluster manifest edit record
     * @returns {boolean}
     * @private
     */
    _isClusterEditAlreadyApplied(edit) {
        if (!edit || typeof edit !== 'object') {
            return true;
        }
        switch (edit.type) {
            case 'REPL_LSN':
                return edit.lsn !== undefined && BigInt(edit.lsn) <= this.lastReplicatedClusterLsn;
            case 'NEXT_ROLE_OID':
                return typeof edit.nextRoleOid === 'number' && edit.nextRoleOid <= this.nextRoleOid;
            case 'BEGIN_CREATE_DATABASE':
                return this.persistedDatabases.has(edit.name) || this.pendingOps.get(edit.name) === 'CREATE';
            case 'CREATE_DATABASE':
                return this.persistedDatabases.has(edit.name) && this.databases.has(edit.name);
            case 'BEGIN_DROP_DATABASE':
                return (!this.persistedDatabases.has(edit.name) && !this.databases.has(edit.name)) ||
                    this.pendingOps.get(edit.name) === 'DROP';
            case 'DROP_DATABASE':
                return !this.persistedDatabases.has(edit.name) &&
                    !this.databases.has(edit.name) &&
                    !this.pendingOps.has(edit.name);
            case 'CREATE_ROLE':
                return this.roles.has(edit.name);
            case 'DROP_ROLE':
                return !this.roles.has(edit.name);
            case 'GRANT_ROLE': {
                const grantee = this.roles.get(edit.grantee);
                return Boolean(grantee && grantee.memberOf.has(edit.role));
            }
            case 'REVOKE_ROLE': {
                const grantee = this.roles.get(edit.grantee);
                return !grantee || !grantee.memberOf.has(edit.role);
            }
            default:
                return false;
        }
    }

    /**
     * Recursively fsyncs all regular files and directories inside `dirPath`.
     * @param {string} dirPath
     * @private
     */
    async _fsyncTree(dirPath) {
        const entries = await this.env.fs.readdir(dirPath, { withFileTypes: true });
        for (const entry of entries) {
            const fullPath = path.join(dirPath, entry.name);
            if (entry.isDirectory()) {
                // eslint-disable-next-line no-await-in-loop
                await this._fsyncTree(fullPath);
            } else if (entry.isFile()) {
                // eslint-disable-next-line no-await-in-loop
                await fsyncFile(fullPath, this.env);
            }
        }
        await fsyncDirectory(dirPath, this.env);
    }

    /**
     * Recursively copies staged entries into a local staging directory with per-file and
     * per-directory fsync so subsequent atomic directory swaps stay same-filesystem.
     * @param {string} srcDir
     * @param {string} dstDir
     * @param {Set<string>} skipTopLevel
     * @private
     */
    async _copyStagedTreeWithFsync(srcDir, dstDir, skipTopLevel) {
        await this.env.fs.mkdir(dstDir, { recursive: true });
        const entries = await this.env.fs.readdir(srcDir, { withFileTypes: true });
        for (const entry of entries) {
            if (skipTopLevel && skipTopLevel.has(entry.name)) {
                continue;
            }
            const srcPath = path.join(srcDir, entry.name);
            const dstPath = path.join(dstDir, entry.name);
            if (entry.isDirectory()) {
                // eslint-disable-next-line no-await-in-loop
                await this._copyStagedTreeWithFsync(srcPath, dstPath, null);
            } else if (entry.isFile()) {
                // eslint-disable-next-line no-await-in-loop
                await copyFileAtomicWithSha256(srcPath, dstPath, this.env);
            }
        }
        await fsyncDirectory(dstDir, this.env);
    }

    /**
     * Applies a replicated cluster-level `DATABASES_MANIFEST` edit on a standby node idempotently.
     * @param {Object} edit - Parsed cluster manifest edit
     * @param {bigint|string|number|null} [lsn=null] - Replication LSN of the enclosing frame
     */
    async applyClusterEditFromReplication(edit, lsn = null) {
        return this._ddlMutex.runExclusive(async () => {
            const lsnBig = (lsn !== null && lsn !== undefined) ? BigInt(lsn) : null;
            if (lsnBig !== null && lsnBig <= this.lastReplicatedClusterLsn) {
                return;
            }
            if (this._isClusterEditAlreadyApplied(edit)) {
                if (lsnBig !== null && lsnBig > this.lastReplicatedClusterLsn) {
                    this.lastReplicatedClusterLsn = lsnBig;
                }
                return;
            }

            const persistedEdit = lsnBig !== null ? { ...edit, _replLsn: lsnBig.toString() } : edit;
            await this._appendEdit(persistedEdit, { skipReplication: true });
            this._applyManifestEditInMemory(persistedEdit);
            await this._maybeCompactManifest();

            if (edit.type === 'CREATE_DATABASE' && !this.databases.has(edit.name)) {
                const dbDir = edit.name === DEFAULT_DATABASE
                    ? this.rootDataDir
                    : path.join(this.databasesDir, edit.name);
                const ctx = await this._initDatabaseContext(edit.name, dbDir);
                this.databases.set(edit.name, ctx);
            } else if (edit.type === 'DROP_DATABASE' && this.databases.has(edit.name)) {
                const ctx = this.databases.get(edit.name);
                this.databases.delete(edit.name);
                if (ctx.closeAutoAnalyze) {
                    await ctx.closeAutoAnalyze();
                }
                ctx.lockManager?.close();
                ctx.ssiManager?.close();
                ctx.txManager?.close();
                await ctx.unifiedWal.close();
                await ctx.indexManager.close();
                await ctx.lsm.close();
                await ctx.catalog.close();
                if (edit.name !== DEFAULT_DATABASE) {
                    await this.env.fs.rm(ctx.dataDir, { recursive: true, force: true });
                }
            } else if (edit.type === 'DROP_ROLE') {
                for (const ctx of this.databases.values()) {
                    if (ctx?.catalog) {
                        // eslint-disable-next-line no-await-in-loop
                        await ctx.catalog.removeRoleFromAcls(edit.name);
                    }
                }
            }
        });
    }

    /**
     * Replaces all cluster data and database contexts on a standby from a validated
     * `BASE_BACKUP` staging directory using fsync + atomic directory swap (preserving the
     * previous cluster state until the swap rename succeeds) while retaining `postmaster.pid`,
     * `replication/`, and `wal_archive/`.
     * @param {string} stagingDir - Validated staging directory containing a cluster backup
     */
    async reloadFromStagingDir(stagingDir) {
        return this._ddlMutex.runExclusive(async () => {
            for (const ctx of this.databases.values()) {
                if (ctx.closeAutoAnalyze) {
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.closeAutoAnalyze();
                }
                ctx.lockManager?.close();
                ctx.ssiManager?.close();
                ctx.txManager?.close();
                // eslint-disable-next-line no-await-in-loop
                await ctx.unifiedWal.close();
                // eslint-disable-next-line no-await-in-loop
                await ctx.indexManager.close();
                // eslint-disable-next-line no-await-in-loop
                await ctx.lsm.close();
                // eslint-disable-next-line no-await-in-loop
                await ctx.catalog.close();
            }
            this.databases.clear();
            if (this.blockCache) {
                this.blockCache.clear();
            }
            if (this.fdCache) {
                await this.fdCache.closeAll();
            }

            if (this._manifestHandle) {
                await this._manifestHandle.close();
                this._manifestHandle = null;
            }

            const preservedTopLevel = new Set([LOCK_FILENAME, REPLICATION_DIRNAME, 'wal_archive']);
            const skipStaged = new Set(['BACKUP_META.json', LOCK_FILENAME, REPLICATION_DIRNAME, 'wal_archive']);
            const suffix = `${this.env.clock.now()}_${process.pid}_${this.env.rng.randomUUID().slice(0, 8)}`;

            const resolvedRoot = path.resolve(this.rootDataDir);
            const resolvedStaging = path.resolve(stagingDir);
            const relFromRoot = path.relative(resolvedRoot, resolvedStaging);
            const isInsideRoot = relFromRoot !== '' && !relFromRoot.startsWith('..') && !path.isAbsolute(relFromRoot);

            let sourceDir = resolvedStaging;
            let localStageDir = null;
            if (isInsideRoot) {
                // Ensure every staged file and directory is durable before swapping into live rootDataDir
                await this._fsyncTree(sourceDir);
            } else {
                localStageDir = path.join(this.rootDataDir, `.reload_stage_${suffix}`);
                await this._copyStagedTreeWithFsync(resolvedStaging, localStageDir, skipStaged);
                await fsyncDirectoryTree(localStageDir, this.env);
                sourceDir = localStageDir;
            }

            const oldBackupDir = path.join(this.rootDataDir, `.reload_old_${suffix}`);
            await this.env.fs.mkdir(oldBackupDir, { recursive: true });
            const movedOldEntries = [];
            const movedNewEntries = [];

            try {
                const existingEntries = await this.env.fs.readdir(this.rootDataDir);
                for (const entry of existingEntries) {
                    if (preservedTopLevel.has(entry) || entry.startsWith('.reload_')) {
                        continue;
                    }
                    // eslint-disable-next-line no-await-in-loop
                    await this.env.fs.rename(path.join(this.rootDataDir, entry), path.join(oldBackupDir, entry));
                    movedOldEntries.push(entry);
                }

                const stagedEntries = await this.env.fs.readdir(sourceDir);
                for (const entry of stagedEntries) {
                    if (skipStaged.has(entry) || entry.startsWith('.reload_')) {
                        continue;
                    }
                    // eslint-disable-next-line no-await-in-loop
                    await this.env.fs.rename(path.join(sourceDir, entry), path.join(this.rootDataDir, entry));
                    movedNewEntries.push(entry);
                }

                await this.env.fs.mkdir(this.databasesDir, { recursive: true });
                await fsyncDirectory(this.rootDataDir, this.env);

                this._manifestHandle = await openManifestHandle(this.manifestPath, this.rootDataDir, this.env);
                await this._replayManifest();
                this.persistedDatabases.add(DEFAULT_DATABASE);

                const defaultCtx = await this._initDatabaseContext(DEFAULT_DATABASE, this.rootDataDir);
                this.databases.set(DEFAULT_DATABASE, defaultCtx);

                for (const dbName of this.persistedDatabases) {
                    if (dbName === DEFAULT_DATABASE) continue;
                    const dbDir = path.join(this.databasesDir, dbName);
                    // eslint-disable-next-line no-await-in-loop
                    const ctx = await this._initDatabaseContext(dbName, dbDir);
                    this.databases.set(dbName, ctx);
                }
            } catch (swapErr) {
                if (this._manifestHandle) {
                    await this._manifestHandle.close().catch(() => {});
                    this._manifestHandle = null;
                }
                for (const ctx of this.databases.values()) {
                    if (ctx.closeAutoAnalyze) {
                        // eslint-disable-next-line no-await-in-loop
                        await ctx.closeAutoAnalyze().catch(() => {});
                    }
                    ctx.lockManager?.close();
                    ctx.ssiManager?.close();
                    ctx.txManager?.close();
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.unifiedWal.close().catch(() => {});
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.indexManager.close().catch(() => {});
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.lsm.close().catch(() => {});
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.catalog.close().catch(() => {});
                }
                this.databases.clear();
                if (this.fdCache) {
                    await this.fdCache.closeAll().catch(() => {});
                }

                for (const entry of movedNewEntries) {
                    if (localStageDir) {
                        // eslint-disable-next-line no-await-in-loop
                        await this.env.fs.rm(path.join(this.rootDataDir, entry), { recursive: true, force: true }).catch(() => {});
                    } else {
                        // eslint-disable-next-line no-await-in-loop
                        await this.env.fs.rename(path.join(this.rootDataDir, entry), path.join(sourceDir, entry)).catch(() => {});
                    }
                }
                for (const entry of movedOldEntries) {
                    // eslint-disable-next-line no-await-in-loop
                    await this.env.fs.rename(path.join(oldBackupDir, entry), path.join(this.rootDataDir, entry)).catch(() => {});
                }
                await fsyncDirectory(this.rootDataDir, this.env).catch(() => {});
                await this.env.fs.rm(oldBackupDir, { recursive: true, force: true }).catch(() => {});
                if (localStageDir) {
                    await this.env.fs.rm(localStageDir, { recursive: true, force: true }).catch(() => {});
                }
                throw swapErr;
            }

            await this.env.fs.rm(oldBackupDir, { recursive: true, force: true }).catch(() => {});
            if (localStageDir) {
                await this.env.fs.rm(localStageDir, { recursive: true, force: true }).catch(() => {});
            }
        });
    }

    /**
     * Create a hot online backup of the cluster or a single database into `targetDir`.
     * @param {string} targetDir - Destination directory for the backup
     * @param {Object} [options={}] - Backup options (`scope`, `database`, `overwrite`)
     * @returns {Promise<Object>} Backup metadata summary
     */
    async backup(targetDir, options = {}) {
        return createBackup(this, targetDir, { ...options, env: options.env || this.env });
    }

    /**
     * Flush stats and close all open databases and the cluster manifest.
     */
    async closeAll() {
        try {
            if (this.replicationManager) {
                await this.replicationManager.close();
            }
            for (const ctx of this.databases.values()) {
                if (ctx.closeAutoAnalyze) {
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.closeAutoAnalyze();
                }
                ctx.lockManager?.close();
                ctx.ssiManager?.close();
                ctx.txManager?.close();
                // eslint-disable-next-line no-await-in-loop
                await ctx.catalog.flushStats();
                // eslint-disable-next-line no-await-in-loop
                await ctx.unifiedWal.close();
                // eslint-disable-next-line no-await-in-loop
                await ctx.indexManager.close();
                // eslint-disable-next-line no-await-in-loop
                await ctx.lsm.close();
                // eslint-disable-next-line no-await-in-loop
                await ctx.catalog.close();
            }
            this.databases.clear();
            if (this.blockCache) {
                this.blockCache.clear();
            }
            if (this.fdCache) {
                await this.fdCache.closeAll();
            }

            if (this._manifestHandle) {
                await this._manifestHandle.close();
                this._manifestHandle = null;
            }
        } finally {
            await this._dirLock.release();
        }
    }
}
