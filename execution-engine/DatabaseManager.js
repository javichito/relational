import { open, mkdir, rm } from 'node:fs/promises';
import path from 'path';
import Mutex from '../utils/Mutex.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { Catalog } from '../catalog/Catalog.js';
import { IndexManager } from '../storage/lsm/IndexManager.js';
import { UnifiedWal } from '../storage/lsm/UnifiedWal.js';
import { decodeVersionedKey } from '../storage/lsm/mvccUtils.js';
import { PlanExecutor } from './PlanExecutor.js';
import { TransactionManager } from './TransactionManager.js';
import { LockManager } from './LockManager.js';
import { SsiManager } from './SsiManager.js';
import ValidationError from './errors/ValidationError.js';

export const DEFAULT_DATABASE = 'relational';

const MAX_DATABASE_NAME_LENGTH = 63;
const VALID_DATABASE_NAME_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

/**
 * Manages isolated database instances (Catalog, LSMTree, IndexManager, UnifiedWal, PlanExecutor)
 * under a cluster data directory with crash-safe manifest persistence.
 */
export class DatabaseManager {
    /**
     * Create a new DatabaseManager rooted at the given cluster data directory.
     * @param {string} rootDataDir - Base data directory for the cluster
     */
    constructor(rootDataDir) {
        this.rootDataDir = rootDataDir;
        this.databasesDir = path.join(rootDataDir, 'databases');
        this.manifestPath = path.join(rootDataDir, 'DATABASES_MANIFEST');
        this.databases = new Map();
        this.persistedDatabases = new Set([DEFAULT_DATABASE]);
        this.pendingOps = new Map();
        this._manifestHandle = null;
        this._manifestMutex = new Mutex();
        this._ddlMutex = new Mutex();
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

        await mkdir(this.rootDataDir, { recursive: true });
        await mkdir(this.databasesDir, { recursive: true });

        this._manifestHandle = await open(this.manifestPath, 'a+');
        await this._replayManifest();

        // Roll forward/back incomplete database DDL before opening surviving databases
        for (const [name, op] of [...this.pendingOps.entries()]) {
            if (name !== DEFAULT_DATABASE && VALID_DATABASE_NAME_RE.test(name)) {
                const dbDir = path.join(this.databasesDir, name);
                // eslint-disable-next-line no-await-in-loop
                await rm(dbDir, { recursive: true, force: true });
            }
            this.persistedDatabases.delete(name);
            if (op === 'CREATE' || op === 'DROP') {
                // eslint-disable-next-line no-await-in-loop
                await this._appendEdit({ type: 'DROP_DATABASE', name });
            }
            this.pendingOps.delete(name);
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
    }

    /**
     * Replay DATABASES_MANIFEST to reconstruct persisted database membership and pending DDL.
     * @private
     */
    async _replayManifest() {
        this.persistedDatabases = new Set([DEFAULT_DATABASE]);
        this.pendingOps.clear();

        const content = await this._manifestHandle.readFile('utf8');
        if (!content.trim()) return;

        for (const line of content.trim().split('\n')) {
            if (!line.trim()) continue;
            try {
                const edit = JSON.parse(line);
                switch (edit.type) {
                    case 'BEGIN_CREATE_DATABASE':
                        this.pendingOps.set(edit.name, 'CREATE');
                        break;
                    case 'CREATE_DATABASE':
                        this.pendingOps.delete(edit.name);
                        this.persistedDatabases.add(edit.name);
                        break;
                    case 'BEGIN_DROP_DATABASE':
                        this.pendingOps.set(edit.name, 'DROP');
                        break;
                    case 'DROP_DATABASE':
                        this.pendingOps.delete(edit.name);
                        this.persistedDatabases.delete(edit.name);
                        break;
                }
            } catch {
                // Skip truncated/corrupt tail lines for crash tolerance
                console.error('DatabaseManager: skipping malformed manifest line');
            }
        }
    }

    /**
     * Append a durable edit to DATABASES_MANIFEST with fsync.
     * @param {Object} edit - Manifest edit record
     * @private
     */
    async _appendEdit(edit) {
        return this._manifestMutex.runExclusive(async () => {
            const line = JSON.stringify(edit) + '\n';
            await this._manifestHandle.write(line);
            await this._manifestHandle.sync();
        });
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
            txManager = new TransactionManager(dbDir);
            await txManager.open();
            const getSafeGcTs = () => txManager.getSafeGcTs();

            // Primary LSM is WAL-managed by UnifiedWal so it never collides on memtable.log
            lsm = new LSMTree(dbDir, { externalWal: true, getSafeGcTs });
            await lsm.open();

            catalog = new Catalog(dbDir);
            catalog.listDatabases = () => this.listDatabases();
            await catalog.open();

            const tables = catalog.getTablesView();

            unifiedWal = new UnifiedWal(dbDir, {
                onReplayEntry: (entry) => {
                    const { txId, isVersioned } = decodeVersionedKey(entry.key);
                    if (isVersioned) {
                        txManager.observeReplayedTs(txId);
                    }
                }
            });
            unifiedWal.register('primary', lsm);

            indexManager = new IndexManager(dbDir, { getSafeGcTs });
            await indexManager.init(catalog.tables);
            for (const index of indexManager.getAllIndexes()) {
                const idxSchema = index.indexDef.schema ?? 'public';
                unifiedWal.register(`idx:${idxSchema}.${index.indexDef.name}`, index.lsm);
            }

            const deleteLsmKeysByRange = async (startKey, endKey) => {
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

            const pendingSchemaDrops = [];

            // Complete or roll back any interrupted DDL recorded in this database's MANIFEST
            for (const pending of catalog.getPendingOps()) {
                if (pending.type === 'CREATE') {
                    const idxSchema = pending.schema ?? pending.indexDef?.schema ?? 'public';
                    // eslint-disable-next-line no-await-in-loop
                    await indexManager.cleanupOrphanedIndex(pending.name, idxSchema);
                    // eslint-disable-next-line no-await-in-loop
                    await catalog.dropIndex(pending.name, true, idxSchema);
                } else if (pending.type === 'DROP') {
                    const idxSchema = pending.schema ?? 'public';
                    unifiedWal.unregister(`idx:${idxSchema}.${pending.name}`);
                    // eslint-disable-next-line no-await-in-loop
                    await indexManager.dropIndex(pending.name, true, idxSchema);
                    // eslint-disable-next-line no-await-in-loop
                    await catalog.dropIndex(pending.name, true, idxSchema);
                } else if (pending.type === 'DROP_SCHEMA') {
                    const schemaName = pending.schemaName;
                    for (const idxName of pending.indexNames || []) {
                        unifiedWal.unregister(`idx:${schemaName}.${idxName}`);
                        // eslint-disable-next-line no-await-in-loop
                        await indexManager.dropIndex(idxName, true, schemaName);
                    }
                    if (catalog.getSchema(schemaName)) {
                        // eslint-disable-next-line no-await-in-loop
                        await catalog.dropSchema(schemaName, true);
                    }
                    pendingSchemaDrops.push(schemaName);
                }
            }

            await unifiedWal.open();

            // If TX_EPOCH was missing on disk, scan SSTable keys so recovered MVCC timestamps
            // still advance the watermark above any pre-existing persisted version.
            if (!txManager.hadEpochFile) {
                if (lsm.sstables.length > 0) {
                    for await (const entry of lsm.scanRaw(null, null)) {
                        const { txId, isVersioned } = decodeVersionedKey(entry.key);
                        if (isVersioned) {
                            txManager.observeReplayedTs(txId);
                        }
                    }
                }
                for (const index of indexManager.getAllIndexes()) {
                    if (index.lsm.sstables.length > 0) {
                        // eslint-disable-next-line no-await-in-loop
                        for await (const entry of index.lsm.scanRaw(null, null)) {
                            const { txId, isVersioned } = decodeVersionedKey(entry.key);
                            if (isVersioned) {
                                txManager.observeReplayedTs(txId);
                            }
                        }
                    }
                }
            }
            await txManager.finalizeRecovery();

            // Delete rows for interrupted DROP SCHEMA after UnifiedWal replay so any replayed
            // rows from the dropped schema are also durably removed.
            for (const schemaName of pendingSchemaDrops) {
                // eslint-disable-next-line no-await-in-loop
                await deleteLsmKeysByRange(`row:${schemaName}.`, `row:${schemaName}/`);
                // eslint-disable-next-line no-await-in-loop
                await catalog.clearSchemaDropPending(schemaName);
            }

            const commitMutex = new Mutex();
            lockManager = new LockManager();
            ssiManager = new SsiManager();
            const planExecutor = new PlanExecutor(
                catalog, tables, lsm, indexManager, unifiedWal, commitMutex, txManager, lockManager, ssiManager
            );

            return {
                name,
                dataDir: dbDir,
                lsm,
                catalog,
                tables,
                unifiedWal,
                indexManager,
                commitMutex,
                txManager,
                lockManager,
                ssiManager,
                planExecutor,
                deleteLsmKeysByRange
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
     * @returns {Promise<Object>} Created or existing database context
     */
    async createDatabase(name, ifNotExists = false) {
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

            const dbDir = path.join(this.databasesDir, name);
            await this._appendEdit({ type: 'BEGIN_CREATE_DATABASE', name });

            let ctx;
            try {
                ctx = await this._initDatabaseContext(name, dbDir);
            } catch (err) {
                await rm(dbDir, { recursive: true, force: true }).catch(() => {});
                await this._appendEdit({ type: 'DROP_DATABASE', name });
                throw err;
            }

            await this._appendEdit({ type: 'CREATE_DATABASE', name });
            this.databases.set(name, ctx);
            this.persistedDatabases.add(name);
            return ctx;
        });
    }

    /**
     * Drop a database, closing its storage/catalog handles and deleting its data directory.
     * @param {string} name - Database name to drop
     * @param {boolean} [ifExists=false] - Succeed silently if database does not exist
     * @param {string} [activeDatabase=DEFAULT_DATABASE] - Caller's active database (cannot be dropped)
     * @returns {Promise<boolean>} True if a database was dropped, false if skipped via IF EXISTS
     */
    async dropDatabase(name, ifExists = false, activeDatabase = DEFAULT_DATABASE) {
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

            // Wait for any in-flight transactions/DDL on the target database before tearing down files
            await ctx.commitMutex.runExclusive(async () => {
                await this._appendEdit({ type: 'BEGIN_DROP_DATABASE', name });

                this.databases.delete(name);
                this.persistedDatabases.delete(name);

                // Close unifiedWal while LSMs are still open so its flush/truncate succeeds cleanly
                ctx.lockManager?.close();
                ctx.ssiManager?.close();
                ctx.txManager?.close();
                await ctx.unifiedWal.close();
                await ctx.indexManager.close();
                await ctx.lsm.close();
                await ctx.catalog.close();

                await rm(ctx.dataDir, { recursive: true, force: true });
                await this._appendEdit({ type: 'DROP_DATABASE', name });
            });

            return true;
        });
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
     * Flush stats and close all open databases and the cluster manifest.
     */
    async closeAll() {
        for (const ctx of this.databases.values()) {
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

        if (this._manifestHandle) {
            await this._manifestHandle.close();
            this._manifestHandle = null;
        }
    }
}
