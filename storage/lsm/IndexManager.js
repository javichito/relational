import { SecondaryIndex } from './SecondaryIndex.js';
import { renameColumnInIndexDef, renameTableInIndexDef } from '../../catalog/IndexDescriptor.js';
import { buildRowKey, buildRowScanRange, resolveSchemaAndName } from './keyUtils.js';
import { encodeCompositePrimaryKey, fromStorageRow, serializeKeyValue } from '../../execution-engine/ValueUtils.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import path from 'path';
import { defaultRealEnv } from '../../utils/env/index.js';
import { fsyncDirectory } from './VersionSet.js';

/**
 * IndexManager coordinates all secondary indexes in the database.
 * Responsible for:
 * - Loading/creating/dropping indexes
 * - Routing DML operations to affected indexes
 * - Providing index scan capabilities to the execution engine
 * 
 * State Machine: CLOSED → INITIALIZING → OPEN → CLOSING → CLOSED
 */
export class IndexManager {
    /** @type {'CLOSED' | 'INITIALIZING' | 'OPEN' | 'CLOSING'} */
    #state = 'CLOSED';

    /**
     * @param {string} dataDir - Base data directory
     * @param {Object} [options]
     * @param {(() => number|null)|null} [options.getSafeGcTs=null] - MVCC safe GC watermark provider wired into each index LSM
     * @param {((txId: number) => boolean)|null} [options.isCommitInvisible=null] - Predicate hiding in-flight or aborted commits
     * @param {((txId: number) => boolean)|null} [options.isCommitAborted=null] - Aborted MVCC commit predicate wired into each index LSM
     * @param {(() => number[])|null} [options.getAbortedCommitTs=null] - Aborted MVCC commit snapshot provider wired into each index LSM
     * @param {import('./BlockCache.js').BlockCache|null} [options.blockCache=null] - Optional shared SSTable block cache
     * @param {import('./FdCache.js').FdCache|null} [options.fdCache=null] - Optional shared LRU file-descriptor cache
     * @param {Object|null} [options.sstableCompression=null] - SSTable block compression settings
     * @param {number} [options.tombstoneRetentionMs=0] - Compaction tombstone retention window in ms
     * @param {Object|null} [options.writeController=null] - Write stall/backpressure configuration
     * @param {Object|null} [options.rateLimiter=null] - Optional I/O rate limiter instance or configuration
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(dataDir, options = {}) {
        this.dataDir = dataDir;
        this.env = options.env || defaultRealEnv;
        this.indexesDir = path.join(dataDir, 'indexes');
        this.indexes = new Map();       // indexName -> SecondaryIndex
        this.tableIndexes = new Map();  // tableName -> Set<indexName>
        /** @type {(() => number|null)|null} */
        this.getSafeGcTs = typeof options.getSafeGcTs === 'function' ? options.getSafeGcTs : null;
        /** @type {((txId: number) => boolean)|null} */
        this.isCommitInvisible = typeof options.isCommitInvisible === 'function' ? options.isCommitInvisible : null;
        /** @type {((txId: number) => boolean)|null} */
        this.isCommitAborted = typeof options.isCommitAborted === 'function' ? options.isCommitAborted : null;
        /** @type {(() => number[])|null} */
        this.getAbortedCommitTs = typeof options.getAbortedCommitTs === 'function' ? options.getAbortedCommitTs : null;
        /** @type {import('./BlockCache.js').BlockCache|null} */
        this.blockCache = options.blockCache ?? null;
        /** @type {import('./FdCache.js').FdCache|null|undefined} */
        this.fdCache = options.fdCache;
        this.sstableCompression = options.sstableCompression ?? null;
        this.tombstoneRetentionMs = options.tombstoneRetentionMs ?? 0;
        this.writeController = options.writeController ?? null;
        this.rateLimiter = options.rateLimiter ?? null;
    }

    get state() {
        return this.#state;
    }

    /**
     * Initialize the index manager and load existing indexes.
     * @param {Map} tables - Current table schemas
     */
    async init(tables) {
        if (this.#state !== 'CLOSED') {
            throw new Error(`Cannot init IndexManager: current state is ${this.#state}`);
        }

        this.#state = 'INITIALIZING';

        try {
            // Create indexes directory if needed and persist it in the parent database directory.
            await this.env.fs.mkdir(this.indexesDir, { recursive: true });
            await fsyncDirectory(this.dataDir, this.env);

            // Load indexes from table schemas
            for (const [tableKey, tableSchema] of tables) {
                const tableIndexes = tableSchema.indexes instanceof Map
                    ? Array.from(tableSchema.indexes.values())
                    : (tableSchema.indexes || []);
                if (tableIndexes.length > 0) {
                    const schemaName = tableSchema.schema ?? 'public';
                    const rawTableName = tableSchema.name ?? resolveSchemaAndName(tableKey, schemaName).name;
                    for (const indexDef of tableIndexes) {
                        // eslint-disable-next-line no-await-in-loop
                        await this.loadIndex({
                            ...indexDef,
                            tableName: rawTableName,
                            schema: indexDef.schema ?? schemaName
                        });
                    }
                }
            }

            this.#state = 'OPEN';
        } catch (err) {
            // Cleanup on failure
            await this._closeAllIndexes();
            this.#state = 'CLOSED';
            throw err;
        }
    }

    /**
     * Load an existing index from disk.
     * @param {Object} indexDef - Index definition
     */
    async loadIndex(indexDef) {
        const schemaName = indexDef.schema ?? 'public';
        const { name: rawTableName, qualifiedName: qualifiedTableName } = resolveSchemaAndName(indexDef.tableName, schemaName);
        const { name: rawIndexName, qualifiedName: qualifiedIndexName } = resolveSchemaAndName(indexDef.name, schemaName);
        const normalizedDef = {
            ...indexDef,
            name: rawIndexName,
            tableName: rawTableName,
            schema: schemaName
        };

        const index = new SecondaryIndex(this.dataDir, normalizedDef, {
            getSafeGcTs: this.getSafeGcTs,
            isCommitInvisible: this.isCommitInvisible,
            isCommitAborted: this.isCommitAborted,
            getAbortedCommitTs: this.getAbortedCommitTs,
            blockCache: this.blockCache,
            ...(this.fdCache !== undefined ? { fdCache: this.fdCache } : {}),
            sstableCompression: this.sstableCompression,
            tombstoneRetentionMs: this.tombstoneRetentionMs,
            writeController: this.writeController,
            rateLimiter: this.rateLimiter,
            env: this.env
        });
        await index.open();

        this.indexes.set(qualifiedIndexName, index);

        if (!this.tableIndexes.has(qualifiedTableName)) {
            this.tableIndexes.set(qualifiedTableName, new Set());
        }
        this.tableIndexes.get(qualifiedTableName).add(qualifiedIndexName);
    }

    /**
     * Create a new index, backfilling from existing MVCC-visible data.
     * Uses a single-pass scan with in-memory dedup for better performance.
     * @param {Object} indexDef - Index definition from AST
     * @param {Object} table - Table schema
     * @param {Object} lsm - Primary LSMTree for scanning existing rows
     * @param {Object} [options] - Optional MVCC backfill options
     * @param {number} [options.readTs=Infinity] - Snapshot timestamp used to scan primary rows
     * @param {number|null} [options.commitTs=null] - Commit timestamp for backfilled index entries (null for unversioned legacy mode)
     * @returns {Promise<SecondaryIndex>} The created index
     */
    async createIndex(indexDef, table, lsm, options = {}) {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot create index: IndexManager state is ${this.#state}`);
        }

        const {
            readTs = Infinity,
            commitTs = null,
            writeOverlay = null,
            skipDiskScan = false,
            usePkForDiskRows = false,
            session = null
        } = options;

        // Validate plain key columns exist
        for (const colName of indexDef.columns) {
            if (!colName) continue;
            const col = table.columns.find(c => c.name === colName);
            if (!col) {
                throw new Error(`Column ${colName} does not exist in table ${indexDef.tableName}`);
            }
        }

        for (const colName of (indexDef.includeColumns || [])) {
            const col = table.columns.find(c => c.name === colName);
            if (!col) {
                throw new Error(`Column ${colName} does not exist in table ${indexDef.tableName}`);
            }
        }

        const schemaName = indexDef.schema ?? table?.schema ?? 'public';
        const { name: rawTableName, qualifiedName: qualifiedTableName } = resolveSchemaAndName(indexDef.tableName, schemaName);
        const { name: rawIndexName, qualifiedName: qualifiedIndexName } = resolveSchemaAndName(indexDef.name, schemaName);
        const normalizedDef = {
            ...indexDef,
            name: rawIndexName,
            tableName: rawTableName,
            schema: schemaName
        };

        // Check for duplicate index name within schema
        if (this.indexes.has(qualifiedIndexName)) {
            throw new Error(`Index ${rawIndexName} already exists`);
        }

        // Remove any leftover directory from an un-synced drop or crashed create before opening a fresh index.
        const staleIndexDir = path.join(this.indexesDir, qualifiedIndexName);
        await this.env.fs.rm(staleIndexDir, { recursive: true, force: true });
        await fsyncDirectory(this.indexesDir, this.env);

        const index = new SecondaryIndex(this.dataDir, normalizedDef, {
            getSafeGcTs: this.getSafeGcTs,
            isCommitInvisible: this.isCommitInvisible,
            isCommitAborted: this.isCommitAborted,
            getAbortedCommitTs: this.getAbortedCommitTs,
            blockCache: this.blockCache,
            ...(this.fdCache !== undefined ? { fdCache: this.fdCache } : {}),
            sstableCompression: this.sstableCompression,
            tombstoneRetentionMs: this.tombstoneRetentionMs,
            writeController: this.writeController,
            rateLimiter: this.rateLimiter,
            env: this.env
        });
        await index.open();

        try {
            // For unique indexes, track seen values in memory during backfill
            // This is O(n) instead of O(n²) for the duplicate check
            const seenValues = normalizedDef.unique ? new Set() : null;

            const BATCH_SIZE = 1000;
            let batch = [];

            const appendRowToIndex = async (row, encodedPK) => {
                if (!index.matchesWherePredicate(row, table)) {
                    return;
                }
                if (normalizedDef.unique) {
                    const { values: indexedValues } = index.extractIndexValuesAndColumnDefs(row, table);

                    // Skip NULL values for unique check (SQL semantics)
                    const hasNull = indexedValues.some(v => v === null || v === undefined);
                    if (!hasNull) {
                        const valueKey = serializeKeyValue(indexedValues);
                        if (seenValues.has(valueKey)) {
                            throw new Error(`Cannot create unique index: duplicate values found`);
                        }
                        seenValues.add(valueKey);
                    }
                }

                const indexEntry = index.buildInsertEntry(row, encodedPK, table, commitTs);
                if (!indexEntry) {
                    return;
                }
                batch.push(indexEntry);

                if (batch.length >= BATCH_SIZE) {
                    await index.lsm.batch(batch);
                    batch = [];
                }
            };

            const supersededKeys = new Set();
            const overlayPuts = [];
            if (writeOverlay && writeOverlay.size > 0) {
                for (const [ovKey, ovEntry] of writeOverlay.entries()) {
                    if (ovEntry.schemaName === schemaName && ovEntry.tableName === rawTableName) {
                        supersededKeys.add(ovKey);
                        if (ovEntry.baseKey) {
                            supersededKeys.add(ovEntry.baseKey);
                        }
                        if (ovEntry.type === 'put') {
                            overlayPuts.push(ovEntry);
                        }
                    }
                }
            }

            let iterCount = 0;
            checkCancellation(session);

            if (!skipDiskScan) {
                const pkCols = usePkForDiskRows && typeof table.getPrimaryKeyColumns === 'function'
                    ? table.getPrimaryKeyColumns()
                    : [];
                const pkColIndices = pkCols.map(cName => table.columns.findIndex(c => c.name === cName));
                const pkColDefs = pkColIndices.map(i => table.columns[i]);

                const { startKey, endKey } = buildRowScanRange(rawTableName, schemaName);
                for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(session, iterCount);
                    }
                    if (supersededKeys.has(entry.key)) {
                        continue;
                    }
                    // Primary LSM stores serialized type wrappers ({ __bigint, __decimal, ... });
                    // restore runtime values so unique checks and index encoders match INSERT/UPDATE.
                    const row = fromStorageRow(entry.value);
                    let encodedPK;
                    if (usePkForDiskRows && pkColIndices.length > 0 && pkColIndices.every(i => i >= 0)) {
                        const pkVals = pkColIndices.map(i => row[i]);
                        encodedPK = encodeCompositePrimaryKey(pkVals, pkColDefs);
                    } else {
                        const keyParts = entry.key.split(':');
                        encodedPK = keyParts.slice(2).join(':');
                    }
                    await appendRowToIndex(row, encodedPK);
                }
            }

            for (const ovEntry of overlayPuts) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(session, iterCount);
                }
                // eslint-disable-next-line no-await-in-loop
                await appendRowToIndex(ovEntry.row, ovEntry.encodedPk);
            }

            if (batch.length > 0) {
                await index.lsm.batch(batch);
            }

            // Register index
            this.indexes.set(qualifiedIndexName, index);
            if (!this.tableIndexes.has(qualifiedTableName)) {
                this.tableIndexes.set(qualifiedTableName, new Set());
            }
            this.tableIndexes.get(qualifiedTableName).add(qualifiedIndexName);

            return index;
        } catch (err) {
            // Cleanup on failure
            await index.close();
            await this.env.fs.rm(index.directory, { recursive: true, force: true });
            throw err;
        }
    }

    /**
     * Drop an index.
     * @param {string} indexName - Name of index to drop (bare or schema-qualified)
     * @param {boolean} [ifExists=false] - Don't error if index doesn't exist
     * @param {string} [schemaName='public'] - Schema name when indexName is unqualified
     */
    async dropIndex(indexName, ifExists = false, schemaName = 'public') {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot drop index: IndexManager state is ${this.#state}`);
        }

        const { qualifiedName: qualifiedIndexName } = resolveSchemaAndName(indexName, schemaName);
        const index = this.indexes.get(qualifiedIndexName);
        if (!index) {
            if (ifExists) {
                return;
            }
            throw new Error(`Index ${indexName} does not exist`);
        }

        await index.close();

        // Remove from disk and fsync parent so a power loss cannot resurrect the dropped index directory.
        await this.env.fs.rm(index.directory, { recursive: true, force: true });
        await fsyncDirectory(this.indexesDir, this.env);

        // Unregister
        this.indexes.delete(qualifiedIndexName);
        const idxSchema = index.indexDef.schema ?? schemaName;
        const qualifiedTableName = `${idxSchema}.${index.indexDef.tableName}`;
        if (this.tableIndexes.has(qualifiedTableName)) {
            this.tableIndexes.get(qualifiedTableName).delete(qualifiedIndexName);
        }
    }

    /**
     * Updates in-memory table-to-index mappings and index definitions when a table is renamed.
     * @param {string} schemaName - Owning schema name
     * @param {string} oldTableName - Previous table name
     * @param {string} newTableName - New table name
     */
    renameTable(schemaName, oldTableName, newTableName) {
        if (oldTableName === newTableName) return;
        const oldKey = `${schemaName}.${oldTableName}`;
        const newKey = `${schemaName}.${newTableName}`;
        const idxSet = this.tableIndexes.get(oldKey);
        if (!idxSet) return;
        this.tableIndexes.delete(oldKey);
        if (!this.tableIndexes.has(newKey)) {
            this.tableIndexes.set(newKey, new Set());
        }
        const targetSet = this.tableIndexes.get(newKey);
        for (const qualifiedIdxName of idxSet) {
            targetSet.add(qualifiedIdxName);
            const idx = this.indexes.get(qualifiedIdxName);
            if (idx) {
                idx.indexDef = renameTableInIndexDef(idx.indexDef, oldTableName, newTableName);
            }
        }
    }

    /**
     * Updates in-memory index column references when a table column is renamed.
     * @param {string} schemaName - Owning schema name
     * @param {string} tableName - Table name
     * @param {string} oldColumnName - Previous column name
     * @param {string} newColumnName - New column name
     */
    renameColumn(schemaName, tableName, oldColumnName, newColumnName) {
        if (oldColumnName === newColumnName) return;
        for (const idx of this.getIndexesForTable(tableName, schemaName)) {
            idx.indexDef = renameColumnInIndexDef(idx.indexDef, oldColumnName, newColumnName);
        }
    }

    /**
     * Clean up orphaned index files (from incomplete CREATE).
     * @param {string} indexName - Name of orphaned index (bare or schema-qualified)
     * @param {string} [schemaName='public'] - Schema name when indexName is unqualified
     */
    async cleanupOrphanedIndex(indexName, schemaName = 'public') {
        const { qualifiedName: qualifiedIndexName } = resolveSchemaAndName(indexName, schemaName);

        // If index is loaded, drop it normally
        if (this.indexes.has(qualifiedIndexName)) {
            await this.dropIndex(qualifiedIndexName, true);
            return;
        }

        // Otherwise delete any leftover directory and persist the removal in indexesDir.
        const indexDir = path.join(this.indexesDir, qualifiedIndexName);
        await this.env.fs.rm(indexDir, { recursive: true, force: true });
        await fsyncDirectory(this.indexesDir, this.env);
    }

    /**
     * Get all indexes for a table.
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} [schemaName='public'] - Schema name when tableName is unqualified
     * @returns {SecondaryIndex[]} Array of indexes
     */
    getIndexesForTable(tableName, schemaName = 'public') {
        const { qualifiedName: qualifiedTableName } = resolveSchemaAndName(tableName, schemaName);
        const indexNames = this.tableIndexes.get(qualifiedTableName);
        if (!indexNames || indexNames.size === 0) {
            return [];
        }
        return Array.from(indexNames)
            .map(name => this.indexes.get(name))
            .filter(idx => idx !== undefined);
    }

    /**
     * Build batch entries for index maintenance on INSERT.
     * @param {Array} row - Row being inserted
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {number|null} [commitTs=null] - MVCC commit timestamp
     * @returns {Object[]} Batch entries for all indexes (flat array)
     */
    buildInsertEntries(row, encodedPK, table, tableName, schemaName = table?.schema ?? 'public', commitTs = null) {
        const entries = [];
        for (const index of this.getIndexesForTable(tableName, schemaName)) {
            const entry = index.buildInsertEntry(row, encodedPK, table, commitTs);
            if (entry) entries.push(entry);
        }
        return entries;
    }

    /**
     * Build batch entries for index maintenance on INSERT, grouped by index.
     * @param {Array} row - Row being inserted
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {number|null} [commitTs=null] - MVCC commit timestamp
     * @returns {Map<string, Object[]>} Map of qualified index key to entries
     */
    buildInsertEntriesGrouped(row, encodedPK, table, tableName, schemaName = table?.schema ?? 'public', commitTs = null) {
        const grouped = new Map();
        for (const index of this.getIndexesForTable(tableName, schemaName)) {
            const entry = index.buildInsertEntry(row, encodedPK, table, commitTs);
            if (!entry) continue;
            const idxSchema = index.indexDef.schema ?? 'public';
            const key = `idx:${idxSchema}.${index.indexDef.name}`;
            if (!grouped.has(key)) grouped.set(key, []);
            grouped.get(key).push(entry);
        }
        return grouped;
    }

    /**
     * Build batch entries for index maintenance on DELETE.
     * @param {Array} row - Row being deleted
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {number|null} [commitTs=null] - MVCC commit timestamp
     * @returns {Object[]} Batch entries for all indexes (flat array)
     */
    buildDeleteEntries(row, encodedPK, table, tableName, schemaName = table?.schema ?? 'public', commitTs = null) {
        const entries = [];
        for (const index of this.getIndexesForTable(tableName, schemaName)) {
            const entry = index.buildDeleteEntry(row, encodedPK, table, commitTs);
            if (entry) entries.push(entry);
        }
        return entries;
    }

    /**
     * Build batch entries for index maintenance on DELETE, grouped by index.
     * @param {Array} row - Row being deleted
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {number|null} [commitTs=null] - MVCC commit timestamp
     * @returns {Map<string, Object[]>} Map of qualified index key to entries
     */
    buildDeleteEntriesGrouped(row, encodedPK, table, tableName, schemaName = table?.schema ?? 'public', commitTs = null) {
        const grouped = new Map();
        for (const index of this.getIndexesForTable(tableName, schemaName)) {
            const entry = index.buildDeleteEntry(row, encodedPK, table, commitTs);
            if (!entry) continue;
            const idxSchema = index.indexDef.schema ?? 'public';
            const key = `idx:${idxSchema}.${index.indexDef.name}`;
            if (!grouped.has(key)) grouped.set(key, []);
            grouped.get(key).push(entry);
        }
        return grouped;
    }

    /**
     * Build batch entries for index maintenance on UPDATE.
     * @param {Array} oldRow - Old row data
     * @param {Array} newRow - New row data
     * @param {string} oldEncodedPK - Old encoded primary key
     * @param {string} newEncodedPK - New encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {number|null} [commitTs=null] - MVCC commit timestamp
     * @returns {Object[]} Batch entries for all indexes (flat array)
     */
    buildUpdateEntries(oldRow, newRow, oldEncodedPK, newEncodedPK, table, tableName, schemaName = table?.schema ?? 'public', commitTs = null) {
        const entries = [];
        for (const index of this.getIndexesForTable(tableName, schemaName)) {
            entries.push(...index.buildUpdateEntries(oldRow, newRow, oldEncodedPK, newEncodedPK, table, commitTs));
        }
        return entries;
    }

    /**
     * Build batch entries for index maintenance on UPDATE, grouped by index.
     * @param {Array} oldRow - Old row data
     * @param {Array} newRow - New row data
     * @param {string} oldEncodedPK - Old encoded primary key
     * @param {string} newEncodedPK - New encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {number|null} [commitTs=null] - MVCC commit timestamp
     * @returns {Map<string, Object[]>} Map of qualified index key to entries
     */
    buildUpdateEntriesGrouped(oldRow, newRow, oldEncodedPK, newEncodedPK, table, tableName, schemaName = table?.schema ?? 'public', commitTs = null) {
        const grouped = new Map();
        for (const index of this.getIndexesForTable(tableName, schemaName)) {
            const entries = index.buildUpdateEntries(oldRow, newRow, oldEncodedPK, newEncodedPK, table, commitTs);
            if (entries.length === 0) continue;
            const idxSchema = index.indexDef.schema ?? 'public';
            const key = `idx:${idxSchema}.${index.indexDef.name}`;
            if (!grouped.has(key)) grouped.set(key, []);
            grouped.get(key).push(...entries);
        }
        return grouped;
    }

    /**
     * Check unique constraints on all unique indexes for a table.
     * @param {Array} row - Row to check
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string|null} [excludePK=null] - PK to exclude (for UPDATE)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {Object} [options] - Optional MVCC, transaction overlay, and index filter overrides
     * @returns {Promise<{violated: boolean, indexName: string|null, conflictingPK: string|null}>}
     */
    async checkUniqueConstraints(row, table, tableName, excludePK = null, schemaName = table?.schema ?? 'public', options = {}) {
        const excludedIndexNames = options?.excludedIndexNames || null;
        const onlyIndexNames = options?.onlyIndexNames || null;
        for (const index of this.getIndexesForTable(tableName, schemaName)) {
            const idxSchema = index.indexDef.schema ?? schemaName;
            if (excludedIndexNames && excludedIndexNames.has(`${idxSchema}.${index.indexDef.name}`)) {
                continue;
            }
            if (onlyIndexNames && !onlyIndexNames.has(index.indexDef.name)) {
                continue;
            }
            if (index.indexDef.unique) {
                // eslint-disable-next-line no-await-in-loop
                const conflictingPK = await index.findUniqueViolation(row, table, excludePK, options);
                if (conflictingPK !== null) {
                    return { violated: true, indexName: index.indexDef.name, conflictingPK };
                }
            }
        }
        return { violated: false, indexName: null, conflictingPK: null };
    }

    /**
     * Validate that old index entries exist as expected (OCC for indexes).
     * This detects concurrent modifications that may have changed the row
     * in a way that makes our index delete entries invalid.
     * @param {Array} row - Original row data we read
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {number} [readTs=Infinity] - Snapshot timestamp to inspect
     * @returns {Promise<{valid: boolean, indexName: string|null}>}
     */
    async validateOldIndexEntries(row, encodedPK, table, tableName, schemaName = table?.schema ?? 'public', readTs = Infinity) {
        const indexes = this.getIndexesForTable(tableName, schemaName);
        for (const index of indexes) {
            const indexKey = index.buildIndexKey(row, encodedPK, table);
            // eslint-disable-next-line no-await-in-loop -- Sequential validation required for OCC
            const existing = await index.lsm.getVersioned(indexKey, readTs);
            if (existing === null) {
                return { valid: false, indexName: index.indexDef.name };
            }
        }
        return { valid: true, indexName: null };
    }

    /**
     * Get an index by name.
     * @param {string} indexName - Index name (bare or schema-qualified)
     * @param {string} [schemaName='public'] - Schema name when indexName is unqualified
     * @returns {SecondaryIndex|undefined}
     */
    getIndex(indexName, schemaName = 'public') {
        const { qualifiedName: qualifiedIndexName } = resolveSchemaAndName(indexName, schemaName);
        return this.indexes.get(qualifiedIndexName);
    }

    /**
     * Get all registered indexes.
     * @returns {SecondaryIndex[]} Array of all indexes
     */
    getAllIndexes() {
        return Array.from(this.indexes.values());
    }

    /**
     * Find an index that can satisfy an equality condition on a single column.
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {string} columnName - Column in the equality condition
     * @param {string} [schemaName='public'] - Schema name when tableName is unqualified
     * @returns {SecondaryIndex|null} Matching index or null
     */
    findIndexForEquality(tableName, columnName, schemaName = 'public') {
        const { qualifiedName: qualifiedTableName } = resolveSchemaAndName(tableName, schemaName);
        const tableIndexNames = this.tableIndexes.get(qualifiedTableName);
        if (!tableIndexNames) return null;

        // Find index where the first indexed column matches
        for (const indexName of tableIndexNames) {
            const index = this.indexes.get(indexName);
            if (index && index.indexDef.columns[0] === columnName) {
                return index;
            }
        }
        return null;
    }

    /**
     * Perform an index scan and lookup rows from primary LSM.
     * Filters out tombstones (deleted rows) at the requested MVCC read timestamp.
     * @param {SecondaryIndex} index - Index to scan
     * @param {any} value - Value to match
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name (bare or schema-qualified)
     * @param {import('./LSMTree.js').LSMTree} primaryLsm - Primary data LSM
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp
     * @yields {Array} Rows matching the condition
     */
    async *lookupByIndex(index, value, table, tableName, primaryLsm, schemaName = table?.schema ?? 'public', readTs = Infinity) {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot lookup: IndexManager state is ${this.#state}`);
        }

        // Get column definitions for encoding
        const indexedColNames = index.indexDef.columns;
        const columnDefs = indexedColNames.map(colName => {
            const col = table.columns.find(c => c.name === colName);
            return col || { dataType: 'TEXT' };
        });

        // Scan index for entries matching the value
        for await (const entry of index.scanVersioned([value], [value], columnDefs, { readTs })) {
            // Extract PK from index key
            const encodedPK = index.extractPKFromKey(entry.key);

            // Lookup full row from primary LSM
            const rowKey = buildRowKey(tableName, encodedPK, schemaName);
            const rowData = await primaryLsm.getVersioned(rowKey, readTs);

            // Filter out deleted rows (tombstones return null)
            if (rowData !== null && rowData !== undefined) {
                yield rowData;
            }
        }
    }

    /**
     * Analyze a WHERE clause to find index-eligible conditions.
     * @param {Object} whereExpression - WHERE clause expression (AST node)
     * @param {Object} table - Table schema
     * @param {string} tableName - Table being queried (bare or schema-qualified)
     * @param {string} [schemaName] - Schema name (defaults to table.schema or 'public')
     * @returns {Object|null} { index, column, value } or null if not applicable
     */
    analyzeWhereForIndex(whereExpression, table, tableName, schemaName = table?.schema ?? 'public') {
        // Only handle simple equality for now: column = literal
        if (!whereExpression || whereExpression.type !== 'BINARY_EXPRESSION') return null;
        if (whereExpression.operator !== '=') return null;

        let columnName = null;
        let literalValue = null;

        if (this._isColumnRef(whereExpression.left) && this._isLiteral(whereExpression.right)) {
            columnName = this._extractColumnName(whereExpression.left);
            literalValue = this._extractLiteralValue(whereExpression.right);
        } else if (this._isLiteral(whereExpression.left) && this._isColumnRef(whereExpression.right)) {
            columnName = this._extractColumnName(whereExpression.right);
            literalValue = this._extractLiteralValue(whereExpression.left);
        } else {
            return null;
        }

        if (!columnName) return null;

        const index = this.findIndexForEquality(tableName, columnName, schemaName);
        if (!index) return null;

        return { index, column: columnName, value: literalValue };
    }

    _isColumnRef(node) {
        return node && (node.type === 'IDENTIFIER' || node.type === 'SCOPED_IDENTIFIER');
    }

    _isLiteral(node) {
        return node && (
            node.type === 'STRING_LITERAL' ||
            node.type === 'NUMERIC_LITERAL' ||
            node.type === 'BOOLEAN_LITERAL'
        );
    }

    _extractColumnName(node) {
        if (node.type === 'IDENTIFIER') {
            return node.value;
        }
        if (node.type === 'SCOPED_IDENTIFIER') {
            return node.attribute;
        }
        return null;
    }

    _extractLiteralValue(node) {
        if (node.type === 'STRING_LITERAL') {
            return node.value;
        }
        if (node.type === 'NUMERIC_LITERAL') {
            return node.value;
        }
        if (node.type === 'BOOLEAN_LITERAL') {
            return node.value;
        }
        return null;
    }

    /**
     * Close all indexes gracefully.
     * Uses Promise.allSettled for resilience - continues even if some fail.
     */
    async close() {
        if (this.#state === 'CLOSED') {
            return; // Idempotent
        }

        if (this.#state === 'CLOSING') {
            throw new Error('IndexManager close already in progress');
        }

        this.#state = 'CLOSING';

        try {
            await this._closeAllIndexes();
        } finally {
            this.indexes.clear();
            this.tableIndexes.clear();
            this.#state = 'CLOSED';
        }
    }

    /**
     * Internal helper to close all indexes with error resilience.
     * @private
     */
    async _closeAllIndexes() {
        const closePromises = [];
        for (const [name, index] of this.indexes) {
            closePromises.push(
                index.close().catch(err => {
                    console.error(`[IndexManager] Error closing index '${name}':`, err);
                })
            );
        }
        await Promise.allSettled(closePromises);
    }
}
