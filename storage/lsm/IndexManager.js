import { SecondaryIndex } from './SecondaryIndex.js';
import { mkdir, rm } from 'node:fs/promises';
import path from 'path';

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
     */
    constructor(dataDir) {
        this.dataDir = dataDir;
        this.indexesDir = path.join(dataDir, 'indexes');
        this.indexes = new Map();       // indexName -> SecondaryIndex
        this.tableIndexes = new Map();  // tableName -> Set<indexName>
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
            // Create indexes directory if needed
            await mkdir(this.indexesDir, { recursive: true });

            // Load indexes from table schemas
            for (const [tableName, tableSchema] of tables) {
                if (tableSchema.indexes && tableSchema.indexes.length > 0) {
                    for (const indexDef of tableSchema.indexes) {
                        // eslint-disable-next-line no-await-in-loop
                        await this.loadIndex({ ...indexDef, tableName });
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
        const index = new SecondaryIndex(this.dataDir, indexDef);
        await index.open();

        this.indexes.set(indexDef.name, index);

        if (!this.tableIndexes.has(indexDef.tableName)) {
            this.tableIndexes.set(indexDef.tableName, new Set());
        }
        this.tableIndexes.get(indexDef.tableName).add(indexDef.name);
    }

    /**
     * Create a new index, backfilling from existing data.
     * Uses a single-pass scan with in-memory dedup for better performance.
     * @param {Object} indexDef - Index definition from AST
     * @param {Object} table - Table schema
     * @param {Object} lsm - Primary LSMTree for scanning existing rows
     * @returns {Promise<SecondaryIndex>} The created index
     */
    async createIndex(indexDef, table, lsm) {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot create index: IndexManager state is ${this.#state}`);
        }

        // Validate columns exist
        for (const colName of indexDef.columns) {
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

        // Check for duplicate index name
        if (this.indexes.has(indexDef.name)) {
            throw new Error(`Index ${indexDef.name} already exists`);
        }

        const index = new SecondaryIndex(this.dataDir, indexDef);
        await index.open();

        try {
            // For unique indexes, track seen values in memory during backfill
            // This is O(n) instead of O(n²) for the duplicate check
            const seenValues = indexDef.unique ? new Set() : null;

            const BATCH_SIZE = 1000;
            let batch = [];

            for await (const entry of lsm.scan(`row:${indexDef.tableName}:`, `row:${indexDef.tableName}:~`)) {
                const row = entry.value;

                // Extract encoded PK from storage key
                const keyParts = entry.key.split(':');
                const encodedPK = keyParts.slice(2).join(':');

                // Check unique constraint during backfill (O(1) with Set)
                if (indexDef.unique) {
                    const indexedValues = indexDef.columns.map(colName => {
                        const colIdx = table.columns.findIndex(c => c.name === colName);
                        return colIdx >= 0 ? row[colIdx] : null;
                    });

                    // Skip NULL values for unique check (SQL semantics)
                    const hasNull = indexedValues.some(v => v === null || v === undefined);
                    if (!hasNull) {
                        const valueKey = JSON.stringify(indexedValues);
                        if (seenValues.has(valueKey)) {
                            throw new Error(`Cannot create unique index: duplicate values found`);
                        }
                        seenValues.add(valueKey);
                    }
                }

                const indexEntry = index.buildInsertEntry(row, encodedPK, table);
                batch.push(indexEntry);

                if (batch.length >= BATCH_SIZE) {
                    await index.lsm.batch(batch);
                    batch = [];
                }
            }

            if (batch.length > 0) {
                await index.lsm.batch(batch);
            }

            // Register index
            this.indexes.set(indexDef.name, index);
            if (!this.tableIndexes.has(indexDef.tableName)) {
                this.tableIndexes.set(indexDef.tableName, new Set());
            }
            this.tableIndexes.get(indexDef.tableName).add(indexDef.name);

            return index;
        } catch (err) {
            // Cleanup on failure
            await index.close();
            await rm(index.directory, { recursive: true, force: true });
            throw err;
        }
    }

    /**
     * Drop an index.
     * @param {string} indexName - Name of index to drop
     * @param {boolean} ifExists - Don't error if index doesn't exist
     */
    async dropIndex(indexName, ifExists = false) {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot drop index: IndexManager state is ${this.#state}`);
        }

        const index = this.indexes.get(indexName);
        if (!index) {
            if (ifExists) {
                return;
            }
            throw new Error(`Index ${indexName} does not exist`);
        }

        await index.close();

        // Remove from disk
        await rm(index.directory, { recursive: true, force: true });

        // Unregister
        this.indexes.delete(indexName);
        const tableName = index.indexDef.tableName;
        if (this.tableIndexes.has(tableName)) {
            this.tableIndexes.get(tableName).delete(indexName);
        }
    }

    /**
     * Clean up orphaned index files (from incomplete CREATE).
     * @param {string} indexName - Name of orphaned index
     */
    async cleanupOrphanedIndex(indexName) {
        // If index is loaded, drop it normally
        if (this.indexes.has(indexName)) {
            await this.dropIndex(indexName, true);
            return;
        }

        // Otherwise just delete the directory
        const indexDir = path.join(this.indexesDir, indexName);
        await rm(indexDir, { recursive: true, force: true });
    }

    /**
     * Get all indexes for a table.
     * @param {string} tableName - Table name
     * @returns {SecondaryIndex[]} Array of indexes
     */
    getIndexesForTable(tableName) {
        const indexNames = this.tableIndexes.get(tableName);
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
     * @param {string} tableName - Table name
     * @returns {Object[]} Batch entries for all indexes (flat array)
     */
    buildInsertEntries(row, encodedPK, table, tableName) {
        const entries = [];
        for (const index of this.getIndexesForTable(tableName)) {
            entries.push(index.buildInsertEntry(row, encodedPK, table));
        }
        return entries;
    }

    /**
     * Build batch entries for index maintenance on INSERT, grouped by index.
     * @param {Array} row - Row being inserted
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name
     * @returns {Map<string, Object[]>} Map of index name to entries
     */
    buildInsertEntriesGrouped(row, encodedPK, table, tableName) {
        const grouped = new Map();
        for (const index of this.getIndexesForTable(tableName)) {
            const entry = index.buildInsertEntry(row, encodedPK, table);
            const key = `idx:${index.indexDef.name}`;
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
     * @param {string} tableName - Table name
     * @returns {Object[]} Batch entries for all indexes (flat array)
     */
    buildDeleteEntries(row, encodedPK, table, tableName) {
        const entries = [];
        for (const index of this.getIndexesForTable(tableName)) {
            entries.push(index.buildDeleteEntry(row, encodedPK, table));
        }
        return entries;
    }

    /**
     * Build batch entries for index maintenance on DELETE, grouped by index.
     * @param {Array} row - Row being deleted
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name
     * @returns {Map<string, Object[]>} Map of index name to entries
     */
    buildDeleteEntriesGrouped(row, encodedPK, table, tableName) {
        const grouped = new Map();
        for (const index of this.getIndexesForTable(tableName)) {
            const entry = index.buildDeleteEntry(row, encodedPK, table);
            const key = `idx:${index.indexDef.name}`;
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
     * @param {string} tableName - Table name
     * @returns {Object[]} Batch entries for all indexes (flat array)
     */
    buildUpdateEntries(oldRow, newRow, oldEncodedPK, newEncodedPK, table, tableName) {
        const entries = [];
        for (const index of this.getIndexesForTable(tableName)) {
            entries.push(...index.buildUpdateEntries(oldRow, newRow, oldEncodedPK, newEncodedPK, table));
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
     * @param {string} tableName - Table name
     * @returns {Map<string, Object[]>} Map of index name to entries
     */
    buildUpdateEntriesGrouped(oldRow, newRow, oldEncodedPK, newEncodedPK, table, tableName) {
        const grouped = new Map();
        for (const index of this.getIndexesForTable(tableName)) {
            const entries = index.buildUpdateEntries(oldRow, newRow, oldEncodedPK, newEncodedPK, table);
            const key = `idx:${index.indexDef.name}`;
            if (!grouped.has(key)) grouped.set(key, []);
            grouped.get(key).push(...entries);
        }
        return grouped;
    }

    /**
     * Check unique constraints on all unique indexes for a table.
     * @param {Array} row - Row to check
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name
     * @param {string} excludePK - PK to exclude (for UPDATE)
     * @returns {Promise<{violated: boolean, indexName: string|null}>}
     */
    async checkUniqueConstraints(row, table, tableName, excludePK = null) {
        for (const index of this.getIndexesForTable(tableName)) {
            if (index.indexDef.unique) {
                // eslint-disable-next-line no-await-in-loop
                const hasViolation = await index.hasUniqueViolation(row, table, excludePK);
                if (hasViolation) {
                    return { violated: true, indexName: index.indexDef.name };
                }
            }
        }
        return { violated: false, indexName: null };
    }

    /**
     * Validate that old index entries exist as expected (OCC for indexes).
     * This detects concurrent modifications that may have changed the row
     * in a way that makes our index delete entries invalid.
     * @param {Array} row - Original row data we read
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name
     * @returns {Promise<{valid: boolean, indexName: string|null}>}
     */
    async validateOldIndexEntries(row, encodedPK, table, tableName) {
        const indexes = this.getIndexesForTable(tableName);
        for (const index of indexes) {
            const indexKey = index.buildInsertEntry(row, encodedPK, table).key;
            // eslint-disable-next-line no-await-in-loop -- Sequential validation required for OCC
            const existing = await index.lsm.get(indexKey);
            if (existing === null) {
                return { valid: false, indexName: index.indexDef.name };
            }
        }
        return { valid: true, indexName: null };
    }

    /**
     * Get an index by name.
     * @param {string} indexName - Index name
     * @returns {SecondaryIndex|undefined}
     */
    getIndex(indexName) {
        return this.indexes.get(indexName);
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
     * @param {string} tableName - Table name
     * @param {string} columnName - Column in the equality condition
     * @returns {SecondaryIndex|null} Matching index or null
     */
    findIndexForEquality(tableName, columnName) {
        const tableIndexNames = this.tableIndexes.get(tableName);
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
     * Filters out tombstones (deleted rows).
     * @param {SecondaryIndex} index - Index to scan
     * @param {any} value - Value to match
     * @param {Object} table - Table schema
     * @param {string} tableName - Table name
     * @param {import('./LSMTree.js').LSMTree} primaryLsm - Primary data LSM
     * @yields {Array} Rows matching the condition
     */
    async *lookupByIndex(index, value, table, tableName, primaryLsm) {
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
        for await (const entry of index.scan([value], [value], columnDefs)) {
            // Extract PK from index key
            const encodedPK = index.extractPKFromKey(entry.key);

            // Lookup full row from primary LSM
            const rowKey = `row:${tableName}:${encodedPK}`;
            const rowData = await primaryLsm.get(rowKey);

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
     * @param {string} tableName - Table being queried
     * @returns {Object|null} { index, column, value } or null if not applicable
     */
    analyzeWhereForIndex(whereExpression, table, tableName) {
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

        const index = this.findIndexForEquality(tableName, columnName);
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
