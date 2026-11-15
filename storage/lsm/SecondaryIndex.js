import { LSMTree } from './LSMTree.js';
import path from 'path';

/**
 * SecondaryIndex wraps an LSMTree for storing secondary index entries.
 * 
 * Index Key Format: idx:{indexName}|{encodedIndexedCols}|{encodedPK}
 *   - prefix: Fixed prefix for index identification
 *   - | separator: Chosen because it's not in hex encoding output
 *   - encodedIndexedCols: Order-preserving encoding of indexed column values
 *   - encodedPK: Primary key uniquifier (prevents collisions for non-unique indexes)
 * 
 * Index Value: For covering indexes, stores INCLUDE column values. Otherwise empty.
 * 
 * State Machine: CLOSED → OPEN → CLOSED
 */
export class SecondaryIndex {
    /** @type {'CLOSED' | 'OPEN'} */
    #state = 'CLOSED';

    /**
     * @param {string} baseDir - Base data directory
     * @param {Object} indexDef - Index definition from schema
     * @param {string} indexDef.name - Index name
     * @param {string} indexDef.tableName - Table this index belongs to
     * @param {string[]} indexDef.columns - Indexed columns (search key)
     * @param {string[]} indexDef.includeColumns - Covering columns (payload only)
     * @param {boolean} indexDef.unique - Whether this is a unique index
     * @param {string} [indexDef.schema='public'] - Schema name
     */
    constructor(baseDir, indexDef) {
        this.indexDef = indexDef;
        const schemaName = indexDef.schema ?? 'public';
        this.directory = path.join(baseDir, 'indexes', `${schemaName}.${indexDef.name}`);
        this.lsm = new LSMTree(this.directory);
    }

    get state() {
        return this.#state;
    }

    async open() {
        if (this.#state === 'OPEN') {
            return; // Idempotent
        }
        await this.lsm.open();
        this.#state = 'OPEN';
    }

    async close() {
        if (this.#state === 'CLOSED') {
            return; // Idempotent
        }
        await this.lsm.close();
        this.#state = 'CLOSED';
    }

    /**
     * Encodes indexed column values for lexicographic ordering.
     * Uses type-prefixed encoding for correct sort semantics.
     * @param {Array} values - Values for indexed columns
     * @param {Array} columnDefs - Column definitions with dataType
     * @returns {string} Encoded key component
     */
    encodeIndexedValues(values, columnDefs) {
        if (values.length !== columnDefs.length) {
            throw new Error(`Value count (${values.length}) doesn't match column count (${columnDefs.length})`);
        }

        const parts = [];
        for (let i = 0; i < values.length; i++) {
            const value = values[i];
            const colDef = columnDefs[i];
            parts.push(this._encodeValue(value, colDef?.dataType || 'TEXT'));
        }
        // Use ~ as separator within encoded values (safe because hex encoding doesn't produce it)
        return parts.join('~');
    }

    /**
     * Encode a single value for index key storage.
     * Produces lexicographically-sortable output for all supported types.
     * @param {any} value - Value to encode
     * @param {string} dataType - SQL data type
     * @returns {string} Encoded value
     */
    _encodeValue(value, dataType) {
        if (value === null || value === undefined) {
            return 'n'; // NULL sorts first
        }

        const normalizedType = dataType.toUpperCase();

        switch (normalizedType) {
            case 'SMALLINT': {
                const buf = Buffer.alloc(2);
                const unsigned = (Number(value) & 0xFFFF) ^ 0x8000;
                buf.writeUInt16BE(unsigned);
                return 'h' + buf.toString('hex');
            }
            case 'INTEGER':
            case 'INT': {
                const buf = Buffer.alloc(4);
                const unsigned = (Number(value) >>> 0) ^ 0x80000000;
                buf.writeUInt32BE(unsigned >>> 0);
                return 'l' + buf.toString('hex');
            }
            case 'BIGINT': {
                const buf = Buffer.alloc(8);
                const bigVal = typeof value === 'bigint' ? value : BigInt(value);
                const unsigned = BigInt.asUintN(64, bigVal) ^ 0x8000000000000000n;
                buf.writeBigUInt64BE(unsigned);
                return 'q' + buf.toString('hex');
            }
            case 'REAL': {
                // IEEE 754 single-precision float encoding for lexicographic order
                const buf = Buffer.alloc(4);
                buf.writeFloatBE(Number(value));
                let bits = buf.readUInt32BE();
                // Flip sign bit, and if negative, flip all bits
                if (bits & 0x80000000) {
                    bits = ~bits >>> 0;
                } else {
                    bits = (bits ^ 0x80000000) >>> 0;
                }
                buf.writeUInt32BE(bits);
                return 'f' + buf.toString('hex');
            }
            case 'DOUBLE PRECISION':
            case 'DOUBLE':
            case 'FLOAT': {
                // IEEE 754 double-precision float encoding for lexicographic order
                const buf = Buffer.alloc(8);
                buf.writeDoubleBE(Number(value));
                let bits = buf.readBigUInt64BE();
                // Flip sign bit, and if negative, flip all bits
                if (bits & 0x8000000000000000n) {
                    bits = ~bits & 0xFFFFFFFFFFFFFFFFn;
                } else {
                    bits = bits ^ 0x8000000000000000n;
                }
                buf.writeBigUInt64BE(bits);
                return 'd' + buf.toString('hex');
            }
            case 'BOOLEAN': {
                return 'b' + (value ? '1' : '0');
            }
            case 'DATE':
            case 'TIMESTAMP':
            case 'TIMESTAMPTZ':
            case 'TIME': {
                // Temporal types: store as sortable string (ISO format is already sortable)
                const str = String(value);
                const bytes = Buffer.from(str, 'utf8');
                return 't' + bytes.toString('hex');
            }
            default: {
                // String types: hex-encode for safe key storage
                const bytes = Buffer.from(String(value), 'utf8');
                return 's' + bytes.toString('hex');
            }
        }
    }

    /**
     * Builds the full index key for a row.
     * @param {Array} row - Full row data
     * @param {string} encodedPK - Already-encoded primary key
     * @param {Object} table - Table schema with columns
     * @returns {string} Full index key
     */
    buildIndexKey(row, encodedPK, table) {
        const indexedValues = this.indexDef.columns.map(colName => {
            const colIdx = table.columns.findIndex(c => c.name === colName);
            return colIdx >= 0 ? row[colIdx] : null;
        });

        const columnDefs = this.indexDef.columns.map(colName => {
            return table.columns.find(c => c.name === colName);
        });

        const encodedIndexCols = this.encodeIndexedValues(indexedValues, columnDefs);
        // Use | as separator - safe because hex encoding and ~ don't produce it
        return `idx:${this.indexDef.name}|${encodedIndexCols}|${encodedPK}`;
    }

    /**
     * Builds the index value (for covering indexes).
     * @param {Array} row - Full row data
     * @param {Object} table - Table schema
     * @returns {Object|null} Value to store, or null if no INCLUDE columns
     */
    buildIndexValue(row, table) {
        if (!this.indexDef.includeColumns || this.indexDef.includeColumns.length === 0) {
            return {}; // Empty object for non-covering indexes
        }

        const result = {};
        for (const colName of this.indexDef.includeColumns) {
            const colIdx = table.columns.findIndex(c => c.name === colName);
            if (colIdx >= 0) {
                result[colName] = row[colIdx];
            }
        }
        return result;
    }

    /**
     * Generates batch entries for inserting a row into this index.
     * @param {Array} row - Full row data
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @returns {Object} Batch entry { type: 'put', key, value }
     */
    buildInsertEntry(row, encodedPK, table) {
        const key = this.buildIndexKey(row, encodedPK, table);
        const value = this.buildIndexValue(row, table);
        return { type: 'put', key, value };
    }

    /**
     * Generates batch entries for deleting a row from this index.
     * @param {Array} row - Row being deleted
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @returns {Object} Batch entry { type: 'del', key }
     */
    buildDeleteEntry(row, encodedPK, table) {
        const key = this.buildIndexKey(row, encodedPK, table);
        return { type: 'del', key };
    }

    /**
     * Generates batch entries for updating a row in this index.
     * This is a delete of the old entry + insert of the new entry.
     * @param {Array} oldRow - Old row data
     * @param {Array} newRow - New row data
     * @param {string} oldEncodedPK - Encoded old primary key
     * @param {string} newEncodedPK - Encoded new primary key
     * @param {Object} table - Table schema
     * @returns {Object[]} Array of batch entries
     */
    buildUpdateEntries(oldRow, newRow, oldEncodedPK, newEncodedPK, table) {
        const entries = [];
        entries.push(this.buildDeleteEntry(oldRow, oldEncodedPK, table));
        entries.push(this.buildInsertEntry(newRow, newEncodedPK, table));
        return entries;
    }

    /**
     * Check if this index can fully serve a query.
     * @param {string[]} requestedColumns - Columns needed by the query
     * @returns {boolean} True if all requested columns are covered
     */
    canServeIndexOnly(requestedColumns) {
        const covered = new Set([
            ...this.indexDef.columns,
            ...(this.indexDef.includeColumns || [])
        ]);
        return requestedColumns.every(c => covered.has(c));
    }

    /**
     * Scan index entries matching a prefix of indexed column values.
     * For exact-match scans, includes the delimiter to prevent matching prefix values.
     * @param {Array} startValues - Start values for indexed columns (partial OK)
     * @param {Array} endValues - End values for indexed columns (partial OK)
     * @param {Array} columnDefs - Column definitions for encoding
     * @param {Object} [options] - Scan options
     * @param {boolean} [options.exactMatch=true] - If true, only match exact values (not prefixes)
     * @yields {Object} Index entries with key and value
     */
    async *scan(startValues, endValues, columnDefs, options = {}) {
        if (this.#state !== 'OPEN') {
            throw new Error('Cannot scan: index is not open');
        }

        const { exactMatch = true } = options;

        const startEncoded = startValues && startValues.length > 0
            ? this.encodeIndexedValues(startValues, columnDefs)
            : '';
        const endEncoded = endValues && endValues.length > 0
            ? this.encodeIndexedValues(endValues, columnDefs)
            : '\xFF'; // High byte, sorts after all valid encoded values

        const prefix = `idx:${this.indexDef.name}|`;

        let startKey, endKey;
        if (exactMatch) {
            // If we matched all index columns, the encoded value is immediately followed by '|'
            // If we matched a partial prefix of the index, the next character MUST be '~'
            // This precise delimiter prevents prefix-matching (e.g. 'y' matching 'yellow')
            const isPartial = startValues && startValues.length > 0 && startValues.length < this.indexDef.columns.length;
            const startSuffix = isPartial ? '~' : '|';
            const endSuffix = isPartial ? '~\xFF' : '|\xFF';

            startKey = prefix + startEncoded + startSuffix;
            endKey = prefix + endEncoded + endSuffix;
        } else {
            // Prefix scan: match any key that starts with the encoded value
            // Used for LIKE 'value%' queries
            startKey = prefix + startEncoded;
            endKey = prefix + endEncoded + '\xFF';
        }

        yield* this.lsm.scan(startKey, endKey);
    }

    /**
     * Extract the encoded primary key from an index key.
     * @param {string} indexKey - Full index key
     * @returns {string} Encoded primary key portion
     */
    extractPKFromKey(indexKey) {
        // Format: idx:{name}|{encodedCols}|{encodedPK}
        // Split on | and take the last part
        const pipeIndex = indexKey.lastIndexOf('|');
        if (pipeIndex === -1) {
            throw new Error(`Invalid index key format: ${indexKey}`);
        }
        return indexKey.substring(pipeIndex + 1);
    }

    /**
     * Check for unique constraint violation.
     * For unique indexes, checks if any entry exists with the same indexed values.
     * @param {Array} row - Row to check
     * @param {Object} table - Table schema
     * @param {string} excludePK - PK to exclude (for UPDATE scenarios)
     * @returns {Promise<boolean>} True if violation exists
     */
    async hasUniqueViolation(row, table, excludePK = null) {
        if (!this.indexDef.unique) {
            return false;
        }

        if (this.#state !== 'OPEN') {
            throw new Error('Cannot check unique constraint: index is not open');
        }

        const indexedValues = this.indexDef.columns.map(colName => {
            const colIdx = table.columns.findIndex(c => c.name === colName);
            return colIdx >= 0 ? row[colIdx] : null;
        });

        // If any indexed value is NULL, unique constraint doesn't apply (SQL semantics)
        if (indexedValues.some(v => v === null || v === undefined)) {
            return false;
        }

        const columnDefs = this.indexDef.columns.map(colName => {
            return table.columns.find(c => c.name === colName);
        });

        const encodedCols = this.encodeIndexedValues(indexedValues, columnDefs);
        const prefix = `idx:${this.indexDef.name}|${encodedCols}|`;

        for await (const entry of this.lsm.scan(prefix, prefix + '\xFF')) {
            if (excludePK) {
                const entryPK = this.extractPKFromKey(entry.key);
                if (entryPK === excludePK) {
                    continue; // Skip the row being updated
                }
            }
            return true; // Found a conflicting entry
        }

        return false;
    }

    /**
     * Flush the index LSM to disk.
     */
    async flush() {
        if (this.#state !== 'OPEN') {
            return;
        }
        await this.lsm.flush();
    }
}
