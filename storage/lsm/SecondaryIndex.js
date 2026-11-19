import { LSMTree } from './LSMTree.js';
import path from 'path';
import {
    Decimal,
    isDecimal,
    fromStorageValue,
    toStorageValue,
    parseDate,
    parseTime,
    parseTimestamp,
    parseTimestampTZ
} from '../../execution-engine/ValueUtils.js';

// ASCII ordering invariants for lexicographically sortable index keys:
// '!' (33) < '"' (34) < '#' (35) < '$' (36) < '%' (37) < '/' (47) < '0'-'9' (48-57) < ':' (58) < 'a'-'z' (97-122)
const NULL_TAG = '!';
const NON_NULL_MIN = '"';
const COL_SEP = '#';
const PK_SEP = '$';
const PK_SEP_NEXT = '%';
const DECIMAL_EXP_BIAS = 500000;
const DECIMAL_EXP_MAX = 999999;

/**
 * SecondaryIndex wraps an LSMTree for storing secondary index entries.
 *
 * Index Key Format: idx:{indexName}|{encodedCol1}#{encodedCol2}${encodedPK}
 *   - prefix: Fixed prefix for index identification
 *   - '#' (ASCII 35): Column separator, strictly less than '/' (47) and '0' (48) so shorter
 *     variable-length encodings (TEXT, NUMERIC, temporal) sort before longer ones
 *   - '$' (ASCII 36): PK separator, strictly less than '/' (47) and '0' (48) and absent from
 *     all encoded column values and primary keys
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
     * Supports partial prefixes (values.length <= columnDefs.length) for composite index range scans.
     * @param {Array} values - Values for leading indexed columns
     * @param {Array} columnDefs - Column definitions with dataType
     * @returns {string} Encoded key component
     */
    encodeIndexedValues(values, columnDefs) {
        if (values.length > columnDefs.length) {
            throw new Error(`Value count (${values.length}) exceeds column count (${columnDefs.length})`);
        }

        const parts = [];
        for (let i = 0; i < values.length; i++) {
            const value = values[i];
            const colDef = columnDefs[i];
            parts.push(this._encodeValue(value, colDef?.dataType || 'TEXT'));
        }
        return parts.join(COL_SEP);
    }

    /**
     * Encode an arbitrary-precision NUMERIC/DECIMAL value into an order-preserving string.
     * Canonicalizes scale and signed zero (-0 == 0, 20.00 == 20) so equality and UNIQUE checks
     * behave identically across decimal representations.
     * @param {Decimal|number|bigint|string} value - Numeric value to encode
     * @returns {string} Sortable decimal encoding prefixed with 'm'
     */
    _encodeDecimal(value) {
        const raw = typeof value === 'bigint' ? value.toString() : value;
        const dec = isDecimal(raw) ? raw : new Decimal(raw);
        if (!dec.isFinite()) {
            throw new Error(`Cannot encode non-finite NUMERIC value: ${value}`);
        }
        // Check zero before sign because Decimal('-0').isNeg() is true
        if (dec.isZero()) {
            return 'm1';
        }

        const exp = dec.e;
        const biased = exp + DECIMAL_EXP_BIAS;
        if (biased < 0 || biased > DECIMAL_EXP_MAX) {
            throw new Error(`NUMERIC exponent out of indexable range: ${exp}`);
        }

        const [mantissaPart] = dec.abs().toExponential().split('e');
        const digits = mantissaPart.replace('.', '').replace(/0+$/, '');

        if (dec.isNeg()) {
            const invExp = String(DECIMAL_EXP_MAX - biased).padStart(6, '0');
            let compDigits = '';
            for (let i = 0; i < digits.length; i++) {
                compDigits += String(9 - (digits.charCodeAt(i) - 48));
            }
            // ':' (ASCII 58) > '9' (57) ensures shorter negative mantissas sort greater (e.g. -1.2 > -1.23)
            return `m0${invExp}${compDigits}:`;
        }

        const expStr = String(biased).padStart(6, '0');
        // '/' (ASCII 47) < '0' (48) ensures shorter positive mantissas sort smaller (e.g. 1.2 < 1.23)
        return `m2${expStr}${digits}/`;
    }

    /**
     * Encode a single value for index key storage.
     * Produces lexicographically-sortable output for all supported types.
     * @param {any} value - Value to encode
     * @param {string} dataType - SQL data type
     * @returns {string} Encoded value
     */
    _encodeValue(value, dataType) {
        const val = fromStorageValue(value);
        if (val === null || val === undefined) {
            // '!' (ASCII 33) sorts strictly before every non-null type tag ('b'..'t')
            return NULL_TAG;
        }

        const normalizedType = dataType.toUpperCase();

        switch (normalizedType) {
            case 'SMALLINT': {
                const buf = Buffer.alloc(2);
                const unsigned = (Number(val) & 0xFFFF) ^ 0x8000;
                buf.writeUInt16BE(unsigned);
                return 'h' + buf.toString('hex');
            }
            case 'INTEGER':
            case 'INT': {
                const buf = Buffer.alloc(4);
                const unsigned = (Number(val) >>> 0) ^ 0x80000000;
                buf.writeUInt32BE(unsigned >>> 0);
                return 'l' + buf.toString('hex');
            }
            case 'BIGINT': {
                const buf = Buffer.alloc(8);
                const bigVal = typeof val === 'bigint' ? val : BigInt(val);
                const unsigned = BigInt.asUintN(64, bigVal) ^ 0x8000000000000000n;
                buf.writeBigUInt64BE(unsigned);
                return 'q' + buf.toString('hex');
            }
            case 'NUMERIC':
            case 'DECIMAL': {
                return this._encodeDecimal(val);
            }
            case 'REAL': {
                const buf = Buffer.alloc(4);
                let num = Math.fround(Number(val));
                // Canonicalize -0.0 to +0.0 so both hash/sort identically
                if (Object.is(num, -0) || num === 0) num = 0;
                buf.writeFloatBE(num);
                let bits = buf.readUInt32BE();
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
                const buf = Buffer.alloc(8);
                let num = Number(val);
                if (Object.is(num, -0) || num === 0) num = 0;
                buf.writeDoubleBE(num);
                let bits = buf.readBigUInt64BE();
                if (bits & 0x8000000000000000n) {
                    bits = ~bits & 0xFFFFFFFFFFFFFFFFn;
                } else {
                    bits = bits ^ 0x8000000000000000n;
                }
                buf.writeBigUInt64BE(bits);
                return 'd' + buf.toString('hex');
            }
            case 'BOOLEAN': {
                return 'b' + (val ? '1' : '0');
            }
            case 'DATE':
            case 'TIMESTAMP':
            case 'TIMESTAMPTZ':
            case 'TIME': {
                let str;
                if (typeof val === 'string') {
                    try {
                        if (normalizedType === 'DATE') str = parseDate(val).toString();
                        else if (normalizedType === 'TIME') str = parseTime(val).toString();
                        else if (normalizedType === 'TIMESTAMP') str = parseTimestamp(val).toString();
                        else str = parseTimestampTZ(val).toString();
                    } catch {
                        str = val;
                    }
                } else {
                    str = String(val);
                }
                const bytes = Buffer.from(str, 'utf8');
                return 't' + bytes.toString('hex');
            }
            default: {
                const bytes = Buffer.from(String(val), 'utf8');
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
        return `idx:${this.indexDef.name}|${encodedIndexCols}${PK_SEP}${encodedPK}`;
    }

    /**
     * Builds the index value (for covering indexes).
     * @param {Array} row - Full row data
     * @param {Object} table - Table schema
     * @returns {Object|null} Value to store, or null if no INCLUDE columns
     */
    buildIndexValue(row, table) {
        if (!this.indexDef.includeColumns || this.indexDef.includeColumns.length === 0) {
            return {};
        }

        const result = {};
        for (const colName of this.indexDef.includeColumns) {
            const colIdx = table.columns.findIndex(c => c.name === colName);
            if (colIdx >= 0) {
                result[colName] = toStorageValue(row[colIdx]);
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
     * Scan index entries matching an exact or range bound on a prefix of indexed column values.
     * Supports asymmetric composite prefix bounds (e.g. a = 1 AND b > 5) and strict/inclusive
     * endpoints with optional leading-NULL skipping on range columns.
     * @param {Array} startValues - Lower bound values for leading indexed columns (empty = unbounded)
     * @param {Array} endValues - Upper bound values for leading indexed columns (empty = unbounded)
     * @param {Array} columnDefs - Column definitions for encoding
     * @param {Object} [options] - Scan options
     * @param {boolean} [options.startInclusive=true] - Include startValues (>=) vs exclude (>)
     * @param {boolean} [options.endInclusive=true] - Include endValues (<=) vs exclude (<)
     * @param {boolean} [options.excludeNulls=false] - Skip NULL entries on the unbounded range column
     * @param {Array} [options.startColumnDefs] - Optional column definitions for startValues
     * @param {Array} [options.endColumnDefs] - Optional column definitions for endValues
     * @yields {Object} Index entries with key and value
     */
    async *scan(startValues, endValues, columnDefs, options = {}) {
        if (this.#state !== 'OPEN') {
            throw new Error('Cannot scan: index is not open');
        }

        const {
            startInclusive = true,
            endInclusive = true,
            excludeNulls = false,
            startColumnDefs = null,
            endColumnDefs = null
        } = options;

        const prefix = `idx:${this.indexDef.name}|`;
        const totalCols = this.indexDef.columns.length;
        const hasStart = Array.isArray(startValues) && startValues.length > 0;
        const hasEnd = Array.isArray(endValues) && endValues.length > 0;

        // Immediately after k encoded columns in a stored key lies '#' (if k < totalCols) or '$' (if k == totalCols).
        // Stepping the separator by +1 ('$' or '%') stays strictly below '/' (47) and '0' (48),
        // cleanly separating exact values from longer prefixes without false matches.
        const sepFor = (count) => (count < totalCols ? COL_SEP : PK_SEP);
        const sepNextFor = (count) => (count < totalCols ? PK_SEP : PK_SEP_NEXT);

        let startKey;
        if (hasStart) {
            const sDefs = startColumnDefs || columnDefs.slice(0, startValues.length);
            const startEncoded = this.encodeIndexedValues(startValues, sDefs);
            const suffix = startInclusive ? sepFor(startValues.length) : sepNextFor(startValues.length);
            const nullSkip = (excludeNulls && startInclusive && startValues.length < totalCols) ? NON_NULL_MIN : '';
            startKey = prefix + startEncoded + suffix + nullSkip;
        } else {
            startKey = excludeNulls ? prefix + NON_NULL_MIN : prefix;
        }

        let endKey;
        if (hasEnd) {
            const eDefs = endColumnDefs || columnDefs.slice(0, endValues.length);
            const endEncoded = this.encodeIndexedValues(endValues, eDefs);
            const suffix = endInclusive ? sepNextFor(endValues.length) : sepFor(endValues.length);
            endKey = prefix + endEncoded + suffix;
        } else {
            endKey = prefix + '\xFF';
        }

        if (startKey >= endKey) {
            return;
        }

        yield* this.lsm.scan(startKey, endKey);
    }

    /**
     * Extract the encoded primary key from an index key.
     * @param {string} indexKey - Full index key
     * @returns {string} Encoded primary key portion
     */
    extractPKFromKey(indexKey) {
        const sepIndex = indexKey.lastIndexOf(PK_SEP);
        if (sepIndex === -1) {
            throw new Error(`Invalid index key format: ${indexKey}`);
        }
        return indexKey.substring(sepIndex + 1);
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
        const startKey = `idx:${this.indexDef.name}|${encodedCols}${PK_SEP}`;
        const endKey = `idx:${this.indexDef.name}|${encodedCols}${PK_SEP_NEXT}`;

        for await (const entry of this.lsm.scan(startKey, endKey)) {
            if (excludePK) {
                const entryPK = this.extractPKFromKey(entry.key);
                if (entryPK === excludePK) {
                    continue;
                }
            }
            return true;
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
