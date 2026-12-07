import { LSMTree } from './LSMTree.js';
import { defaultRealEnv } from '../../utils/env/index.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from './mvccUtils.js';
import {
    INDEX_NULL_FIRST_TAG,
    INDEX_NON_NULL_MIN,
    INDEX_COL_SEP,
    INDEX_PK_SEP,
    INDEX_PK_SEP_NEXT,
    INDEX_NULL_LAST_TAG,
    invertEncodedIndexValue,
    uninvertEncodedIndexValue
} from './keyUtils.js';
import { getIndexColumnOption } from '../../catalog/IndexDescriptor.js';
import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import path from 'path';
import {
    Decimal,
    isDecimal,
    fromStorageValue,
    toStorageValue,
    encodeTemporalKeyString,
    parseDate,
    parseUuid,
    parseBytea,
    parseJson,
    parseJsonb,
    JsonbValue,
    UuidValue,
    ByteaValue,
    COMPOSITE_PK_SEP,
    isArrayTypeName,
    getArrayBaseType,
    isArrayValue,
    parseArrayLiteral,
    serializeKeyValue,
    isEnumValue
} from '../../execution-engine/ValueUtils.js';

// ASCII ordering invariants for lexicographically sortable index keys:
// '!' (33) < '"' (34) < '#' (35) < '$' (36) < '%' (37) < '/' (47) < '0'-'9' (48-57) < ':' (58) < 'a'-'z' (97-122) < '}' (125) < '~' (126)
const NULL_TAG = INDEX_NULL_FIRST_TAG;
const NON_NULL_MIN = INDEX_NON_NULL_MIN;
const COL_SEP = INDEX_COL_SEP;
const PK_SEP = INDEX_PK_SEP;
const PK_SEP_NEXT = INDEX_PK_SEP_NEXT;
const NULL_LAST_TAG = INDEX_NULL_LAST_TAG;
const DECIMAL_EXP_BIAS = 500000;
const DECIMAL_EXP_MAX = 999999;

const LOSSLESS_KEY_DECODE_TYPES = new Set([
    'SMALLINT', 'INTEGER', 'INT', 'BIGINT',
    'NUMERIC', 'DECIMAL',
    'REAL', 'FLOAT4',
    'DOUBLE PRECISION', 'DOUBLE', 'FLOAT', 'FLOAT8',
    'BOOLEAN', 'BOOL',
    'TEXT', 'VARCHAR', 'CHAR', 'CHARACTER', 'CHARACTER VARYING',
    'UUID', 'BYTEA', 'DATE'
]);

/**
 * Checks whether values of `dataType` can be losslessly reconstructed directly from
 * their encoded secondary-index or primary-key string representation for Index-Only Scans.
 *
 * @param {string|null|undefined} dataType
 * @returns {boolean}
 */
export function isKeyTypeLosslesslyDecodable(dataType) {
    if (!dataType) return false;
    return LOSSLESS_KEY_DECODE_TYPES.has(String(dataType).toUpperCase());
}

/**
 * Decodes a single order-preserving encoded index/PK component back into its runtime SQL value.
 *
 * @param {string} encoded - Encoded component string (e.g. `'l80000001'`, `'s6162'`, `'!'`)
 * @param {string} dataType - Column SQL data type
 * @returns {*} Decoded runtime value
 */
export function decodeEncodedKeyValue(encoded, dataType) {
    if (encoded === NULL_TAG || encoded === NULL_LAST_TAG) {
        return null;
    }
    const normalizedType = String(dataType || 'TEXT').toUpperCase();
    const tag = encoded[0];
    const payload = encoded.slice(1);

    switch (normalizedType) {
        case 'SMALLINT': {
            if (tag !== 'h') throw new Error(`Invalid SMALLINT key encoding: ${encoded}`);
            const buf = Buffer.from(payload, 'hex');
            const unsigned = buf.readUInt16BE(0) ^ 0x8000;
            return (unsigned << 16) >> 16;
        }
        case 'INTEGER':
        case 'INT': {
            if (tag !== 'l') throw new Error(`Invalid INTEGER key encoding: ${encoded}`);
            const buf = Buffer.from(payload, 'hex');
            return (buf.readUInt32BE(0) ^ 0x80000000) | 0;
        }
        case 'BIGINT': {
            if (tag !== 'q') throw new Error(`Invalid BIGINT key encoding: ${encoded}`);
            const buf = Buffer.from(payload, 'hex');
            const unsigned = buf.readBigUInt64BE(0) ^ 0x8000000000000000n;
            return BigInt.asIntN(64, unsigned);
        }
        case 'NUMERIC':
        case 'DECIMAL': {
            if (tag !== 'm') throw new Error(`Invalid NUMERIC key encoding: ${encoded}`);
            if (encoded === 'm1') {
                return new Decimal(0);
            }
            if (encoded.startsWith('m2')) {
                const biased = parseInt(encoded.slice(2, 8), 10);
                const exp = biased - DECIMAL_EXP_BIAS;
                const digits = encoded.slice(8, -1);
                const mantissa = digits.length > 1 ? `${digits[0]}.${digits.slice(1)}` : digits;
                return new Decimal(`${mantissa}e${exp}`);
            }
            if (encoded.startsWith('m0')) {
                const invExp = parseInt(encoded.slice(2, 8), 10);
                const exp = (DECIMAL_EXP_MAX - invExp) - DECIMAL_EXP_BIAS;
                const compDigits = encoded.slice(8, -1);
                let digits = '';
                for (let i = 0; i < compDigits.length; i++) {
                    digits += String(9 - (compDigits.charCodeAt(i) - 48));
                }
                const mantissa = digits.length > 1 ? `${digits[0]}.${digits.slice(1)}` : digits;
                return new Decimal(`-${mantissa}e${exp}`);
            }
            throw new Error(`Invalid NUMERIC key encoding: ${encoded}`);
        }
        case 'REAL':
        case 'FLOAT4': {
            if (tag !== 'f') throw new Error(`Invalid REAL key encoding: ${encoded}`);
            const buf = Buffer.from(payload, 'hex');
            let bits = buf.readUInt32BE(0);
            bits = (bits & 0x80000000) ? ((bits ^ 0x80000000) >>> 0) : ((~bits) >>> 0);
            buf.writeUInt32BE(bits, 0);
            return buf.readFloatBE(0);
        }
        case 'DOUBLE PRECISION':
        case 'DOUBLE':
        case 'FLOAT':
        case 'FLOAT8': {
            if (tag !== 'd') throw new Error(`Invalid DOUBLE key encoding: ${encoded}`);
            const buf = Buffer.from(payload, 'hex');
            let bits = buf.readBigUInt64BE(0);
            bits = (bits & 0x8000000000000000n)
                ? (bits ^ 0x8000000000000000n)
                : ((~bits) & 0xFFFFFFFFFFFFFFFFn);
            buf.writeBigUInt64BE(bits, 0);
            return buf.readDoubleBE(0);
        }
        case 'BOOLEAN':
        case 'BOOL': {
            if (tag !== 'b') throw new Error(`Invalid BOOLEAN key encoding: ${encoded}`);
            return payload === '1';
        }
        case 'DATE': {
            if (tag !== 't') throw new Error(`Invalid DATE key encoding: ${encoded}`);
            return parseDate(Buffer.from(payload, 'hex').toString('utf8'));
        }
        case 'UUID': {
            if (tag !== 'u' || payload.length !== 32) throw new Error(`Invalid UUID key encoding: ${encoded}`);
            const formatted = `${payload.slice(0, 8)}-${payload.slice(8, 12)}-${payload.slice(12, 16)}-${payload.slice(16, 20)}-${payload.slice(20)}`;
            return new UuidValue(formatted);
        }
        case 'BYTEA': {
            if (tag !== 'x') throw new Error(`Invalid BYTEA key encoding: ${encoded}`);
            return new ByteaValue(Buffer.from(payload, 'hex'));
        }
        default: {
            if (tag !== 's') throw new Error(`Invalid TEXT key encoding: ${encoded}`);
            return Buffer.from(payload, 'hex').toString('utf8');
        }
    }
}

/**
 * Checks whether an index descriptor can satisfy an Index-Only Scan for all
 * `requiredColumns` on `tableDescriptor` without primary LSM heap fetches.
 *
 * @param {Object} indexDesc - Catalog IndexDescriptor
 * @param {Object} tableDescriptor - Catalog TableDescriptor
 * @param {Iterable<string>} requiredColumns - Required column names (lowercased or original)
 * @returns {boolean}
 */
export function canIndexServeOnly(indexDesc, tableDescriptor, requiredColumns) {
    if (!indexDesc || !tableDescriptor || !Array.isArray(tableDescriptor.columns)) {
        return false;
    }

    const colDefByLower = new Map();
    for (const col of tableDescriptor.columns) {
        colDefByLower.set(col.name.toLowerCase(), col);
    }

    const covered = new Set();

    // INCLUDE columns are stored verbatim via toStorageValue so every SQL type is lossless.
    for (const incCol of indexDesc.includeColumns || []) {
        covered.add(incCol.toLowerCase());
    }

    // Indexed key columns are decoded from the index key string.
    for (const keyCol of indexDesc.columns || []) {
        if (!keyCol) continue;
        const lower = keyCol.toLowerCase();
        if (covered.has(lower)) continue;
        const colDef = colDefByLower.get(lower);
        if (colDef && isKeyTypeLosslesslyDecodable(colDef.dataType)) {
            covered.add(lower);
        }
    }

    // Primary key columns are embedded in the index key suffix when the table has a committed PK.
    if (!tableDescriptor.hasUncommittedPk) {
        const pkCols = typeof tableDescriptor.getPrimaryKeyColumns === 'function'
            ? tableDescriptor.getPrimaryKeyColumns()
            : (tableDescriptor.primaryKey ? [tableDescriptor.primaryKey] : []);
        for (const pkCol of pkCols) {
            const lower = pkCol.toLowerCase();
            if (covered.has(lower)) continue;
            const colDef = colDefByLower.get(lower);
            if (colDef && isKeyTypeLosslesslyDecodable(colDef.dataType)) {
                covered.add(lower);
            }
        }
    }

    for (const reqCol of requiredColumns) {
        if (!covered.has(String(reqCol).toLowerCase())) {
            return false;
        }
    }
    return true;
}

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
     * @param {Object} [options]
     * @param {(() => number|null)|null} [options.getSafeGcTs=null] - MVCC GC watermark provider
     * @param {((txId: number) => boolean)|null} [options.isCommitInvisible=null] - Predicate hiding in-flight or aborted commits
     * @param {((txId: number) => boolean)|null} [options.isCommitAborted=null] - Aborted MVCC commit predicate
     * @param {(() => number[])|null} [options.getAbortedCommitTs=null] - Aborted MVCC commit timestamp snapshot provider
     * @param {import('./BlockCache.js').BlockCache|null} [options.blockCache=null] - Optional shared SSTable block cache
     * @param {import('./FdCache.js').FdCache|null} [options.fdCache=null] - Optional shared LRU file-descriptor cache
     * @param {Object|null} [options.sstableCompression=null] - SSTable block compression settings
     * @param {number} [options.tombstoneRetentionMs=0] - Compaction tombstone retention window in ms
     * @param {Object|null} [options.writeController=null] - Write stall/backpressure configuration
     * @param {Object|null} [options.rateLimiter=null] - Optional I/O rate limiter instance or configuration
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(baseDir, indexDef, options = {}) {
        this.indexDef = indexDef;
        this.env = options.env || defaultRealEnv;
        const schemaName = indexDef.schema ?? 'public';
        this.directory = path.join(baseDir, 'indexes', `${schemaName}.${indexDef.name}`);
        this.lsm = new LSMTree(this.directory, {
            getSafeGcTs: options.getSafeGcTs ?? null,
            isCommitInvisible: options.isCommitInvisible ?? null,
            isCommitAborted: options.isCommitAborted ?? null,
            getAbortedCommitTs: options.getAbortedCommitTs ?? null,
            blockCache: options.blockCache,
            ...(options.fdCache !== undefined ? { fdCache: options.fdCache } : {}),
            tombstoneRetentionMs: options.tombstoneRetentionMs ?? 0,
            writeController: options.writeController ?? null,
            rateLimiter: options.rateLimiter ?? null,
            env: this.env,
            ...(options.sstableCompression || {})
        });
    }

    /**
     * Configure or clear the MVCC safe GC watermark provider on this index's LSM tree.
     * @param {(() => number|null)|null} provider
     */
    setSafeGcTsProvider(provider) {
        this.lsm.setSafeGcTsProvider(provider);
    }

    /**
     * Configure or clear the aborted/invisible commit providers on this index's LSM tree.
     * @param {((txId: number) => boolean)|null} isCommitAbortedProvider
     * @param {(() => number[])|null} [getAbortedCommitTsProvider=null]
     * @param {((txId: number) => boolean)|null} [isCommitInvisibleProvider=null]
     */
    setIsCommitAbortedProvider(isCommitAbortedProvider, getAbortedCommitTsProvider = null, isCommitInvisibleProvider = null) {
        this.lsm.setIsCommitAbortedProvider(isCommitAbortedProvider, getAbortedCommitTsProvider, isCommitInvisibleProvider);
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
            const val = fromStorageValue(values[i]);
            const colDef = columnDefs[i];
            const colOpt = getIndexColumnOption(this.indexDef, i);
            if (val === null || val === undefined) {
                parts.push(colOpt.effectiveStorageNullsOrder === 'LAST' ? NULL_LAST_TAG : NULL_TAG);
                continue;
            }
            const ascEncoded = this._encodeValue(val, colDef?.dataType || 'TEXT', colDef);
            parts.push(colOpt.direction === 'DESC' ? invertEncodedIndexValue(ascEncoded) : ascEncoded);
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
    _encodeValue(value, dataType, colDef = null) {
        const val = fromStorageValue(value);
        if (val === null || val === undefined) {
            // '!' (ASCII 33) sorts strictly before every non-null type tag ('b'..'t')
            return NULL_TAG;
        }
        if (isEnumValue(val)) {
            const buf = Buffer.alloc(4);
            buf.writeUInt32BE((val.sortOrder >>> 0));
            return 'e' + buf.toString('hex');
        }
        if (Array.isArray(colDef?.enumLabels)) {
            const idx = colDef.enumLabels.indexOf(String(val));
            if (idx === -1) {
                throw new Error(`Invalid input value for enum ${dataType}: "${val}"`);
            }
            const buf = Buffer.alloc(4);
            buf.writeUInt32BE((idx + 1) >>> 0);
            return 'e' + buf.toString('hex');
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
                const str = encodeTemporalKeyString(val, normalizedType);
                const bytes = Buffer.from(str, 'utf8');
                return 't' + bytes.toString('hex');
            }
            case 'UUID': {
                return 'u' + parseUuid(val).value.replace(/-/g, '');
            }
            case 'BYTEA': {
                return 'x' + parseBytea(val).buffer.toString('hex');
            }
            case 'JSON':
            case 'JSONB': {
                const jb = normalizedType === 'JSONB' ? parseJsonb(val) : new JsonbValue(parseJson(val).parsed);
                return 'j' + Buffer.from(jb.value, 'utf8').toString('hex');
            }
            default: {
                if (isArrayTypeName(normalizedType)) {
                    const elemType = getArrayBaseType(normalizedType);
                    const arrVal = isArrayValue(val) ? val : parseArrayLiteral(String(val), elemType);
                    return 'a' + Buffer.from(serializeKeyValue(arrVal), 'utf8').toString('hex');
                }
                const bytes = Buffer.from(String(val), 'utf8');
                return 's' + bytes.toString('hex');
            }
        }
    }

    /**
     * Builds single-table column descriptor metadata needed to evaluate index expressions
     * or partial `WHERE` predicates against a row array.
     * @param {Object} table - TableDescriptor
     * @returns {Array<Object>}
     * @private
     */
    _buildEvalColumns(table) {
        if (this._cachedEvalTable === table && this._cachedEvalCols) {
            return this._cachedEvalCols;
        }
        const schemaName = table?.schema ?? 'public';
        const tableName = table?.name ?? '';
        const cols = (table?.columns || []).map((c, idx) => ({
            ...c,
            schemaName,
            tableName,
            tableAlias: tableName,
            relativeIndex: idx
        }));
        this._cachedEvalTable = table;
        this._cachedEvalCols = cols;
        return cols;
    }

    /**
     * Evaluates the partial-index `WHERE` predicate for a row. Always returns `true` for
     * non-partial indexes; uses SQL three-valued logic (`true` only; `false`/`null` -> `false`).
     * @param {Array} row - Table row
     * @param {Object} table - TableDescriptor
     * @returns {boolean}
     */
    matchesWherePredicate(row, table) {
        const whereBound = this.indexDef.whereClause?.bound;
        if (!whereBound) {
            return true;
        }
        const evalCols = this._buildEvalColumns(table);
        return evaluateExpression(null, whereBound, row, evalCols) === true;
    }

    /**
     * Extracts indexed key values and matching column/type definitions for both plain-column
     * slots and expression slots on a row.
     * @param {Array} row - Full row data
     * @param {Object} table - TableDescriptor
     * @returns {{ values: Array<*>, columnDefs: Array<Object> }}
     */
    extractIndexValuesAndColumnDefs(row, table) {
        const cols = this.indexDef.columns || [];
        const exprs = this.indexDef.expressions || null;
        const values = new Array(cols.length);
        const columnDefs = new Array(cols.length);
        let evalCols = null;

        for (let i = 0; i < cols.length; i++) {
            const colName = cols[i];
            if (colName !== null && colName !== undefined) {
                const colIdx = table.columns.findIndex(c => c.name === colName);
                values[i] = colIdx >= 0 ? row[colIdx] : null;
                columnDefs[i] = colIdx >= 0 ? table.columns[colIdx] : { name: colName, dataType: 'TEXT' };
            } else {
                const exprSlot = exprs?.[i];
                if (!exprSlot?.bound) {
                    values[i] = null;
                    columnDefs[i] = { name: `expr_${i}`, dataType: 'TEXT' };
                } else {
                    if (!evalCols) {
                        evalCols = this._buildEvalColumns(table);
                    }
                    values[i] = evaluateExpression(null, exprSlot.bound, row, evalCols);
                    columnDefs[i] = {
                        name: exprSlot.sql || `expr_${i}`,
                        dataType: exprSlot.dataType || 'TEXT',
                        ...(Array.isArray(exprSlot.enumLabels) ? { enumLabels: exprSlot.enumLabels, enumOid: exprSlot.enumOid ?? null } : {})
                    };
                }
            }
        }
        return { values, columnDefs };
    }

    /**
     * Builds the full index key for a row.
     * @param {Array} row - Full row data
     * @param {string} encodedPK - Already-encoded primary key
     * @param {Object} table - Table schema with columns
     * @returns {string} Full index key
     */
    buildIndexKey(row, encodedPK, table) {
        const { values: indexedValues, columnDefs } = this.extractIndexValuesAndColumnDefs(row, table);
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
     * @param {number|null} [commitTs=null] - MVCC commit timestamp (null for unversioned legacy writes)
     * @returns {Object} Batch entry { type: 'put', key, value }
     */
    buildInsertEntry(row, encodedPK, table, commitTs = null) {
        if (!this.matchesWherePredicate(row, table)) {
            return null;
        }
        const logicalKey = this.buildIndexKey(row, encodedPK, table);
        const key = commitTs !== null && commitTs !== undefined
            ? encodeVersionedKey(logicalKey, commitTs)
            : logicalKey;
        const value = this.buildIndexValue(row, table);
        return { type: 'put', key, value };
    }

    /**
     * Generates batch entries for deleting a row from this index.
     * When `commitTs` is provided, writes an MVCC tombstone put so older snapshots still see
     * the pre-delete index entry until compaction GC reclaims it.
     * @param {Array} row - Row being deleted
     * @param {string} encodedPK - Encoded primary key
     * @param {Object} table - Table schema
     * @param {number|null} [commitTs=null] - MVCC commit timestamp (null for physical delete)
     * @returns {Object|null} Batch entry, or null if row was excluded by partial predicate
     */
    buildDeleteEntry(row, encodedPK, table, commitTs = null) {
        if (!this.matchesWherePredicate(row, table)) {
            return null;
        }
        const logicalKey = this.buildIndexKey(row, encodedPK, table);
        if (commitTs !== null && commitTs !== undefined) {
            return { type: 'put', key: encodeVersionedKey(logicalKey, commitTs), value: MVCC_TOMBSTONE };
        }
        return { type: 'del', key: logicalKey };
    }

    /**
     * Generates batch entries for updating a row in this index.
     * Handles partial-index predicate transitions (enter, exit, stay outside, stay inside).
     * @param {Array} oldRow - Old row data
     * @param {Array} newRow - New row data
     * @param {string} oldEncodedPK - Encoded old primary key
     * @param {string} newEncodedPK - Encoded new primary key
     * @param {Object} table - Table schema
     * @param {number|null} [commitTs=null] - MVCC commit timestamp
     * @returns {Object[]} Array of batch entries
     */
    buildUpdateEntries(oldRow, newRow, oldEncodedPK, newEncodedPK, table, commitTs = null) {
        const oldMatches = this.matchesWherePredicate(oldRow, table);
        const newMatches = this.matchesWherePredicate(newRow, table);
        if (!oldMatches && !newMatches) {
            return [];
        }
        if (!oldMatches && newMatches) {
            const ins = this.buildInsertEntry(newRow, newEncodedPK, table, commitTs);
            return ins ? [ins] : [];
        }
        if (oldMatches && !newMatches) {
            const del = this.buildDeleteEntry(oldRow, oldEncodedPK, table, commitTs);
            return del ? [del] : [];
        }
        if (commitTs !== null && commitTs !== undefined) {
            const oldKey = this.buildIndexKey(oldRow, oldEncodedPK, table);
            const newKey = this.buildIndexKey(newRow, newEncodedPK, table);
            if (oldKey === newKey) {
                if (!this.indexDef.includeColumns || this.indexDef.includeColumns.length === 0) {
                    return [];
                }
                const ins = this.buildInsertEntry(newRow, newEncodedPK, table, commitTs);
                return ins ? [ins] : [];
            }
        }
        const entries = [];
        const del = this.buildDeleteEntry(oldRow, oldEncodedPK, table, commitTs);
        if (del) entries.push(del);
        const ins = this.buildInsertEntry(newRow, newEncodedPK, table, commitTs);
        if (ins) entries.push(ins);
        return entries;
    }

    /**
     * Check if this index can fully serve a query.
     * @param {string[]} requestedColumns - Columns needed by the query
     * @returns {boolean} True if all requested columns are covered
     */
    canServeIndexOnly(requestedColumns) {
        const covered = new Set([
            ...(this.indexDef.columns || []).filter(Boolean),
            ...(this.indexDef.includeColumns || [])
        ]);
        return requestedColumns.every(c => covered.has(c));
    }

    /**
     * Compute the exact half-open logical key range `[startKey, endKey)` for an index scan.
     * Shared by LSM scans and transaction write-overlay filtering so both enforce identical bounds.
     * @param {Array} startValues - Lower bound values for leading indexed columns (empty = unbounded)
     * @param {Array} endValues - Upper bound values for leading indexed columns (empty = unbounded)
     * @param {Array} columnDefs - Column definitions for encoding
     * @param {Object} [options] - Scan bound options
     * @returns {{ startKey: string, endKey: string }}
     */
    computeScanRange(startValues, endValues, columnDefs, options = {}) {
        const {
            startInclusive = true,
            endInclusive = true,
            excludeNulls = false,
            startColumnDefs = null,
            endColumnDefs = null
        } = options;

        const prefix = `idx:${this.indexDef.name}|`;
        const totalCols = this.indexDef.columns.length;
        const sLen = Array.isArray(startValues) ? startValues.length : 0;
        const eLen = Array.isArray(endValues) ? endValues.length : 0;

        // Immediately after k encoded columns in a stored key lies '#' (if k < totalCols) or '$' (if k == totalCols).
        // Stepping the separator by +1 ('$' or '%') stays strictly below '/' (47) and '0' (48),
        // cleanly separating exact values from longer prefixes without false matches.
        const sepFor = (count) => (count < totalCols ? COL_SEP : PK_SEP);
        const sepNextFor = (count) => (count < totalCols ? PK_SEP : PK_SEP_NEXT);

        if (sLen === 0 && eLen === 0) {
            const col0Nulls = getIndexColumnOption(this.indexDef, 0).effectiveStorageNullsOrder;
            return {
                startKey: (excludeNulls && col0Nulls === 'FIRST') ? prefix + NON_NULL_MIN : prefix,
                endKey: (excludeNulls && col0Nulls === 'LAST') ? prefix + NULL_LAST_TAG : prefix + '\xFF'
            };
        }

        const rangeIdx = Math.max(sLen, eLen) - 1;
        const rangeOpt = getIndexColumnOption(this.indexDef, rangeIdx);
        const isDesc = rangeOpt.direction === 'DESC';
        const rangeNullsOrder = rangeOpt.effectiveStorageNullsOrder;

        const rawStartDefs = startColumnDefs || columnDefs.slice(0, sLen);
        const rawEndDefs = endColumnDefs || columnDefs.slice(0, eLen);

        // DESC columns store inverted key bytes, so SQL lower/upper bounds swap in index key order.
        const idxStartValues = isDesc ? (eLen > 0 ? endValues : []) : (sLen > 0 ? startValues : []);
        const idxStartDefs = isDesc ? rawEndDefs : rawStartDefs;
        const idxStartInc = isDesc ? endInclusive : startInclusive;

        const idxEndValues = isDesc ? (sLen > 0 ? startValues : []) : (eLen > 0 ? endValues : []);
        const idxEndDefs = isDesc ? rawStartDefs : rawEndDefs;
        const idxEndInc = isDesc ? startInclusive : endInclusive;

        const iS = idxStartValues.length;
        const iE = idxEndValues.length;
        // Any one-sided range bound on rangeIdx must never leak NULL entries from the unbounded side.
        const skipNullsOnRangeCol = excludeNulls || (iS !== iE);

        let startKey;
        if (iS >= rangeIdx + 1) {
            const startEncoded = this.encodeIndexedValues(idxStartValues, idxStartDefs);
            const suffix = idxStartInc ? sepFor(iS) : sepNextFor(iS);
            startKey = prefix + startEncoded + suffix;
        } else if (iS === 0) {
            startKey = (skipNullsOnRangeCol && rangeNullsOrder === 'FIRST') ? prefix + NON_NULL_MIN : prefix;
        } else {
            const startEncoded = this.encodeIndexedValues(idxStartValues, idxStartDefs);
            const nullSkip = (skipNullsOnRangeCol && rangeNullsOrder === 'FIRST') ? NON_NULL_MIN : '';
            startKey = prefix + startEncoded + COL_SEP + nullSkip;
        }

        let endKey;
        if (iE >= rangeIdx + 1) {
            const endEncoded = this.encodeIndexedValues(idxEndValues, idxEndDefs);
            const suffix = idxEndInc ? sepNextFor(iE) : sepFor(iE);
            endKey = prefix + endEncoded + suffix;
        } else if (iE === 0) {
            endKey = (skipNullsOnRangeCol && rangeNullsOrder === 'LAST') ? prefix + NULL_LAST_TAG : prefix + '\xFF';
        } else {
            const endEncoded = this.encodeIndexedValues(idxEndValues, idxEndDefs);
            endKey = (skipNullsOnRangeCol && rangeNullsOrder === 'LAST')
                ? prefix + endEncoded + COL_SEP + NULL_LAST_TAG
                : prefix + endEncoded + sepNextFor(iE);
        }

        return { startKey, endKey };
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
     * @param {number} [options.readTs] - Optional MVCC read timestamp (when omitted, runs unversioned raw scan)
     * @param {boolean} [options.reverse=false] - Scan in reverse index key order
     * @yields {Object} Index entries with key and value
     */
    async *scan(startValues, endValues, columnDefs, options = {}) {
        if (this.#state !== 'OPEN') {
            throw new Error('Cannot scan: index is not open');
        }

        const { startKey, endKey } = this.computeScanRange(startValues, endValues, columnDefs, options);
        if (startKey >= endKey) {
            return;
        }

        const reverse = Boolean(options.reverse);
        if (options.readTs !== undefined) {
            yield* this.lsm.scanVersioned(startKey, endKey, options.readTs, { reverse });
        } else {
            yield* this.lsm.scanRaw(startKey, endKey, { reverse });
        }
    }

    /**
     * MVCC snapshot-consistent range scan over this secondary index.
     * Defaults `readTs` to `Infinity` (latest committed state) and supports legacy unversioned entries.
     * @param {Array} startValues - Lower bound values for leading indexed columns (empty = unbounded)
     * @param {Array} endValues - Upper bound values for leading indexed columns (empty = unbounded)
     * @param {Array} columnDefs - Column definitions for encoding
     * @param {Object} [options] - Scan options including optional `readTs` and `reverse`
     * @yields {{ key: string, value: any, txId: number }}
     */
    async *scanVersioned(startValues, endValues, columnDefs, options = {}) {
        if (this.#state !== 'OPEN') {
            throw new Error('Cannot scan: index is not open');
        }

        const { startKey, endKey } = this.computeScanRange(startValues, endValues, columnDefs, options);
        if (startKey >= endKey) {
            return;
        }

        const readTs = options.readTs ?? Infinity;
        yield* this.lsm.scanVersioned(startKey, endKey, readTs, { reverse: Boolean(options.reverse) });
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
     * Reconstructs a sparse table row directly from a secondary-index key and INCLUDE payload
     * without fetching the full row from the primary LSM-tree.
     * Returns `null` if any required INCLUDE or key field cannot be decoded safely, allowing
     * callers to fall back to a heap fetch.
     *
     * @param {string} indexKey - Logical secondary-index key
     * @param {Object|null|undefined} indexValue - Stored INCLUDE column payload map
     * @param {Object} table - TableDescriptor
     * @returns {{ row: Array<*>, encodedPK: string }|null}
     */
    reconstructRowFromIndexEntry(indexKey, indexValue, table) {
        if (!table || !Array.isArray(table.columns)) return null;
        const prefix = `idx:${this.indexDef.name}|`;
        if (!indexKey.startsWith(prefix)) return null;

        const body = indexKey.slice(prefix.length);
        const pkSepIdx = body.lastIndexOf(PK_SEP);
        if (pkSepIdx === -1) return null;

        const encodedColsPart = body.slice(0, pkSepIdx);
        const encodedPK = body.slice(pkSepIdx + 1);
        const encodedKeyParts = encodedColsPart.split(COL_SEP);
        if (encodedKeyParts.length !== this.indexDef.columns.length) {
            return null;
        }

        const row = new Array(table.columns.length).fill(null);
        const populated = new Set();

        // 1. Hydrate INCLUDE columns verbatim from the index value payload.
        const includeCols = this.indexDef.includeColumns || [];
        if (includeCols.length > 0) {
            if (!indexValue || typeof indexValue !== 'object') {
                return null;
            }
            for (const incCol of includeCols) {
                if (!(incCol in indexValue)) {
                    return null;
                }
                const colIdx = table.columns.findIndex(c => c.name === incCol);
                if (colIdx >= 0) {
                    row[colIdx] = fromStorageValue(indexValue[incCol]);
                    populated.add(colIdx);
                }
            }
        }

        // 2. Decode indexed key columns from the key prefix.
        for (let i = 0; i < this.indexDef.columns.length; i++) {
            const colName = this.indexDef.columns[i];
            if (!colName) continue;
            const colIdx = table.columns.findIndex(c => c.name === colName);
            if (colIdx < 0 || populated.has(colIdx)) continue;
            const colDef = table.columns[colIdx];
            if (!isKeyTypeLosslesslyDecodable(colDef.dataType)) continue;
            try {
                const rawPart = encodedKeyParts[i];
                if (rawPart === NULL_TAG || rawPart === NULL_LAST_TAG) {
                    row[colIdx] = null;
                } else {
                    const colOpt = getIndexColumnOption(this.indexDef, i);
                    const ascPart = colOpt.direction === 'DESC' ? uninvertEncodedIndexValue(rawPart) : rawPart;
                    row[colIdx] = decodeEncodedKeyValue(ascPart, colDef.dataType);
                }
                populated.add(colIdx);
            } catch {
                return null;
            }
        }

        // 3. Decode primary key columns from the key suffix when the table has a committed PK.
        if (!table.hasUncommittedPk) {
            const pkCols = typeof table.getPrimaryKeyColumns === 'function'
                ? table.getPrimaryKeyColumns()
                : (table.primaryKey ? [table.primaryKey] : []);
            if (pkCols.length > 0) {
                const pkParts = pkCols.length === 1 ? [encodedPK] : encodedPK.split(COMPOSITE_PK_SEP);
                if (pkParts.length !== pkCols.length) {
                    return null;
                }
                for (let i = 0; i < pkCols.length; i++) {
                    const colIdx = table.columns.findIndex(c => c.name === pkCols[i]);
                    if (colIdx < 0 || populated.has(colIdx)) continue;
                    const colDef = table.columns[colIdx];
                    if (!isKeyTypeLosslesslyDecodable(colDef.dataType)) continue;
                    try {
                        row[colIdx] = decodeEncodedKeyValue(pkParts[i], colDef.dataType);
                        populated.add(colIdx);
                    } catch {
                        return null;
                    }
                }
            }
        }

        return { row, encodedPK };
    }

    /**
     * Find a unique constraint violation against MVCC snapshot state and optional
     * transaction write-overlay / pending batch overrides, returning the conflicting
     * row's encoded primary key (or `null` when no violation exists).
     * @param {Array} row - Row to check
     * @param {Object} table - Table schema
     * @param {string|null} [excludePK=null] - PK to exclude (for UPDATE scenarios)
     * @param {Object} [options] - Optional MVCC and overlay context
     * @param {number} [options.readTs=Infinity] - Snapshot timestamp to inspect
     * @param {Set<string>|null} [options.overlayExcludedPKs=null] - Committed PKs superseded or deleted by active tx/batch
     * @param {Array<{ encodedPk: string, row: Array }>|null} [options.overlayAddedRows=null] - Pending live rows in active tx/batch
     * @returns {Promise<string|null>} Conflicting encoded PK or null if unique
     */
    async findUniqueViolation(row, table, excludePK = null, options = {}) {
        if (!this.indexDef.unique) {
            return null;
        }

        if (this.#state !== 'OPEN') {
            throw new Error('Cannot check unique constraint: index is not open');
        }

        if (!this.matchesWherePredicate(row, table)) {
            return null;
        }

        const {
            readTs = Infinity,
            overlayExcludedPKs = null,
            overlayAddedRows = null
        } = options;

        const { values: indexedValues, columnDefs } = this.extractIndexValuesAndColumnDefs(row, table);

        // If any indexed value is NULL, unique constraint doesn't apply (SQL semantics)
        if (indexedValues.some(v => v === null || v === undefined)) {
            return null;
        }

        const encodedCols = this.encodeIndexedValues(indexedValues, columnDefs);
        const startKey = `idx:${this.indexDef.name}|${encodedCols}${PK_SEP}`;
        const endKey = `idx:${this.indexDef.name}|${encodedCols}${PK_SEP_NEXT}`;

        for await (const entry of this.lsm.scanVersioned(startKey, endKey, readTs)) {
            const entryPK = this.extractPKFromKey(entry.key);
            if (excludePK && entryPK === excludePK) {
                continue;
            }
            if (overlayExcludedPKs && overlayExcludedPKs.has(entryPK)) {
                continue;
            }
            return entryPK;
        }

        if (overlayAddedRows && overlayAddedRows.length > 0) {
            for (const ov of overlayAddedRows) {
                if (excludePK && ov.encodedPk === excludePK) {
                    continue;
                }
                if (!this.matchesWherePredicate(ov.row, table)) {
                    continue;
                }
                const { values: ovValues, columnDefs: ovColDefs } = this.extractIndexValuesAndColumnDefs(ov.row, table);
                if (ovValues.some(v => v === null || v === undefined)) {
                    continue;
                }
                if (this.encodeIndexedValues(ovValues, ovColDefs) === encodedCols) {
                    return ov.encodedPk;
                }
            }
        }

        return null;
    }

    /**
     * Check for unique constraint violation against MVCC snapshot state and optional
     * transaction write-overlay / pending batch overrides.
     * @param {Array} row - Row to check
     * @param {Object} table - Table schema
     * @param {string|null} [excludePK=null] - PK to exclude (for UPDATE scenarios)
     * @param {Object} [options] - Optional MVCC and overlay context
     * @param {number} [options.readTs=Infinity] - Snapshot timestamp to inspect
     * @param {Set<string>|null} [options.overlayExcludedPKs=null] - Committed PKs superseded or deleted by active tx/batch
     * @param {Array<{ encodedPk: string, row: Array }>|null} [options.overlayAddedRows=null] - Pending live rows in active tx/batch
     * @returns {Promise<boolean>} True if violation exists
     */
    async hasUniqueViolation(row, table, excludePK = null, options = {}) {
        return (await this.findUniqueViolation(row, table, excludePK, options)) !== null;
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
