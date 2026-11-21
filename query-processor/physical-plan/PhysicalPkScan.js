import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { coerceLimitOffsetValue, resolveParameterValue } from '../../execution-engine/ParameterUtils.js';
import {
    encodePrimaryKey,
    fromStorageRow,
    isDecimal,
    validateAndCastValue
} from '../../execution-engine/ValueUtils.js';
import { buildRowKey, buildRowScanRange } from '../../storage/lsm/keyUtils.js';
import { MVCC_RANGE_END_SUFFIX } from '../../storage/lsm/mvccUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

const MIN_SMALLINT = -32768n;
const MAX_SMALLINT = 32767n;
const MIN_INTEGER = -2147483648n;
const MAX_INTEGER = 2147483647n;
const MIN_BIGINT = -9223372036854775808n;
const MAX_BIGINT = 9223372036854775807n;

/**
 * Resolves a bound literal or late-bound `$N` parameter marker against `params`.
 * @param {*} boundVal - Raw literal or `{ __isBoundParameter, type, index, dataType }` marker
 * @param {Array<*>|null|undefined} params - Query parameter values
 * @returns {*} Resolved value, or `null` if the bound is absent or SQL NULL
 */
function resolveBound(boundVal, params) {
    if (boundVal === null || boundVal === undefined) {
        return null;
    }
    if (
        typeof boundVal === 'object' &&
        (boundVal.__isBoundParameter || boundVal.type === 'BoundParameter' || boundVal.type === 'PARAMETER')
    ) {
        const val = resolveParameterValue(boundVal, params);
        return val === undefined ? null : val;
    }
    return boundVal;
}

/**
 * Coerces a resolved equality or range bound to the primary key column's representation
 * so `encodePrimaryKey` produces the exact byte representation written by `INSERT`/`UPDATE`.
 * For cross-type integer comparisons (e.g. `WHERE int_pk = 1.5` or `WHERE smallint_pk > 99999`),
 * rounds or clamps range endpoints appropriately or signals `impossible: true` when no row can match.
 * @param {*} rawVal - Resolved non-null bound value
 * @param {Object} pkColDef - Primary key column descriptor
 * @param {'EQ'|'LOWER'|'UPPER'} boundKind - Bound role
 * @param {boolean} inclusive - Whether the lower/upper range bound is inclusive
 * @returns {{ impossible: boolean, value?: *, inclusive?: boolean }}
 */
function coercePkBound(rawVal, pkColDef, boundKind, inclusive = true) {
    const colType = (pkColDef?.dataType || 'TEXT').toUpperCase();

    if (colType === 'SMALLINT' || colType === 'INTEGER' || colType === 'INT' || colType === 'BIGINT') {
        const minVal = colType === 'SMALLINT' ? MIN_SMALLINT : (colType === 'BIGINT' ? MIN_BIGINT : MIN_INTEGER);
        const maxVal = colType === 'SMALLINT' ? MAX_SMALLINT : (colType === 'BIGINT' ? MAX_BIGINT : MAX_INTEGER);
        const toTargetType = (bigVal) => (colType === 'BIGINT' ? bigVal : Number(bigVal));

        let exactInt = null;
        let floorInt = null;
        let ceilInt = null;

        if (typeof rawVal === 'bigint') {
            exactInt = rawVal;
        } else if (typeof rawVal === 'number') {
            if (!Number.isFinite(rawVal)) {
                return { impossible: true };
            }
            if (Number.isInteger(rawVal)) {
                exactInt = BigInt(rawVal);
            } else {
                floorInt = BigInt(Math.floor(rawVal));
                ceilInt = BigInt(Math.ceil(rawVal));
            }
        } else if (isDecimal(rawVal)) {
            if (rawVal.isInteger()) {
                exactInt = BigInt(rawVal.toFixed(0));
            } else {
                floorInt = BigInt(rawVal.floor().toFixed(0));
                ceilInt = BigInt(rawVal.ceil().toFixed(0));
            }
        }

        if (exactInt !== null) {
            if (boundKind === 'EQ') {
                if (exactInt < minVal || exactInt > maxVal) {
                    return { impossible: true };
                }
                return { impossible: false, value: toTargetType(exactInt), inclusive: true };
            }
            if (boundKind === 'LOWER') {
                if (exactInt > maxVal || (exactInt === maxVal && !inclusive)) {
                    return { impossible: true };
                }
                if (exactInt < minVal) {
                    return { impossible: false, value: toTargetType(minVal), inclusive: true };
                }
                return { impossible: false, value: toTargetType(exactInt), inclusive };
            }
            // UPPER bound
            if (exactInt < minVal || (exactInt === minVal && !inclusive)) {
                return { impossible: true };
            }
            if (exactInt > maxVal) {
                return { impossible: false, value: toTargetType(maxVal), inclusive: true };
            }
            return { impossible: false, value: toTargetType(exactInt), inclusive };
        }

        if (floorInt !== null && ceilInt !== null) {
            if (boundKind === 'EQ') {
                return { impossible: true };
            }
            if (boundKind === 'LOWER') {
                // pk > 1.5 and pk >= 1.5 both simplify to pk >= 2 (ceil)
                if (ceilInt > maxVal) {
                    return { impossible: true };
                }
                const clamped = ceilInt < minVal ? minVal : ceilInt;
                return { impossible: false, value: toTargetType(clamped), inclusive: true };
            }
            // pk < 2.5 and pk <= 2.5 both simplify to pk <= 2 (floor)
            if (floorInt < minVal) {
                return { impossible: true };
            }
            const clamped = floorInt > maxVal ? maxVal : floorInt;
            return { impossible: false, value: toTargetType(clamped), inclusive: true };
        }
    }

    // For CHAR(N) / VARCHAR(N) / TEXT and other types, apply standard column casting (e.g. CHAR space padding)
    try {
        const casted = validateAndCastValue(rawVal, pkColDef);
        return { impossible: false, value: casted, inclusive };
    } catch {
        // When a query literal exceeds VARCHAR(N)/CHAR(N) maxLength, equality can never match,
        // while range scans can still compare the raw string lexicographically in UTF-8 hex order.
        if (boundKind === 'EQ') {
            return { impossible: true };
        }
        return { impossible: false, value: rawVal, inclusive };
    }
}

/**
 * Physical operator for O(1) primary key point lookups (`WHERE pk = val`)
 * and ordered primary key range scans (`WHERE pk >= lo AND pk < hi`) directly
 * against the primary LSM-tree without requiring a secondary index.
 */
export class PhysicalPkScan extends PhysicalNode {
    /**
     * @param {string} tableName - Target table name
     * @param {string|null} alias - Optional table alias
     * @param {Object} tableDescriptor - Catalog table descriptor
     * @param {Object} pkColDef - Primary key column descriptor (`{ name, dataType, ... }`)
     * @param {{ exactMatch: boolean, value?: *, startValue?: *, endValue?: *, startInclusive?: boolean, endInclusive?: boolean }} scanBounds
     */
    constructor(tableName, alias, tableDescriptor, pkColDef, scanBounds) {
        super('PhysicalPkScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
        this.pkColDef = pkColDef;
        this.scanBounds = scanBounds;
    }

    /**
     * Format node for EXPLAIN output.
     * @returns {string}
     */
    toString() {
        const display = this.alias && this.alias !== this.tableName
            ? `${this.tableName} AS ${this.alias}`
            : this.tableName;
        return `PkScan [${display} (${this.pkColDef.name})]`;
    }

    /**
     * Execute point lookup or ordered key-range scan over the primary LSM-tree.
     * @param {Object} ctx - Execution context
     * @yields {Array} Storage row hydrated with `_meta: { key, txId }`
     */
    async *execute(ctx) {
        let maxYields = null;
        if (this.limitExpr || this.offsetExpr) {
            let offsetVal = 0;
            if (this.offsetExpr) {
                const rawOffset = evaluateExpression(
                    ctx.tables, this.offsetExpr, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params
                );
                offsetVal = coerceLimitOffsetValue(rawOffset, 'OFFSET');
            }
            let limitVal = null;
            if (this.limitExpr) {
                const rawLimit = evaluateExpression(
                    ctx.tables, this.limitExpr, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params
                );
                limitVal = coerceLimitOffsetValue(rawLimit, 'LIMIT');
            }
            if (limitVal !== null) {
                maxYields = offsetVal + limitVal;
            }
        }

        if (maxYields !== null && maxYields <= 0) {
            return;
        }

        const schemaName = this.tableDescriptor?.schema ?? 'public';
        const pkDataType = this.pkColDef.dataType;
        const readTs = ctx.readTs ?? Infinity;
        const tx = ctx.session?.transaction || null;
        const writeOverlay = tx?.writeOverlay;
        const ssiManager = ctx.ssiManager || ctx.txManager?.ssiManager || tx?.ssiManager || null;
        const ssiTxId = (tx && tx.isolationLevel === 'serializable' && ssiManager) ? tx.txId : null;

        // Mode A: O(1) Exact Primary Key Point Lookup
        if (this.scanBounds.exactMatch) {
            const rawBound = this.scanBounds.value !== undefined
                ? this.scanBounds.value
                : this.scanBounds.startValue;
            const resolvedVal = resolveBound(rawBound, ctx.params);
            if (resolvedVal === null) {
                return;
            }

            const coerced = coercePkBound(resolvedVal, this.pkColDef, 'EQ', true);
            if (coerced.impossible) {
                return;
            }

            let encodedPk;
            try {
                encodedPk = encodePrimaryKey(coerced.value, pkDataType);
            } catch {
                return;
            }
            const rowKey = buildRowKey(this.tableName, encodedPk, schemaName);

            // Tuple-level SIREAD lock only (not table-level) so concurrent SERIALIZABLE transactions
            // reading/updating distinct primary keys never trigger false-positive 40001 aborts.
            if (ssiTxId !== null) {
                ssiManager.recordReadKey(ssiTxId, rowKey);
            }

            const overlayEntry = writeOverlay?.get(rowKey);
            if (overlayEntry !== undefined) {
                if (overlayEntry.type === 'del') {
                    return;
                }
                if (overlayEntry.type === 'put') {
                    const row = [...overlayEntry.row];
                    row._meta = { key: rowKey, txId: overlayEntry.baseTxId ?? 0, fromOverlay: true };
                    yield row;
                }
                return;
            }

            const entry = await ctx.lsm.getVersionedWithMeta(rowKey, readTs);
            if (entry !== null) {
                const row = fromStorageRow(entry.value);
                row._meta = { key: rowKey, txId: entry.txId };
                yield row;
            }
            return;
        }

        // Mode B: Ordered Primary Key Range Scan
        const hasStart = this.scanBounds.startValue !== null && this.scanBounds.startValue !== undefined;
        const hasEnd = this.scanBounds.endValue !== null && this.scanBounds.endValue !== undefined;

        const resolvedStart = hasStart ? resolveBound(this.scanBounds.startValue, ctx.params) : null;
        if (hasStart && resolvedStart === null) {
            return;
        }
        const resolvedEnd = hasEnd ? resolveBound(this.scanBounds.endValue, ctx.params) : null;
        if (hasEnd && resolvedEnd === null) {
            return;
        }

        const { startKey: tableStartKey, endKey: tableEndKey } = buildRowScanRange(this.tableName, schemaName);
        let startKey = tableStartKey;
        let endKey = tableEndKey;

        if (hasStart) {
            const coercedStart = coercePkBound(
                resolvedStart,
                this.pkColDef,
                'LOWER',
                this.scanBounds.startInclusive !== false
            );
            if (coercedStart.impossible) {
                return;
            }
            const startRowKey = buildRowKey(
                this.tableName,
                encodePrimaryKey(coercedStart.value, pkDataType),
                schemaName
            );
            startKey = coercedStart.inclusive
                ? startRowKey
                : `${startRowKey}${MVCC_RANGE_END_SUFFIX}`;
        }

        if (hasEnd) {
            const coercedEnd = coercePkBound(
                resolvedEnd,
                this.pkColDef,
                'UPPER',
                this.scanBounds.endInclusive !== false
            );
            if (coercedEnd.impossible) {
                return;
            }
            const endRowKey = buildRowKey(
                this.tableName,
                encodePrimaryKey(coercedEnd.value, pkDataType),
                schemaName
            );
            endKey = coercedEnd.inclusive
                ? `${endRowKey}${MVCC_RANGE_END_SUFFIX}`
                : endRowKey;
        }

        if (ssiTxId !== null) {
            ssiManager.recordTableScan(ssiTxId, `${schemaName}.${this.tableName}`);
        }

        if (startKey >= endKey) {
            return;
        }

        // Collect transaction-local overlay entries within [startKey, endKey) so RYOW merges in PK order
        const overlayEntries = [];
        if (writeOverlay && writeOverlay.size > 0) {
            for (const [key, entry] of writeOverlay.entries()) {
                if (key >= startKey && key < endKey) {
                    overlayEntries.push({ key, entry });
                }
            }
        }

        if (overlayEntries.length === 0) {
            let yielded = 0;
            for await (const entry of ctx.lsm.scanVersioned(startKey, endKey, readTs)) {
                if (maxYields !== null && yielded >= maxYields) break;

                if (ssiTxId !== null) {
                    ssiManager.recordReadKey(ssiTxId, entry.key);
                }
                const row = fromStorageRow(entry.value);
                row._meta = { key: entry.key, txId: entry.txId };
                yield row;
                yielded++;
            }
            return;
        }

        overlayEntries.sort((a, b) => (a.key < b.key ? -1 : (a.key > b.key ? 1 : 0)));

        const lsmIter = ctx.lsm.scanVersioned(startKey, endKey, readTs);
        let yielded = 0;

        try {
            let lsmNext = await lsmIter.next();
            let lsmCurr = lsmNext.done ? null : lsmNext.value;
            let ovIdx = 0;

            while (lsmCurr !== null || ovIdx < overlayEntries.length) {
                if (maxYields !== null && yielded >= maxYields) break;

                const hasOv = ovIdx < overlayEntries.length;
                if (!hasOv || (lsmCurr !== null && lsmCurr.key < overlayEntries[ovIdx].key)) {
                    if (ssiTxId !== null) {
                        ssiManager.recordReadKey(ssiTxId, lsmCurr.key);
                    }
                    const row = fromStorageRow(lsmCurr.value);
                    row._meta = { key: lsmCurr.key, txId: lsmCurr.txId };
                    yield row;
                    yielded++;

                    // eslint-disable-next-line no-await-in-loop
                    lsmNext = await lsmIter.next();
                    lsmCurr = lsmNext.done ? null : lsmNext.value;
                } else if (lsmCurr === null || overlayEntries[ovIdx].key < lsmCurr.key) {
                    const ov = overlayEntries[ovIdx++];
                    if (ov.entry.type === 'put') {
                        if (ssiTxId !== null) {
                            ssiManager.recordReadKey(ssiTxId, ov.key);
                        }
                        const row = [...ov.entry.row];
                        row._meta = { key: ov.key, txId: ov.entry.baseTxId, fromOverlay: true };
                        yield row;
                        yielded++;
                    }
                } else {
                    // Overlay entry shadows the committed version of the exact same key
                    const ov = overlayEntries[ovIdx++];
                    // eslint-disable-next-line no-await-in-loop
                    lsmNext = await lsmIter.next();
                    lsmCurr = lsmNext.done ? null : lsmNext.value;

                    if (ov.entry.type === 'put') {
                        if (ssiTxId !== null) {
                            ssiManager.recordReadKey(ssiTxId, ov.key);
                        }
                        const row = [...ov.entry.row];
                        row._meta = { key: ov.key, txId: ov.entry.baseTxId, fromOverlay: true };
                        yield row;
                        yielded++;
                    }
                }
            }
        } finally {
            // Ensure SSTable reader references are released promptly on early LIMIT break
            if (typeof lsmIter.return === 'function') {
                await lsmIter.return();
            }
        }
    }
}
