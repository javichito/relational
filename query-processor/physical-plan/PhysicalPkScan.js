import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { coerceLimitOffsetValue, resolveParameterValue } from '../../execution-engine/ParameterUtils.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import {
    COMPOSITE_PK_SEP,
    COMPOSITE_PK_SEP_NEXT,
    encodeCompositePrimaryKey,
    encodeCompositePrimaryKeyPrefix,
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
 * Physical operator for O(1) single/composite primary key point lookups
 * (`WHERE pk1 = v1 AND pk2 = v2`) and ordered primary key prefix/range scans
 * (`WHERE pk1 = v1 AND pk2 >= lo AND pk2 < hi`) directly against the primary LSM-tree
 * without requiring a secondary index.
 */
export class PhysicalPkScan extends PhysicalNode {
    /**
     * @param {string} tableName - Target table name
     * @param {string|null} alias - Optional table alias
     * @param {Object} tableDescriptor - Catalog table descriptor
     * @param {Object|Array<Object>} pkColDefs - Ordered primary key column descriptor(s)
     * @param {Object} scanBounds - Exact or prefix/range bound specification
     * @param {boolean} scanBounds.exactMatch - True only when all PK columns have equality bounds
     * @param {Array<*>|null} [scanBounds.values] - Full equality values for exactMatch
     * @param {Array<*>} [scanBounds.startValues] - Leading lower-bound values (length 0..N)
     * @param {Array<*>} [scanBounds.endValues] - Leading upper-bound values (length 0..N)
     * @param {number} [scanBounds.eqCount] - Number of leading equality-bound columns (0..N)
     * @param {boolean} [scanBounds.startInclusive=true] - Inclusivity of trailing lower bound
     * @param {boolean} [scanBounds.endInclusive=true] - Inclusivity of trailing upper bound
     */
    constructor(tableName, alias, tableDescriptor, pkColDefs, scanBounds) {
        super('PhysicalPkScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
        this.pkColDefs = Array.isArray(pkColDefs) ? pkColDefs : [pkColDefs];
        this.pkColDef = this.pkColDefs[0] ?? null;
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
        const cols = this.pkColDefs.map(c => c.name).join(', ');
        return `PkScan [${display} (${cols})]`;
    }

    /**
     * Execute point lookup or ordered key-prefix / key-range scan over the primary LSM-tree.
     * @param {Object} ctx - Execution context
     * @yields {Array} Storage row hydrated with `_meta: { key, txId }`
     */
    async *execute(ctx) {
        checkCancellation(ctx.session);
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
        const totalPkCols = this.pkColDefs.length;
        const readTs = ctx.readTs ?? Infinity;
        const tx = ctx.session?.transaction || null;
        const writeOverlay = tx?.writeOverlay;
        const ssiManager = ctx.ssiManager || ctx.txManager?.ssiManager || tx?.ssiManager || null;
        const ssiTxId = (tx && tx.isolationLevel === 'serializable' && ssiManager) ? tx.txId : null;

        // Mode A0: Multi-Point Primary Key IN (...) Lookup (deduplicated & sorted by encoded PK)
        if (this.scanBounds.isInScan) {
            const rawPrefixValues = Array.isArray(this.scanBounds.prefixValues) ? this.scanBounds.prefixValues : [];
            const rawInValues = Array.isArray(this.scanBounds.inValues) ? this.scanBounds.inValues : [];
            const inFullExact = Boolean(this.scanBounds.inFullExact);
            const inColIdx = rawPrefixValues.length;

            const coercedPrefix = [];
            for (let i = 0; i < rawPrefixValues.length; i++) {
                const resolvedVal = resolveBound(rawPrefixValues[i], ctx.params);
                if (resolvedVal === null) {
                    return;
                }
                const coerced = coercePkBound(resolvedVal, this.pkColDefs[i], 'EQ', true);
                if (coerced.impossible) {
                    return;
                }
                coercedPrefix.push(coerced.value);
            }

            const probeColDef = this.pkColDefs[inColIdx];
            if (!probeColDef) {
                return;
            }

            const probeMap = new Map();
            for (const rawVal of rawInValues) {
                const resolvedVal = resolveBound(rawVal, ctx.params);
                if (resolvedVal === null) {
                    continue;
                }
                const coerced = coercePkBound(resolvedVal, probeColDef, 'EQ', true);
                if (coerced.impossible) {
                    continue;
                }
                const probeValues = [...coercedPrefix, coerced.value];
                let encodedKey;
                try {
                    encodedKey = inFullExact
                        ? encodeCompositePrimaryKey(probeValues, this.pkColDefs)
                        : encodeCompositePrimaryKeyPrefix(probeValues, this.pkColDefs, totalPkCols);
                } catch {
                    continue;
                }
                if (!probeMap.has(encodedKey)) {
                    probeMap.set(encodedKey, encodedKey);
                }
            }

            const sortedEncodedKeys = [...probeMap.keys()].sort((a, b) => (a < b ? -1 : (a > b ? 1 : 0)));
            let totalYielded = 0;
            let inIterCount = 0;

            if (inFullExact) {
                for (const encodedPk of sortedEncodedKeys) {
                    if ((++inIterCount & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, inIterCount);
                    }
                    if (maxYields !== null && totalYielded >= maxYields) break;
                    const rowKey = buildRowKey(this.tableName, encodedPk, schemaName);

                    if (ssiTxId !== null) {
                        ssiManager.recordReadKey(ssiTxId, rowKey);
                    }

                    const overlayEntry = writeOverlay?.get(rowKey);
                    if (overlayEntry !== undefined) {
                        if (overlayEntry.type === 'put') {
                            const row = [...overlayEntry.row];
                            row._meta = { key: rowKey, txId: overlayEntry.baseTxId ?? 0, fromOverlay: true };
                            yield row;
                            totalYielded++;
                        }
                        continue;
                    }

                    // eslint-disable-next-line no-await-in-loop
                    const entry = await ctx.lsm.getVersionedWithMeta(rowKey, readTs);
                    if (entry !== null) {
                        const row = fromStorageRow(entry.value);
                        row._meta = { key: rowKey, txId: entry.txId };
                        yield row;
                        totalYielded++;
                    }
                }
                return;
            }

            // Composite PK prefix IN scan: each probe scans [prefix-, prefix.) in ascending PK order
            for (const encodedPrefix of sortedEncodedKeys) {
                if ((++inIterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, inIterCount);
                }
                if (maxYields !== null && totalYielded >= maxYields) break;
                const startKey = buildRowKey(this.tableName, `${encodedPrefix}${COMPOSITE_PK_SEP}`, schemaName);
                const endKey = buildRowKey(this.tableName, `${encodedPrefix}${COMPOSITE_PK_SEP_NEXT}`, schemaName);

                if (ssiTxId !== null && startKey < endKey) {
                    ssiManager.recordIndexRange(ssiTxId, `pk:${schemaName}.${this.tableName}`, startKey, endKey);
                }
                if (startKey >= endKey) {
                    continue;
                }

                const overlayEntries = [];
                if (writeOverlay && writeOverlay.size > 0) {
                    for (const [key, entry] of writeOverlay.entries()) {
                        if (key >= startKey && key < endKey) {
                            overlayEntries.push({ key, entry });
                        }
                    }
                }

                if (overlayEntries.length === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    for await (const entry of ctx.lsm.scanVersioned(startKey, endKey, readTs)) {
                        if ((++inIterCount & 0xff) === 0) {
                            await checkCancellationAndYield(ctx.session, inIterCount);
                        }
                        if (maxYields !== null && totalYielded >= maxYields) break;
                        if (ssiTxId !== null) {
                            ssiManager.recordReadKey(ssiTxId, entry.key);
                        }
                        const row = fromStorageRow(entry.value);
                        row._meta = { key: entry.key, txId: entry.txId };
                        yield row;
                        totalYielded++;
                    }
                    continue;
                }

                overlayEntries.sort((a, b) => (a.key < b.key ? -1 : (a.key > b.key ? 1 : 0)));
                const lsmIter = ctx.lsm.scanVersioned(startKey, endKey, readTs);
                try {
                    // eslint-disable-next-line no-await-in-loop
                    let lsmNext = await lsmIter.next();
                    let lsmCurr = lsmNext.done ? null : lsmNext.value;
                    let ovIdx = 0;

                    while (lsmCurr !== null || ovIdx < overlayEntries.length) {
                        if ((++inIterCount & 0xff) === 0) {
                            // eslint-disable-next-line no-await-in-loop
                            await checkCancellationAndYield(ctx.session, inIterCount);
                        }
                        if (maxYields !== null && totalYielded >= maxYields) break;
                        const hasOv = ovIdx < overlayEntries.length;
                        if (!hasOv || (lsmCurr !== null && lsmCurr.key < overlayEntries[ovIdx].key)) {
                            if (ssiTxId !== null) {
                                ssiManager.recordReadKey(ssiTxId, lsmCurr.key);
                            }
                            const row = fromStorageRow(lsmCurr.value);
                            row._meta = { key: lsmCurr.key, txId: lsmCurr.txId };
                            yield row;
                            totalYielded++;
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
                                totalYielded++;
                            }
                        } else {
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
                                totalYielded++;
                            }
                        }
                    }
                } finally {
                    if (typeof lsmIter.return === 'function') {
                        // eslint-disable-next-line no-await-in-loop
                        await lsmIter.return();
                    }
                }
            }
            return;
        }

        // Mode A: O(1) Full Primary Key Point Lookup (single or composite)
        if (this.scanBounds.exactMatch) {
            let rawValues;
            if (Array.isArray(this.scanBounds.values)) {
                rawValues = this.scanBounds.values;
            } else if (Array.isArray(this.scanBounds.startValues)) {
                rawValues = this.scanBounds.startValues;
            } else {
                const single = this.scanBounds.value !== undefined
                    ? this.scanBounds.value
                    : this.scanBounds.startValue;
                rawValues = [single];
            }

            if (rawValues.length !== totalPkCols) {
                return;
            }

            const coercedValues = [];
            for (let i = 0; i < totalPkCols; i++) {
                const resolvedVal = resolveBound(rawValues[i], ctx.params);
                if (resolvedVal === null) {
                    return;
                }
                const coerced = coercePkBound(resolvedVal, this.pkColDefs[i], 'EQ', true);
                if (coerced.impossible) {
                    return;
                }
                coercedValues.push(coerced.value);
            }

            let encodedPk;
            try {
                encodedPk = encodeCompositePrimaryKey(coercedValues, this.pkColDefs);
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

        // Mode B: Ordered Primary Key Prefix / Range Scan
        const rawStartValues = Array.isArray(this.scanBounds.startValues)
            ? this.scanBounds.startValues
            : (this.scanBounds.startValue !== null && this.scanBounds.startValue !== undefined
                ? [this.scanBounds.startValue]
                : []);
        const rawEndValues = Array.isArray(this.scanBounds.endValues)
            ? this.scanBounds.endValues
            : (this.scanBounds.endValue !== null && this.scanBounds.endValue !== undefined
                ? [this.scanBounds.endValue]
                : []);
        const eqCount = this.scanBounds.eqCount ?? 0;

        const coercedStartValues = [];
        let effectiveStartInclusive = true;
        for (let i = 0; i < rawStartValues.length; i++) {
            const resolvedVal = resolveBound(rawStartValues[i], ctx.params);
            if (resolvedVal === null) {
                return;
            }
            const isPrefixEq = i < eqCount;
            const coerced = coercePkBound(
                resolvedVal,
                this.pkColDefs[i],
                isPrefixEq ? 'EQ' : 'LOWER',
                isPrefixEq ? true : (this.scanBounds.startInclusive !== false)
            );
            if (coerced.impossible) {
                return;
            }
            coercedStartValues.push(coerced.value);
            if (!isPrefixEq) {
                effectiveStartInclusive = coerced.inclusive;
            }
        }

        const coercedEndValues = [];
        let effectiveEndInclusive = true;
        for (let i = 0; i < rawEndValues.length; i++) {
            const resolvedVal = resolveBound(rawEndValues[i], ctx.params);
            if (resolvedVal === null) {
                return;
            }
            const isPrefixEq = i < eqCount;
            const coerced = coercePkBound(
                resolvedVal,
                this.pkColDefs[i],
                isPrefixEq ? 'EQ' : 'UPPER',
                isPrefixEq ? true : (this.scanBounds.endInclusive !== false)
            );
            if (coerced.impossible) {
                return;
            }
            coercedEndValues.push(coerced.value);
            if (!isPrefixEq) {
                effectiveEndInclusive = coerced.inclusive;
            }
        }

        // After k < totalPkCols encoded components sits '-' (inclusive lower / strict upper) and stepping
        // to '.' (strict lower / inclusive upper) excludes all longer string prefixes and trailing components.
        // After k === totalPkCols components, MVCC versions sit at '\x00<invTs>', bounded above by '\x01'.
        const sepFor = (count) => (count < totalPkCols ? COMPOSITE_PK_SEP : '');
        const sepNextFor = (count) => (count < totalPkCols ? COMPOSITE_PK_SEP_NEXT : MVCC_RANGE_END_SUFFIX);

        const { startKey: tableStartKey, endKey: tableEndKey } = buildRowScanRange(this.tableName, schemaName);
        let startKey = tableStartKey;
        let endKey = tableEndKey;

        try {
            if (coercedStartValues.length > 0) {
                const startEncoded = encodeCompositePrimaryKeyPrefix(
                    coercedStartValues,
                    this.pkColDefs,
                    totalPkCols
                );
                const startSuffix = effectiveStartInclusive
                    ? sepFor(coercedStartValues.length)
                    : sepNextFor(coercedStartValues.length);
                startKey = buildRowKey(this.tableName, `${startEncoded}${startSuffix}`, schemaName);
            }

            if (coercedEndValues.length > 0) {
                const endEncoded = encodeCompositePrimaryKeyPrefix(
                    coercedEndValues,
                    this.pkColDefs,
                    totalPkCols
                );
                const endSuffix = effectiveEndInclusive
                    ? sepNextFor(coercedEndValues.length)
                    : sepFor(coercedEndValues.length);
                endKey = buildRowKey(this.tableName, `${endEncoded}${endSuffix}`, schemaName);
            }
        } catch {
            return;
        }

        if (ssiTxId !== null && startKey < endKey) {
            ssiManager.recordIndexRange(ssiTxId, `pk:${schemaName}.${this.tableName}`, startKey, endKey);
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
            let iterCount = 0;
            checkCancellation(ctx.session);
            for await (const entry of ctx.lsm.scanVersioned(startKey, endKey, readTs)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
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
            let iterCount = 0;
            checkCancellation(ctx.session);

            while (lsmCurr !== null || ovIdx < overlayEntries.length) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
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
