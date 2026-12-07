import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import {
    Decimal,
    TimestampValue,
    isDecimal,
    isNumeric,
    isDate,
    isInterval,
    isTemporal,
    compareValues,
    serializeKeyValue,
    addIntervalToTemporal,
    addDaysToDate
} from '../../execution-engine/ValueUtils.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { PhysicalNode } from './PhysicalNode.js';
import { PhysicalFilter } from './PhysicalFilter.js';

const EPOCH_COMPARISON_TS = new TimestampValue('2000-01-01T00:00:00');

/**
 * Converts a numeric runtime value to a `Decimal` instance for exact window aggregation.
 * @param {*} val
 * @returns {Decimal}
 */
function toDecimal(val) {
    if (isDecimal(val)) return val;
    if (typeof val === 'bigint') return new Decimal(val.toString());
    return new Decimal(val);
}

/**
 * Coerces an evaluated window function integer parameter (`NTILE`, `LAG`/`LEAD` offset,
 * `NTH_VALUE` position, or `ROWS` frame offset) to a validated `bigint`, throwing SQLSTATE `22023`
 * on non-integer, negative, or non-positive values per constraint flags.
 *
 * @param {*} val - Evaluated runtime value
 * @param {string} contextName - Function or frame name for error messages
 * @param {{ allowZero?: boolean, allowNegative?: boolean }} [opts]
 * @returns {bigint|null}
 */
function coerceWindowInt(val, contextName, { allowZero = false, allowNegative = false } = {}) {
    if (val === null || val === undefined) {
        return null;
    }
    let big;
    if (isDecimal(val)) {
        if (!val.isFinite() || !val.isInteger()) {
            throw new ValidationError(`argument of ${contextName} must be an integer`, '22023');
        }
        big = BigInt(val.toFixed(0));
    } else if (typeof val === 'bigint') {
        big = val;
    } else if (typeof val === 'number') {
        if (!Number.isFinite(val) || !Number.isInteger(val)) {
            throw new ValidationError(`argument of ${contextName} must be an integer`, '22023');
        }
        big = BigInt(val);
    } else {
        throw new ValidationError(`argument of ${contextName} must be an integer`, '22023');
    }

    if (!allowNegative && big < 0n) {
        throw new ValidationError(`${contextName} argument must not be negative`, '22023');
    }
    if (!allowZero && big <= 0n) {
        throw new ValidationError(`${contextName} argument must be greater than zero`, '22023');
    }
    return big;
}

/**
 * Validates and normalizes a `ROWS` or `RANGE` frame offset expression upfront.
 * @param {*} val - Evaluated frame offset
 * @param {'ROWS'|'RANGE'} mode
 * @returns {*} Validated offset (`number`/`bigint` for ROWS, `Decimal`/`IntervalValue` for RANGE)
 */
function validateFrameOffset(val, mode) {
    if (val === null || val === undefined) {
        throw new ValidationError(`argument of ${mode} must not be null`, '22023');
    }
    if (mode === 'ROWS') {
        const big = coerceWindowInt(val, 'ROWS', { allowZero: true, allowNegative: false });
        return big > BigInt(Number.MAX_SAFE_INTEGER) ? Number.MAX_SAFE_INTEGER : Number(big);
    }
    if (isInterval(val)) {
        const shifted = addIntervalToTemporal(EPOCH_COMPARISON_TS, val, 1);
        if (compareValues(shifted, EPOCH_COMPARISON_TS) < 0) {
            throw new ValidationError('argument of RANGE must not be negative', '22023');
        }
        return val;
    }
    if (isNumeric(val)) {
        if ((typeof val === 'number' && !Number.isFinite(val)) || (isDecimal(val) && !val.isFinite())) {
            throw new ValidationError('argument of RANGE must be finite', '22023');
        }
        if (compareValues(val, 0) < 0) {
            throw new ValidationError('argument of RANGE must not be negative', '22023');
        }
        return val;
    }
    throw new ValidationError(`invalid argument for ${mode} frame`, '22023');
}

/**
 * Computes `baseVal + sign * offsetVal` for `RANGE` offset frame boundary lookups.
 * @param {*} baseVal - Current row ORDER BY key value (non-null)
 * @param {*} offsetVal - Validated non-negative numeric or interval offset
 * @param {1|-1} sign - +1 or -1
 * @returns {*}
 */
function addRangeOffset(baseVal, offsetVal, sign) {
    if (isInterval(offsetVal)) {
        if (!isTemporal(baseVal)) {
            throw new ValidationError('RANGE interval offset requires a temporal ORDER BY column', '42804');
        }
        return addIntervalToTemporal(baseVal, offsetVal, sign);
    }
    if (isDate(baseVal) && isNumeric(offsetVal)) {
        return addDaysToDate(baseVal, sign * Number(offsetVal));
    }
    if (isNumeric(baseVal) && isNumeric(offsetVal)) {
        return toDecimal(baseVal).plus(toDecimal(offsetVal).times(sign));
    }
    throw new ValidationError('RANGE offset is incompatible with ORDER BY column type', '42804');
}

/**
 * Checks whether two pre-evaluated ORDER BY key arrays are peers (tie on every sort key,
 * treating NULL == NULL).
 * @param {Array<*>} keysA
 * @param {Array<*>} keysB
 * @param {number} keyCount
 * @returns {boolean}
 */
function arePeers(keysA, keysB, keyCount) {
    for (let k = 0; k < keyCount; k++) {
        const a = keysA[k];
        const b = keysB[k];
        const aNull = a === null || a === undefined;
        const bNull = b === null || b === undefined;
        if (aNull && bNull) continue;
        if (aNull || bNull) return false;
        if (compareValues(a, b) !== 0) return false;
    }
    return true;
}

/**
 * Physical window function evaluation operator.
 * Processes pre-sorted partitions in streaming fashion (one partition in memory at a time),
 * supporting ranking (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`), navigation (`LAG`, `LEAD`,
 * `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`), and windowed aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`)
 * with `FILTER (WHERE ...)`, `ROWS` and `RANGE` frames, and PostgreSQL default peer-tie semantics.
 */
export class PhysicalWindowAgg extends PhysicalNode {
    /**
     * @param {PhysicalNode|null} input - Child physical operator (usually pre-sorted by partitionBy + maxOrderBy)
     * @param {Array<Object>} windowSpecs - Deduplicated window function specs in this stage
     * @param {Array<Object>} [partitionBy=[]] - Shared partition key expressions
     * @param {Array<Object>} [maxOrderBy=[]] - Maximal ORDER BY prefix for this stage
     */
    constructor(input, windowSpecs, partitionBy = [], maxOrderBy = []) {
        super('PhysicalWindowAgg', input ? [input] : []);
        this.windowSpecs = windowSpecs || [];
        this.partitionBy = partitionBy || [];
        this.maxOrderBy = maxOrderBy || [];
        this.lastExecutionStats = null;
    }

    /**
     * Evaluates one bound expression against a base row (sync or async when needed).
     * @param {Object} expr
     * @param {*} evalRow
     * @param {Object} ctx
     * @param {boolean} needsAsync
     * @returns {Promise<*>}
     * @private
     */
    async _eval(expr, evalRow, ctx, needsAsync) {
        if (needsAsync && ctx.subqueryExecutor) {
            return await evaluateExpressionAsync(
                ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
            );
        }
        return evaluateExpression(
            ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
            ctx.fromClause, false, ctx.session, ctx.params
        );
    }

    /**
     * Evaluates and validates static `ROWS` / `RANGE` frame offsets for all specs in this stage.
     * @param {Object} ctx
     * @returns {Promise<Array<{ mode: string, startType: string, startOffset: *, endType: string, endOffset: * }>>}
     * @private
     */
    async _resolveFrameSpecs(ctx) {
        const resolved = [];
        for (const spec of this.windowSpecs) {
            const frame = spec.frame || {
                mode: 'RANGE',
                start: { type: 'UNBOUNDED_PRECEDING' },
                end: spec.orderBy.length > 0 ? { type: 'CURRENT_ROW' } : { type: 'UNBOUNDED_FOLLOWING' }
            };
            const mode = frame.mode || 'RANGE';
            const startType = frame.start?.type || 'UNBOUNDED_PRECEDING';
            const endType = frame.end?.type || 'CURRENT_ROW';
            let startOffset = null;
            let endOffset = null;
            if (startType === 'PRECEDING' || startType === 'FOLLOWING') {
                // eslint-disable-next-line no-await-in-loop
                const rawStart = await this._eval(frame.start.offset, {}, ctx, spec.hasAsync);
                startOffset = validateFrameOffset(rawStart, mode);
            }
            if (endType === 'PRECEDING' || endType === 'FOLLOWING') {
                // eslint-disable-next-line no-await-in-loop
                const rawEnd = await this._eval(frame.end.offset, {}, ctx, spec.hasAsync);
                endOffset = validateFrameOffset(rawEnd, mode);
            }
            resolved.push({ mode, startType, startOffset, endType, endOffset });
        }
        return resolved;
    }

    /**
     * Computes peer-group boundaries (`peerStarts[i]`, `peerEnds[i]`) for each row in `partition`
     * with respect to `keyCount` leading ORDER BY keys.
     * @param {Array<Array<*>>} orderKeys
     * @param {number} keyCount
     * @returns {{ peerStarts: Int32Array, peerEnds: Int32Array }}
     * @private
     */
    _computePeerBounds(orderKeys, keyCount) {
        const n = orderKeys.length;
        const peerStarts = new Int32Array(n);
        const peerEnds = new Int32Array(n);
        if (n === 0) {
            return { peerStarts, peerEnds };
        }
        if (keyCount === 0) {
            peerStarts.fill(0);
            peerEnds.fill(n - 1);
            return { peerStarts, peerEnds };
        }
        let groupStart = 0;
        for (let i = 1; i <= n; i++) {
            if (i === n || !arePeers(orderKeys[i - 1], orderKeys[i], keyCount)) {
                for (let j = groupStart; j < i; j++) {
                    peerStarts[j] = groupStart;
                    peerEnds[j] = i - 1;
                }
                groupStart = i;
            }
        }
        return { peerStarts, peerEnds };
    }

    /**
     * Computes `[frameStart, frameEnd]` inclusive indices for each row `0..n-1` for a single
     * window spec's frame configuration. Returns `frameStart > frameEnd` for empty frames.
     * @param {number} n
     * @param {Object} spec
     * @param {{ mode: string, startType: string, startOffset: *, endType: string, endOffset: * }} frameSpec
     * @param {Array<Array<*>>} orderKeys
     * @param {Int32Array} peerStarts
     * @param {Int32Array} peerEnds
     * @returns {{ starts: Int32Array, ends: Int32Array }}
     * @private
     */
    _computeRowFrames(n, spec, frameSpec, orderKeys, peerStarts, peerEnds) {
        const starts = new Int32Array(n);
        const ends = new Int32Array(n);
        const { mode, startType, startOffset, endType, endOffset } = frameSpec;

        if (mode === 'ROWS') {
            for (let i = 0; i < n; i++) {
                let rawStart;
                if (startType === 'UNBOUNDED_PRECEDING') rawStart = 0;
                else if (startType === 'CURRENT_ROW') rawStart = i;
                else if (startType === 'PRECEDING') rawStart = i - startOffset;
                else rawStart = i + startOffset;

                let rawEnd;
                if (endType === 'UNBOUNDED_FOLLOWING') rawEnd = n - 1;
                else if (endType === 'CURRENT_ROW') rawEnd = i;
                else if (endType === 'PRECEDING') rawEnd = i - endOffset;
                else rawEnd = i + endOffset;

                if (rawStart > rawEnd || rawEnd < 0 || rawStart >= n) {
                    starts[i] = 1;
                    ends[i] = 0;
                } else {
                    starts[i] = Math.max(0, rawStart);
                    ends[i] = Math.min(n - 1, rawEnd);
                }
            }
            return { starts, ends };
        }

        // RANGE without numeric/interval offsets resolves purely from peer boundaries
        const hasOffset = startType === 'PRECEDING' || startType === 'FOLLOWING' ||
            endType === 'PRECEDING' || endType === 'FOLLOWING';
        if (!hasOffset) {
            for (let i = 0; i < n; i++) {
                const s = startType === 'UNBOUNDED_PRECEDING' ? 0 : peerStarts[i];
                const e = endType === 'UNBOUNDED_FOLLOWING' ? n - 1 : peerEnds[i];
                starts[i] = s;
                ends[i] = e;
            }
            return { starts, ends };
        }

        const orderItem = spec.orderBy[0];
        const desc = (orderItem.direction || orderItem.order || 'ASC').toUpperCase() === 'DESC';
        const nullsFirst = (orderItem.nullsOrder || (desc ? 'FIRST' : 'LAST')).toUpperCase() === 'FIRST';

        // Locate contiguous non-null slice [nnStart, nnEnd] inside the sorted partition
        let nnStart = 0;
        let nnEnd = n - 1;
        if (nullsFirst) {
            while (nnStart < n && (orderKeys[nnStart][0] === null || orderKeys[nnStart][0] === undefined)) {
                nnStart++;
            }
        } else {
            while (nnEnd >= 0 && (orderKeys[nnEnd][0] === null || orderKeys[nnEnd][0] === undefined)) {
                nnEnd--;
            }
        }

        const findStartBound = (targetVal) => {
            let lo = nnStart;
            let hi = nnEnd + 1;
            while (lo < hi) {
                const mid = (lo + hi) >> 1;
                const cmp = compareValues(orderKeys[mid][0], targetVal);
                const satisfies = desc ? (cmp <= 0) : (cmp >= 0);
                if (satisfies) hi = mid;
                else lo = mid + 1;
            }
            return lo;
        };

        const findEndBound = (targetVal) => {
            let lo = nnStart - 1;
            let hi = nnEnd;
            while (lo < hi) {
                const mid = (lo + hi + 1) >> 1;
                const cmp = compareValues(orderKeys[mid][0], targetVal);
                const satisfies = desc ? (cmp >= 0) : (cmp <= 0);
                if (satisfies) lo = mid;
                else hi = mid - 1;
            }
            return lo;
        };

        for (let i = 0; i < n; i++) {
            const keyVal = orderKeys[i][0];
            if (keyVal === null || keyVal === undefined) {
                starts[i] = startType === 'UNBOUNDED_PRECEDING' ? 0 : peerStarts[i];
                ends[i] = endType === 'UNBOUNDED_FOLLOWING' ? n - 1 : peerEnds[i];
                continue;
            }

            let rawStart;
            if (startType === 'UNBOUNDED_PRECEDING') {
                rawStart = 0;
            } else if (startType === 'CURRENT_ROW') {
                rawStart = peerStarts[i];
            } else {
                const sign = startType === 'PRECEDING' ? (desc ? 1 : -1) : (desc ? -1 : 1);
                const target = addRangeOffset(keyVal, startOffset, sign);
                rawStart = findStartBound(target);
            }

            let rawEnd;
            if (endType === 'UNBOUNDED_FOLLOWING') {
                rawEnd = n - 1;
            } else if (endType === 'CURRENT_ROW') {
                rawEnd = peerEnds[i];
            } else {
                const sign = endType === 'PRECEDING' ? (desc ? 1 : -1) : (desc ? -1 : 1);
                const target = addRangeOffset(keyVal, endOffset, sign);
                rawEnd = findEndBound(target);
            }

            if (rawStart > rawEnd || rawEnd < 0 || rawStart >= n) {
                starts[i] = 1;
                ends[i] = 0;
            } else {
                starts[i] = Math.max(0, rawStart);
                ends[i] = Math.min(n - 1, rawEnd);
            }
        }

        return { starts, ends };
    }

    /**
     * Evaluates every window function in `this.windowSpecs` over one materialized partition
     * and yields wrapped `{ _windowRow: true, baseRow, _windowResults }` rows in arrival order.
     * @param {Array<{ baseRow: *, evalRow: *, existingResults: Map|null }>} partition
     * @param {Array<Object>} resolvedFrames
     * @param {Object} ctx
     * @param {{ count: number }} iterRef
     * @private
     */
    async *_processPartition(partition, resolvedFrames, ctx, iterRef) {
        const n = partition.length;
        if (n === 0) return;

        // Pre-evaluate maximal ORDER BY keys once per row when any spec defines ORDER BY
        const maxOrderLen = this.maxOrderBy.length;
        const orderKeys = new Array(n);
        if (maxOrderLen > 0) {
            const orderHasAsync = this.windowSpecs.some(s => s.hasAsync);
            for (let i = 0; i < n; i++) {
                if ((++iterRef.count & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterRef.count);
                }
                const keys = new Array(maxOrderLen);
                for (let k = 0; k < maxOrderLen; k++) {
                    // eslint-disable-next-line no-await-in-loop
                    keys[k] = await this._eval(this.maxOrderBy[k].expression, partition[i].evalRow, ctx, orderHasAsync);
                }
                orderKeys[i] = keys;
            }
        }

        const peerCache = new Map();
        const getPeers = (keyCount) => {
            let entry = peerCache.get(keyCount);
            if (!entry) {
                entry = this._computePeerBounds(orderKeys, keyCount);
                peerCache.set(keyCount, entry);
            }
            return entry;
        };

        const perRowResults = Array.from({ length: n }, (_, i) =>
            partition[i].existingResults ? new Map(partition[i].existingResults) : new Map()
        );

        for (let sIdx = 0; sIdx < this.windowSpecs.length; sIdx++) {
            const spec = this.windowSpecs[sIdx];
            const fn = spec.functionName;
            const frameSpec = resolvedFrames[sIdx];
            const { peerStarts, peerEnds } = getPeers(spec.orderBy.length);

            if (fn === 'ROW_NUMBER') {
                for (let i = 0; i < n; i++) {
                    perRowResults[i].set(spec.key, BigInt(i + 1));
                }
                continue;
            }

            if (fn === 'RANK') {
                for (let i = 0; i < n; i++) {
                    perRowResults[i].set(spec.key, BigInt(peerStarts[i] + 1));
                }
                continue;
            }

            if (fn === 'DENSE_RANK') {
                let dense = 0n;
                for (let i = 0; i < n; i++) {
                    if (i === 0 || peerStarts[i] !== peerStarts[i - 1]) {
                        dense += 1n;
                    }
                    perRowResults[i].set(spec.key, dense);
                }
                continue;
            }

            if (fn === 'NTILE') {
                for (let i = 0; i < n; i++) {
                    if ((++iterRef.count & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterRef.count);
                    }
                    // eslint-disable-next-line no-await-in-loop
                    const rawN = await this._eval(spec.args[0], partition[i].evalRow, ctx, spec.hasAsync);
                    const bucketsBig = coerceWindowInt(rawN, 'NTILE', { allowZero: false, allowNegative: false });
                    if (bucketsBig === null) {
                        perRowResults[i].set(spec.key, null);
                        continue;
                    }
                    const nBig = BigInt(n);
                    if (bucketsBig >= nBig) {
                        perRowResults[i].set(spec.key, BigInt(i + 1));
                    } else {
                        const b = Number(bucketsBig);
                        const baseSize = Math.floor(n / b);
                        const remainder = n % b;
                        const largerRows = remainder * (baseSize + 1);
                        const bucket = i < largerRows
                            ? Math.floor(i / (baseSize + 1)) + 1
                            : remainder + Math.floor((i - largerRows) / baseSize) + 1;
                        perRowResults[i].set(spec.key, BigInt(bucket));
                    }
                }
                continue;
            }

            if (fn === 'LAG' || fn === 'LEAD') {
                const stepDir = fn === 'LAG' ? -1 : 1;
                for (let i = 0; i < n; i++) {
                    if ((++iterRef.count & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterRef.count);
                    }
                    let offsetVal = 1;
                    if (spec.args.length >= 2) {
                        // eslint-disable-next-line no-await-in-loop
                        const rawOff = await this._eval(spec.args[1], partition[i].evalRow, ctx, spec.hasAsync);
                        const offBig = coerceWindowInt(rawOff, fn, { allowZero: true, allowNegative: false });
                        if (offBig === null) {
                            perRowResults[i].set(spec.key, null);
                            continue;
                        }
                        offsetVal = offBig > BigInt(n) ? n + 1 : Number(offBig);
                    }
                    const targetIdx = i + stepDir * offsetVal;
                    if (targetIdx >= 0 && targetIdx < n) {
                        // eslint-disable-next-line no-await-in-loop
                        const val = await this._eval(spec.args[0], partition[targetIdx].evalRow, ctx, spec.hasAsync);
                        perRowResults[i].set(spec.key, val === undefined ? null : val);
                    } else if (spec.args.length >= 3) {
                        // eslint-disable-next-line no-await-in-loop
                        const defVal = await this._eval(spec.args[2], partition[i].evalRow, ctx, spec.hasAsync);
                        perRowResults[i].set(spec.key, defVal === undefined ? null : defVal);
                    } else {
                        perRowResults[i].set(spec.key, null);
                    }
                }
                continue;
            }

            const { starts, ends } = this._computeRowFrames(n, spec, frameSpec, orderKeys, peerStarts, peerEnds);

            if (fn === 'FIRST_VALUE' || fn === 'LAST_VALUE' || fn === 'NTH_VALUE') {
                for (let i = 0; i < n; i++) {
                    if ((++iterRef.count & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterRef.count);
                    }
                    const fs = starts[i];
                    const fe = ends[i];
                    if (fs > fe) {
                        perRowResults[i].set(spec.key, null);
                        continue;
                    }
                    let targetIdx;
                    if (fn === 'FIRST_VALUE') {
                        targetIdx = fs;
                    } else if (fn === 'LAST_VALUE') {
                        targetIdx = fe;
                    } else {
                        // eslint-disable-next-line no-await-in-loop
                        const rawNth = await this._eval(spec.args[1], partition[i].evalRow, ctx, spec.hasAsync);
                        const nthBig = coerceWindowInt(rawNth, 'NTH_VALUE', { allowZero: false, allowNegative: false });
                        if (nthBig === null) {
                            perRowResults[i].set(spec.key, null);
                            continue;
                        }
                        if (nthBig > BigInt(fe - fs + 1)) {
                            perRowResults[i].set(spec.key, null);
                            continue;
                        }
                        targetIdx = fs + Number(nthBig) - 1;
                    }
                    // eslint-disable-next-line no-await-in-loop
                    const val = await this._eval(spec.args[0], partition[targetIdx].evalRow, ctx, spec.hasAsync);
                    perRowResults[i].set(spec.key, val === undefined ? null : val);
                }
                continue;
            }

            // Window aggregates: COUNT, SUM, AVG, MIN, MAX (with optional FILTER (WHERE ...))
            const filterPassed = new Uint8Array(n);
            const argVals = new Array(n);
            for (let i = 0; i < n; i++) {
                if ((++iterRef.count & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterRef.count);
                }
                if (spec.filter) {
                    // eslint-disable-next-line no-await-in-loop
                    const fv = await this._eval(spec.filter, partition[i].evalRow, ctx, spec.hasAsync);
                    filterPassed[i] = fv === true ? 1 : 0;
                } else {
                    filterPassed[i] = 1;
                }
                if (filterPassed[i] && !spec.isStar) {
                    // eslint-disable-next-line no-await-in-loop
                    const v = await this._eval(spec.args[0], partition[i].evalRow, ctx, spec.hasAsync);
                    if (v !== null && v !== undefined && (fn === 'SUM' || fn === 'AVG') && !isNumeric(v)) {
                        throw new ValidationError(`${fn} requires numeric values`);
                    }
                    argVals[i] = v === undefined ? null : v;
                } else {
                    argVals[i] = null;
                }
            }

            if (fn === 'COUNT' || fn === 'SUM' || fn === 'AVG') {
                const prefixCount = new Int32Array(n + 1);
                const needsSum = fn === 'SUM' || fn === 'AVG';
                const prefixSum = needsSum ? new Array(n + 1) : null;
                if (prefixSum) prefixSum[0] = new Decimal(0);
                let hasNonFinite = false;

                for (let i = 0; i < n; i++) {
                    const contributes = filterPassed[i] && (spec.isStar || argVals[i] !== null);
                    prefixCount[i + 1] = prefixCount[i] + (contributes ? 1 : 0);
                    if (prefixSum) {
                        if (contributes) {
                            const dec = toDecimal(argVals[i]);
                            if (!dec.isFinite()) hasNonFinite = true;
                            prefixSum[i + 1] = hasNonFinite ? null : prefixSum[i].plus(dec);
                        } else {
                            prefixSum[i + 1] = hasNonFinite ? null : prefixSum[i];
                        }
                    }
                }

                for (let i = 0; i < n; i++) {
                    const fs = starts[i];
                    const fe = ends[i];
                    if (fs > fe) {
                        perRowResults[i].set(spec.key, fn === 'COUNT' ? 0n : null);
                        continue;
                    }
                    const cnt = prefixCount[fe + 1] - prefixCount[fs];
                    if (fn === 'COUNT') {
                        perRowResults[i].set(spec.key, BigInt(cnt));
                    } else if (cnt === 0) {
                        perRowResults[i].set(spec.key, null);
                    } else {
                        let sum;
                        if (hasNonFinite) {
                            sum = new Decimal(0);
                            for (let r = fs; r <= fe; r++) {
                                if (filterPassed[r] && argVals[r] !== null) {
                                    sum = sum.plus(toDecimal(argVals[r]));
                                }
                            }
                        } else {
                            sum = prefixSum[fe + 1].minus(prefixSum[fs]);
                        }
                        perRowResults[i].set(spec.key, fn === 'SUM' ? sum : sum.dividedBy(cnt));
                    }
                }
                continue;
            }

            // MIN / MAX via monotonic sliding-window deque (falls back to direct scan on non-monotonic jumps)
            const isMin = fn === 'MIN';
            const deque = [];
            let dequeHead = 0;
            let addedUpTo = -1;
            let prevStart = -1;

            for (let i = 0; i < n; i++) {
                if ((++iterRef.count & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterRef.count);
                }
                const fs = starts[i];
                const fe = ends[i];
                if (fs > fe) {
                    perRowResults[i].set(spec.key, null);
                    continue;
                }

                if (fs < prevStart || fe < addedUpTo) {
                    deque.length = 0;
                    dequeHead = 0;
                    addedUpTo = fs - 1;
                }

                while (addedUpTo < fe) {
                    addedUpTo++;
                    if (filterPassed[addedUpTo] && argVals[addedUpTo] !== null) {
                        const val = argVals[addedUpTo];
                        while (deque.length > dequeHead) {
                            const tailVal = argVals[deque[deque.length - 1]];
                            const cmp = compareValues(val, tailVal);
                            if (isMin ? cmp <= 0 : cmp >= 0) {
                                deque.pop();
                            } else {
                                break;
                            }
                        }
                        deque.push(addedUpTo);
                    }
                }

                while (dequeHead < deque.length && deque[dequeHead] < fs) {
                    dequeHead++;
                }
                if (dequeHead > 64 && dequeHead * 2 >= deque.length) {
                    deque.splice(0, dequeHead);
                    dequeHead = 0;
                }

                prevStart = fs;
                perRowResults[i].set(spec.key, dequeHead < deque.length ? argVals[deque[dequeHead]] : null);
            }
        }

        for (let i = 0; i < n; i++) {
            if ((++iterRef.count & 0xff) === 0) {
                // eslint-disable-next-line no-await-in-loop
                await checkCancellationAndYield(ctx.session, iterRef.count);
            }
            yield {
                _windowRow: true,
                baseRow: partition[i].baseRow,
                _windowResults: perRowResults[i]
            };
        }
    }

    /**
     * Streams pre-sorted rows, groups contiguous partitions, evaluates all window specs per partition,
     * and yields wrapped rows preserving input order.
     * @param {Object} ctx - Execution context
     * @yields {{ _windowRow: true, baseRow: *, _windowResults: Map<string, *> }}
     */
    async *execute(ctx) {
        const resolvedFrames = await this._resolveFrameSpecs(ctx);
        const partHasAsync = this.windowSpecs.some(s => s.hasAsync);
        const iterRef = { count: 0 };
        let inputRows = 0;
        let partitionCount = 0;

        checkCancellation(ctx.session);

        const sourceStream = this.children[0]
            ? this.children[0].execute(ctx)
            : (async function* singleEmptyRow() { yield []; }());

        let currentPartition = [];
        let hasCurrentPartKey = false;
        let currentPartKey = null;

        for await (const row of sourceStream) {
            if ((++iterRef.count & 0xff) === 0) {
                await checkCancellationAndYield(ctx.session, iterRef.count);
            }
            inputRows += 1;

            const baseRow = (row && row._windowRow) ? row.baseRow : row;
            const existingResults = (row && row._windowRow && row._windowResults instanceof Map)
                ? row._windowResults
                : null;
            const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, baseRow, ctx);

            let partKey = '';
            if (this.partitionBy.length > 0) {
                const keyVals = new Array(this.partitionBy.length);
                for (let p = 0; p < this.partitionBy.length; p++) {
                    // eslint-disable-next-line no-await-in-loop
                    keyVals[p] = await this._eval(this.partitionBy[p], evalRow, ctx, partHasAsync);
                }
                partKey = serializeKeyValue(keyVals);
            }

            if (hasCurrentPartKey && partKey !== currentPartKey) {
                partitionCount += 1;
                yield* this._processPartition(currentPartition, resolvedFrames, ctx, iterRef);
                currentPartition = [];
            }

            hasCurrentPartKey = true;
            currentPartKey = partKey;
            currentPartition.push({ baseRow, evalRow, existingResults });
        }

        if (currentPartition.length > 0) {
            partitionCount += 1;
            yield* this._processPartition(currentPartition, resolvedFrames, ctx, iterRef);
        }

        this.lastExecutionStats = {
            inputRows,
            partitionCount,
            windowCount: this.windowSpecs.length
        };
    }

    toString() {
        const names = this.windowSpecs.map(w => w.functionName).join(', ');
        return `WindowAgg [${names}]`;
    }
}
