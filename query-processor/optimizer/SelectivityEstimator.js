/**
 * Estimates predicate selectivity using histogram and MCV statistics from ANALYZE.
 *
 * Selectivity is a fraction [0, 1] representing the proportion of rows
 * expected to satisfy a predicate. When no statistics are available,
 * conservative defaults are used (aligned with PostgreSQL's defaults).
 */

import {
    compareValues,
    isDecimal,
    serializeKeyValue
} from '../../execution-engine/ValueUtils.js';

const DEFAULT_EQ_SELECTIVITY = 0.1;
const DEFAULT_RANGE_SELECTIVITY = 0.33;
const DEFAULT_BETWEEN_SELECTIVITY = 0.25;
const DEFAULT_LIKE_PREFIX_SELECTIVITY = 0.15;
const DEFAULT_IS_NULL_SELECTIVITY = 0.05;
const DEFAULT_NDISTINCT = 100;

/**
 * Looks up per-column statistics case-insensitively to handle both unquoted
 * lowercase and quoted mixed-case column identifiers.
 *
 * @param {Map<string, Object>|null|undefined} colStatsMap
 * @param {string} columnName
 * @returns {Object|undefined}
 */
function lookupColumnStats(colStatsMap, columnName) {
    if (!colStatsMap || !columnName) return undefined;
    return colStatsMap.get(columnName) ?? colStatsMap.get(columnName.toLowerCase());
}

/**
 * Estimate selectivity for a single classified predicate.
 *
 * @param {Object} predicate - Normalized predicate from Optimizer.classifyPredicate
 * @param {Map<string, { nullFrac: number, nDistinct: number, histogram: Array<*>, mcvs?: Array<{ value: *, freq: number }> }>} colStatsMap - Column stats for the table
 * @returns {number} Selectivity in [0, 1]
 */
export function estimatePredicateSelectivity(predicate, colStatsMap) {
    const stats = lookupColumnStats(colStatsMap, predicate.column);

    if (predicate.operator === 'IS_NULL') {
        if (!stats) {
            return DEFAULT_IS_NULL_SELECTIVITY;
        }
        return Math.max(0, Math.min(1, stats.nullFrac ?? 0));
    }

    if (predicate.operator === 'IN') {
        return estimateInListSelectivity(predicate, stats);
    }

    if (predicate.operator === 'BETWEEN') {
        return estimateBetweenSelectivity(predicate, stats);
    }

    if (predicate.operator === 'LIKE_PREFIX') {
        return estimateLikePrefixSelectivity(predicate, stats);
    }

    if (predicate.operator === 'EQ') {
        if (!stats) {
            return DEFAULT_EQ_SELECTIVITY;
        }
        return estimateEqualitySelectivity(stats, predicate.value, !predicate.isParameter);
    }

    if (!stats || !stats.histogram || stats.histogram.length === 0) {
        return DEFAULT_RANGE_SELECTIVITY;
    }

    // Comparison predicates cannot match NULL rows
    const nonNullFraction = Math.max(0, 1.0 - (stats.nullFrac || 0));

    let baseSel;
    switch (predicate.operator) {
        case 'LT':
        case 'LTE':
            baseSel = predicate.isParameter
                ? DEFAULT_RANGE_SELECTIVITY
                : estimateRangeSelectivity(predicate.value, stats, predicate.operator);
            break;
        case 'GT':
        case 'GTE':
            baseSel = predicate.isParameter
                ? DEFAULT_RANGE_SELECTIVITY
                : 1.0 - estimateRangeSelectivity(predicate.value, stats, predicate.operator === 'GT' ? 'LTE' : 'LT');
            break;
        default:
            return DEFAULT_RANGE_SELECTIVITY;
    }

    return Math.max(0, Math.min(1, baseSel * nonNullFraction));
}

/**
 * Equality selectivity using MCV frequencies when the literal matches a Most Common Value,
 * subtracting total MCV probability mass from the remaining non-null, non-MCV domain.
 *
 * @param {{ nullFrac?: number, nDistinct?: number, mcvs?: Array<{ value: *, freq: number }> }} stats
 * @param {*} [value] - Comparison literal (when known at planning time)
 * @param {boolean} [hasValue=false] - Whether `value` is a known non-parameter literal
 * @returns {number}
 */
function estimateEqualitySelectivity(stats, value = undefined, hasValue = false) {
    const nullFrac = Math.max(0, Math.min(1, stats.nullFrac || 0));
    const nonNullFrac = Math.max(0, 1.0 - nullFrac);
    if (nonNullFrac === 0) return 0;

    const mcvs = Array.isArray(stats.mcvs) ? stats.mcvs : [];
    const nd = stats.nDistinct > 0 ? stats.nDistinct : DEFAULT_NDISTINCT;

    if (hasValue && mcvs.length > 0) {
        const targetKey = serializeKeyValue(value);
        for (const mcv of mcvs) {
            if (serializeKeyValue(mcv.value) === targetKey) {
                return Math.max(0, Math.min(1, mcv.freq));
            }
        }
        const sumMcvFreq = mcvs.reduce((acc, m) => acc + (m.freq || 0), 0);
        const remainingFrac = Math.max(0, nonNullFrac - sumMcvFreq);
        const remainingDistinct = nd - mcvs.length;
        if (remainingDistinct <= 0 || remainingFrac <= 0) {
            // Every sampled value was captured in MCVs and the target is not among them.
            return Math.min(0.001, 0.5 / Math.max(nd, 10));
        }
        return Math.min(1.0, remainingFrac / remainingDistinct);
    }

    return Math.min(1.0, nonNullFrac / nd);
}

/**
 * Selectivity for `col IN (v1, v2, ...)` summing mutually exclusive distinct equality probabilities.
 *
 * @param {Object} predicate
 * @param {Object|undefined} stats
 * @returns {number}
 */
function estimateInListSelectivity(predicate, stats) {
    const values = Array.isArray(predicate.values) ? predicate.values : [];
    if (values.length === 0) return 0.0;

    const seenKeys = new Set();
    const distinctLiterals = [];
    let paramCount = 0;

    for (const v of values) {
        if (v && typeof v === 'object' && (v.type === 'BoundParameter' || v.type === 'PARAMETER')) {
            paramCount++;
        } else if (v !== null && v !== undefined) {
            const k = serializeKeyValue(v);
            if (!seenKeys.has(k)) {
                seenKeys.add(k);
                distinctLiterals.push(v);
            }
        }
    }

    const totalItems = distinctLiterals.length + paramCount;
    if (totalItems === 0) return 0.0;

    if (!stats) {
        return Math.min(0.95, totalItems * DEFAULT_EQ_SELECTIVITY);
    }

    const nonNullFrac = Math.max(0, 1.0 - (stats.nullFrac || 0));
    let sum = 0;
    for (const lit of distinctLiterals) {
        sum += estimateEqualitySelectivity(stats, lit, true);
    }
    if (paramCount > 0) {
        sum += paramCount * estimateEqualitySelectivity(stats, undefined, false);
    }
    return Math.max(0, Math.min(nonNullFrac, sum));
}

/**
 * Selectivity for `col BETWEEN low AND high` using histogram interpolation and equality fallback.
 *
 * @param {Object} predicate
 * @param {Object|undefined} stats
 * @returns {number}
 */
function estimateBetweenSelectivity(predicate, stats) {
    if (!stats || !stats.histogram || stats.histogram.length === 0) {
        return DEFAULT_BETWEEN_SELECTIVITY;
    }

    const nonNullFrac = Math.max(0, 1.0 - (stats.nullFrac || 0));
    if (predicate.isParameter) {
        return DEFAULT_BETWEEN_SELECTIVITY * nonNullFrac;
    }

    const cmp = compareValues(predicate.lowerValue, predicate.upperValue);
    if (cmp > 0) {
        return 0.0;
    }
    if (cmp === 0) {
        return estimateEqualitySelectivity(stats, predicate.lowerValue, true);
    }

    const hiFrac = estimateRangeSelectivity(predicate.upperValue, stats, 'LTE');
    const loFrac = estimateRangeSelectivity(predicate.lowerValue, stats, 'LT');
    const rangeSel = Math.max(0, Math.min(1, hiFrac - loFrac)) * nonNullFrac;
    return rangeSel;
}

/**
 * Selectivity for prefix `col LIKE 'prefix%'` derived from `[prefix, nextPrefix)` range bounds.
 *
 * @param {Object} predicate
 * @param {Object|undefined} stats
 * @returns {number}
 */
function estimateLikePrefixSelectivity(predicate, stats) {
    if (!predicate.hasWildcard) {
        if (!stats) return DEFAULT_EQ_SELECTIVITY;
        return estimateEqualitySelectivity(stats, predicate.prefix, true);
    }

    if (!stats || !stats.histogram || stats.histogram.length < 2) {
        return DEFAULT_LIKE_PREFIX_SELECTIVITY;
    }

    const nonNullFrac = Math.max(0, 1.0 - (stats.nullFrac || 0));
    const loFrac = estimateRangeSelectivity(predicate.prefix, stats, 'LT');
    const hiFrac = predicate.nextPrefix !== null && predicate.nextPrefix !== undefined
        ? estimateRangeSelectivity(predicate.nextPrefix, stats, 'LT')
        : 1.0;
    return Math.max(0, Math.min(1, hiFrac - loFrac)) * nonNullFrac;
}

/**
 * Range selectivity using binary search and equi-depth histogram bucket interpolation.
 * Estimates the fraction of non-null data that falls below the given value.
 *
 * @param {*} value - The comparison value
 * @param {{ histogram: Array<*> }} stats - Column statistics
 * @param {string} op - 'LT' or 'LTE'
 * @returns {number} Fraction of rows less than (or equal to) value
 */
function estimateRangeSelectivity(value, stats, op) {
    const boundaries = stats.histogram;
    if (!boundaries || boundaries.length === 0) return DEFAULT_RANGE_SELECTIVITY;
    if (boundaries.length === 1) {
        const cmp = compareValues(value, boundaries[0]);
        if (cmp < 0) return 0.0;
        if (cmp > 0) return 1.0;
        return op === 'LTE' ? 1.0 : 0.0;
    }

    const min = boundaries[0];
    const max = boundaries[boundaries.length - 1];

    const cmpMin = compareValues(value, min);
    if (cmpMin < 0) return 0.0;
    if (cmpMin === 0 && op === 'LT') return 0.0;

    const cmpMax = compareValues(value, max);
    if (cmpMax > 0 || (op === 'LTE' && cmpMax === 0)) return 1.0;
    if (cmpMax === 0 && op === 'LT') {
        // Value equals max but strictly less than — almost all rows
        return (boundaries.length - 2) / (boundaries.length - 1);
    }

    // Binary search for the bucket [boundaries[mid], boundaries[mid + 1]] containing value.
    const numBuckets = boundaries.length - 1;
    let low = 0;
    let high = numBuckets - 1;

    while (low <= high) {
        const mid = (low + high) >>> 1;
        const lo = boundaries[mid];
        const hi = boundaries[mid + 1];

        const cmpLo = compareValues(value, lo);
        if (cmpLo < 0) {
            high = mid - 1;
            continue;
        }
        const cmpHi = compareValues(value, hi);
        if (cmpHi > 0) {
            low = mid + 1;
            continue;
        }

        const bucketFraction = interpolate(value, lo, hi);
        return (mid + bucketFraction) / numBuckets;
    }

    return DEFAULT_RANGE_SELECTIVITY;
}

/**
 * Estimate combined selectivity for a full condition expression tree.
 * Handles AND/OR conjunctions recursively.
 *
 * @param {Object} condition - Bound expression tree
 * @param {Map<string, { nullFrac: number, nDistinct: number, histogram: Array<*>, mcvs?: Array<{ value: *, freq: number }> }>} colStatsMap
 * @param {Function} classifyFn - Optimizer.classifyPredicate bound method
 * @returns {number} Combined selectivity in [0, 1]
 */
export function estimateConditionSelectivity(condition, colStatsMap, classifyFn) {
    if (!condition) return 1.0;

    if (condition.type === 'BoundBinaryExpression' && condition.operator === 'AND') {
        const left = estimateConditionSelectivity(condition.left, colStatsMap, classifyFn);
        const right = estimateConditionSelectivity(condition.right, colStatsMap, classifyFn);
        return left * right;
    }

    if (condition.type === 'BoundBinaryExpression' && condition.operator === 'OR') {
        const left = estimateConditionSelectivity(condition.left, colStatsMap, classifyFn);
        const right = estimateConditionSelectivity(condition.right, colStatsMap, classifyFn);
        return left + right - (left * right);
    }

    const pred = classifyFn(condition);
    if (pred) {
        return estimatePredicateSelectivity(pred, colStatsMap);
    }

    return DEFAULT_RANGE_SELECTIVITY;
}

/**
 * Converts numeric values (number, BigInt, Decimal) to a finite JS number for bucket interpolation.
 *
 * @param {*} val
 * @returns {number|null}
 */
function toNumericForInterpolation(val) {
    if (typeof val === 'number') return Number.isFinite(val) ? val : null;
    if (typeof val === 'bigint') {
        const n = Number(val);
        return Number.isFinite(n) ? n : null;
    }
    if (isDecimal(val)) {
        const n = val.toNumber();
        return Number.isFinite(n) ? n : null;
    }
    return null;
}

/**
 * Linear interpolation within a histogram bucket. Handles numeric types (number, BigInt, Decimal)
 * and lexicographically ordered strings/temporal/UUID representations.
 *
 * @param {*} value
 * @param {*} lo - Bucket lower bound
 * @param {*} hi - Bucket upper bound
 * @returns {number} Fraction within [0, 1]
 */
function interpolate(value, lo, hi) {
    const nVal = toNumericForInterpolation(value);
    const nLo = toNumericForInterpolation(lo);
    const nHi = toNumericForInterpolation(hi);
    if (nVal !== null && nLo !== null && nHi !== null) {
        if (nHi === nLo) return 0.5;
        return Math.max(0, Math.min(1, (nVal - nLo) / (nHi - nLo)));
    }

    const sVal = String(value);
    const sLo = String(lo);
    const sHi = String(hi);
    if (sHi === sLo) return 0.5;
    if (sVal <= sLo) return 0.0;
    if (sVal >= sHi) return 1.0;

    // Interpolate at the first differing character so strings with shared prefixes estimate accurately.
    const maxLen = Math.max(sLo.length, sHi.length, sVal.length);
    for (let i = 0; i < maxLen; i++) {
        const loCode = i < sLo.length ? sLo.charCodeAt(i) : 0;
        const hiCode = i < sHi.length ? sHi.charCodeAt(i) : 0;
        if (loCode !== hiCode) {
            const valCode = i < sVal.length ? sVal.charCodeAt(i) : 0;
            return Math.max(0, Math.min(1, (valCode - loCode) / (hiCode - loCode)));
        }
    }
    return 0.5;
}
