/**
 * Estimates predicate selectivity using histogram statistics from ANALYZE.
 *
 * Selectivity is a fraction [0, 1] representing the proportion of rows
 * expected to satisfy a predicate. When no statistics are available,
 * conservative defaults are used (aligned with PostgreSQL's defaults).
 */

const DEFAULT_EQ_SELECTIVITY = 0.1;
const DEFAULT_RANGE_SELECTIVITY = 0.33;
const DEFAULT_NDISTINCT = 100;

/**
 * Estimate selectivity for a single classified predicate.
 *
 * @param {{ column: string, operator: string, value: * }} predicate - Normalized predicate from Optimizer.classifyPredicate
 * @param {Map<string, { nullFrac: number, nDistinct: number, histogram: Array<number|string> }>} colStatsMap - Column stats for the table
 * @returns {number} Selectivity in [0, 1]
 */
export function estimatePredicateSelectivity(predicate, colStatsMap) {
    const stats = colStatsMap.get(predicate.column.toLowerCase());
    if (!stats || !stats.histogram || stats.histogram.length === 0) {
        return predicate.operator === 'EQ' ? DEFAULT_EQ_SELECTIVITY : DEFAULT_RANGE_SELECTIVITY;
    }

    // Comparison predicates cannot match NULL rows
    const nonNullFraction = 1.0 - (stats.nullFrac || 0);

    let baseSel;
    switch (predicate.operator) {
        case 'EQ':
            baseSel = estimateEqualitySelectivity(stats);
            break;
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

    return baseSel * nonNullFraction;
}

/**
 * Equality selectivity: 1 / n_distinct (uniform distribution assumption).
 *
 * @param {{ nDistinct: number }} stats
 * @returns {number}
 */
function estimateEqualitySelectivity(stats) {
    const nd = stats.nDistinct > 0 ? stats.nDistinct : DEFAULT_NDISTINCT;
    return Math.min(1.0, 1.0 / nd);
}

/**
 * Range selectivity using equi-depth histogram bucket interpolation.
 * Estimates the fraction of data that falls below the given value.
 *
 * @param {number|string} value - The comparison value
 * @param {{ histogram: Array<number|string> }} stats - Column statistics
 * @param {string} op - 'LT' or 'LTE'
 * @returns {number} Fraction of rows less than (or equal to) value
 */
function estimateRangeSelectivity(value, stats, op) {
    const boundaries = stats.histogram;
    if (boundaries.length < 2) return DEFAULT_RANGE_SELECTIVITY;

    const min = boundaries[0];
    const max = boundaries[boundaries.length - 1];

    if (compare(value, min) < 0) return 0.0;
    if (compare(value, max) > 0 || (op === 'LTE' && compare(value, max) === 0)) return 1.0;
    if (compare(value, max) === 0 && op === 'LT') {
        // Value equals max but strictly less than — almost all rows
        return (boundaries.length - 2) / (boundaries.length - 1);
    }

    // Each pair of boundaries represents one bucket spanning (1 / (numBuckets)) of the data.
    const numBuckets = boundaries.length - 1;
    for (let i = 0; i < numBuckets; i++) {
        const lo = boundaries[i];
        const hi = boundaries[i + 1];

        if (compare(value, lo) >= 0 && compare(value, hi) <= 0) {
            // Linearly interpolate within this bucket
            const bucketFraction = interpolate(value, lo, hi);
            return (i + bucketFraction) / numBuckets;
        }
    }

    return DEFAULT_RANGE_SELECTIVITY;
}

/**
 * Estimate combined selectivity for a full condition expression tree.
 * Handles AND/OR conjunctions recursively.
 *
 * @param {Object} condition - Bound expression tree
 * @param {Map<string, { nullFrac: number, nDistinct: number, histogram: Array<number|string> }>} colStatsMap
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

    if (condition.type === 'BoundBinaryExpression') {
        const pred = classifyFn(condition);
        if (pred) {
            return estimatePredicateSelectivity(pred, colStatsMap);
        }
    }

    return DEFAULT_RANGE_SELECTIVITY;
}

/**
 * Linear interpolation within a histogram bucket. Handles both numeric
 * and string types.
 *
 * @param {number|string} value
 * @param {number|string} lo - Bucket lower bound
 * @param {number|string} hi - Bucket upper bound
 * @returns {number} Fraction within [0, 1]
 */
function interpolate(value, lo, hi) {
    if (typeof lo === 'number' && typeof hi === 'number') {
        if (hi === lo) return 0.5;
        return Math.max(0, Math.min(1, (value - lo) / (hi - lo)));
    }
    // String interpolation: compare first differing character
    const sVal = String(value);
    const sLo = String(lo);
    const sHi = String(hi);
    if (sHi === sLo) return 0.5;
    if (sVal <= sLo) return 0.0;
    if (sVal >= sHi) return 1.0;

    const loCode = sLo.charCodeAt(0) || 0;
    const hiCode = sHi.charCodeAt(0) || 0;
    const valCode = sVal.charCodeAt(0) || 0;
    if (hiCode === loCode) return 0.5;
    return Math.max(0, Math.min(1, (valCode - loCode) / (hiCode - loCode)));
}

/**
 * @param {number|string} a
 * @param {number|string} b
 * @returns {number}
 */
function compare(a, b) {
    if (typeof a === 'number' && typeof b === 'number') return a - b;
    if (a < b) return -1;
    if (a > b) return 1;
    return 0;
}
