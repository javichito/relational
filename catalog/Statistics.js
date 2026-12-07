/**
 * Per-table row count and per-column histogram statistics for query planning.
 *
 * Row counts are maintained incrementally in memory via INSERT/DELETE tracking.
 * Column statistics (null fraction, distinct count, equi-depth histogram) are
 * computed on-demand by ANALYZE and stored here until the next ANALYZE overwrites them.
 *
 * Both are persisted to the catalog manifest only on CHECKPOINT or clean shutdown —
 * mirrors how PostgreSQL flushes stats periodically rather than per-DML.
 */

import {
    compareValues as compareRuntimeValues,
    fromStorageValue,
    serializeKeyValue,
    toStorageValue
} from '../execution-engine/ValueUtils.js';

const DEFAULT_NUM_BUCKETS = 100;
const MAX_SAMPLE_SIZE = 30_000;
const MAX_STRING_BOUNDARY_LENGTH = 64;
const DEFAULT_MAX_MCVS = 10;
const AUTO_ANALYZE_MIN_MUTATIONS = 50;
const AUTO_ANALYZE_SCALE_FACTOR = 0.2;

export {
    DEFAULT_NUM_BUCKETS,
    MAX_SAMPLE_SIZE,
    MAX_STRING_BOUNDARY_LENGTH,
    DEFAULT_MAX_MCVS,
    AUTO_ANALYZE_MIN_MUTATIONS,
    AUTO_ANALYZE_SCALE_FACTOR
};

/**
 * Format stats key to be schema-qualified. If tableName lacks a dot,
 * defaults to public schema prefix for backward compatibility.
 * @param {string} tableName - Table name
 * @returns {string} Fully-qualified stats key
 */
function getStatsKey(tableName) {
    return tableName.includes('.') ? tableName : `public.${tableName}`;
}

export class Statistics {
    constructor() {
        this._rowCounts = new Map();
        /** @type {Map<string, Map<string, ColumnStats>>} tableName → (columnName → stats) */
        this._columnStats = new Map();
        /** @type {Map<string, number>} Mutations since last ANALYZE per table */
        this._mutationCounts = new Map();
        /** @type {Map<string, number>} Row count at last ANALYZE per table */
        this._lastAnalyzedRowCounts = new Map();
    }

    // ==================== Row Counts ====================

    /**
     * Initialize row count for a table.
     * @param {string} tableName
     */
    initTable(tableName) {
        const key = getStatsKey(tableName);
        if (!this._rowCounts.has(key)) {
            this._rowCounts.set(key, 0);
        }
    }

    /**
     * Drop statistics for a table.
     * @param {string} tableName
     */
    dropTable(tableName) {
        const key = getStatsKey(tableName);
        this._rowCounts.delete(key);
        this._columnStats.delete(key);
        this._mutationCounts.delete(key);
        this._lastAnalyzedRowCounts.delete(key);
    }

    /**
     * Transfer row counts and column statistics when a table is renamed.
     * @param {string} oldTableName
     * @param {string} newTableName
     */
    renameTable(oldTableName, newTableName) {
        const oldKey = getStatsKey(oldTableName);
        const newKey = getStatsKey(newTableName);
        if (oldKey === newKey) return;
        if (this._rowCounts.has(oldKey)) {
            this._rowCounts.set(newKey, this._rowCounts.get(oldKey));
            this._rowCounts.delete(oldKey);
        }
        if (this._columnStats.has(oldKey)) {
            this._columnStats.set(newKey, this._columnStats.get(oldKey));
            this._columnStats.delete(oldKey);
        }
        if (this._mutationCounts.has(oldKey)) {
            this._mutationCounts.set(newKey, this._mutationCounts.get(oldKey));
            this._mutationCounts.delete(oldKey);
        }
        if (this._lastAnalyzedRowCounts.has(oldKey)) {
            this._lastAnalyzedRowCounts.set(newKey, this._lastAnalyzedRowCounts.get(oldKey));
            this._lastAnalyzedRowCounts.delete(oldKey);
        }
    }

    /**
     * Record committed row mutations (inserts, updates, deletes) for auto-ANALYZE tracking.
     * @param {string} tableName
     * @param {number} count
     */
    recordMutation(tableName, count) {
        if (!count || count <= 0) return;
        const key = getStatsKey(tableName);
        this._mutationCounts.set(key, (this._mutationCounts.get(key) ?? 0) + count);
    }

    /**
     * Get the number of mutations observed since the last ANALYZE for a table.
     * @param {string} tableName
     * @returns {number}
     */
    getMutationCount(tableName) {
        const key = getStatsKey(tableName);
        return this._mutationCounts.get(key) ?? 0;
    }

    /**
     * Reset mutation tracking after ANALYZE completes for a table.
     * @param {string} tableName
     * @param {number|null} [analyzedRowCount=null]
     */
    resetMutationCount(tableName, analyzedRowCount = null) {
        const key = getStatsKey(tableName);
        this._mutationCounts.set(key, 0);
        const rows = analyzedRowCount !== null && analyzedRowCount !== undefined
            ? analyzedRowCount
            : (this._rowCounts.get(key) ?? 0);
        this._lastAnalyzedRowCounts.set(key, rows);
    }

    /**
     * Returns true when accumulated mutations exceed `max(50, 20% * lastAnalyzedRowCount)`.
     * @param {string} tableName
     * @returns {boolean}
     */
    needsAutoAnalyze(tableName) {
        const key = getStatsKey(tableName);
        const mutations = this._mutationCounts.get(key) ?? 0;
        const baseRows = this._lastAnalyzedRowCounts.get(key) ?? 0;
        const threshold = Math.max(
            AUTO_ANALYZE_MIN_MUTATIONS,
            Math.floor(baseRows * AUTO_ANALYZE_SCALE_FACTOR)
        );
        return mutations >= threshold;
    }

    /**
     * Increment row count for a table.
     * @param {string} tableName
     * @param {number} n
     */
    increment(tableName, n) {
        const key = getStatsKey(tableName);
        this._rowCounts.set(key, (this._rowCounts.get(key) ?? 0) + n);
    }

    // Floors at 0 — negative counts are nonsensical and indicate a bug upstream,
    // but clamping is safer than propagating a corrupt negative.
    /**
     * Decrement row count for a table.
     * @param {string} tableName
     * @param {number} n
     */
    decrement(tableName, n) {
        const key = getStatsKey(tableName);
        const current = this._rowCounts.get(key) ?? 0;
        this._rowCounts.set(key, Math.max(0, current - n));
    }

    /**
     * Get row count for a table.
     * @param {string} tableName
     * @returns {number}
     */
    getRowCount(tableName) {
        const key = getStatsKey(tableName);
        return this._rowCounts.get(key) ?? 0;
    }

    /**
     * Returns a plain object capturing all current counts for manifest persistence.
     * @returns {Object<string, number>}
     */
    getSnapshot() {
        const snapshot = {};
        for (const [table, count] of this._rowCounts) {
            snapshot[table] = count;
        }
        return snapshot;
    }

    /**
     * Loads a snapshot written by a previous CHECKPOINT. Only overwrites counts
     * for tables present in the snapshot — tables created after the snapshot
     * keep their init value (0), which is the expected trade-off.
     * @param {Object<string, number>} snapshot
     */
    loadSnapshot(snapshot) {
        for (const [table, count] of Object.entries(snapshot)) {
            const key = table.includes('.') ? table : `public.${table}`;
            this._rowCounts.set(key, count);
        }
    }

    // ==================== Column Statistics ====================

    /**
     * Store computed column statistics for a single column.
     * @param {string} tableName
     * @param {string} columnName
     * @param {{ nullFrac: number, nDistinct: number, histogram: Array<number|string> }} stats
     */
    setColumnStats(tableName, columnName, stats) {
        const key = getStatsKey(tableName);
        if (!this._columnStats.has(key)) {
            this._columnStats.set(key, new Map());
        }
        this._columnStats.get(key).set(columnName, stats);
    }

    /**
     * Retrieve column statistics for all indexed columns of a table.
     * @param {string} tableName
     * @returns {Map<string, { nullFrac: number, nDistinct: number, histogram: Array<number|string> }>}
     */
    getColumnStats(tableName) {
        const key = getStatsKey(tableName);
        return this._columnStats.get(key) ?? new Map();
    }

    /**
     * Remove all column statistics for a table. Called at the start of ANALYZE
     * so that columns from dropped indexes don't linger.
     * @param {string} tableName
     */
    clearColumnStats(tableName) {
        const key = getStatsKey(tableName);
        this._columnStats.delete(key);
    }

    /**
     * Serializes all column statistics for manifest persistence.
     * Uses `toStorageValue` so BigInt, Decimal, temporal, and UUID values round-trip safely through JSON.
     * @returns {Object}
     */
    getColumnStatsSnapshot() {
        const snapshot = {};
        for (const [table, columns] of this._columnStats) {
            snapshot[table] = {};
            for (const [col, stats] of columns) {
                snapshot[table][col] = {
                    nullFrac: stats.nullFrac,
                    nDistinct: stats.nDistinct,
                    histogram: (stats.histogram || []).map(v => toStorageValue(v)),
                    mcvs: (stats.mcvs || []).map(m => ({
                        value: toStorageValue(m.value),
                        freq: m.freq
                    }))
                };
            }
        }
        return snapshot;
    }

    /**
     * Rehydrates column statistics from a manifest snapshot.
     * @param {Object} snapshot
     */
    loadColumnStatsSnapshot(snapshot) {
        for (const [table, columns] of Object.entries(snapshot)) {
            const key = table.includes('.') ? table : `public.${table}`;
            const colMap = new Map();
            for (const [col, stats] of Object.entries(columns)) {
                colMap.set(col, {
                    nullFrac: stats.nullFrac,
                    nDistinct: stats.nDistinct,
                    histogram: (stats.histogram || []).map(v => fromStorageValue(v)),
                    mcvs: (stats.mcvs || []).map(m => ({
                        value: fromStorageValue(m.value),
                        freq: m.freq
                    }))
                });
            }
            this._columnStats.set(key, colMap);
        }
    }
}

// ==================== Standalone Helpers ====================

/**
 * Reservoir sampling (Vitter's Algorithm R). Selects a uniform random sample
 * of at most `k` items from a stream of unknown length without materializing
 * the entire stream.
 *
 * @param {AsyncIterable<*>} stream - Iterable of items (e.g. LSM scan entries)
 * @param {number} k - Maximum sample reservoir size
 * @param {() => number} [rng=Math.random] - Uniform [0, 1) PRNG callback
 * @returns {Promise<{ sample: Array<*>, totalCount: number }>}
 */
export async function reservoirSample(stream, k, rng = Math.random) {
    const reservoir = [];
    let count = 0;

    for await (const item of stream) {
        // Tombstones (deleted rows) are stored as null values in the LSM
        if (item.value === null) continue;

        count++;
        if (count <= k) {
            reservoir.push(item);
        } else {
            // Replace elements with decreasing probability to maintain uniform sampling
            const j = Math.floor(rng() * count);
            if (j < k) {
                reservoir[j] = item;
            }
        }
    }

    return { sample: reservoir, totalCount: count };
}

/**
 * Builds an equi-depth (quantile) histogram from a sorted array of values.
 * Returns the bucket boundary values (fence-posts). For `numBuckets` buckets,
 * this produces `numBuckets + 1` boundary values (including min and max).
 *
 * If fewer distinct values exist than buckets, the boundaries are de-duplicated
 * to avoid misleading empty buckets.
 *
 * @param {Array<number|string>} sortedValues - Pre-sorted non-null values
 * @param {number} numBuckets - Number of histogram buckets
 * @returns {Array<number|string>} Boundary values
 */
export function buildEquiDepthHistogram(sortedValues, numBuckets) {
    if (sortedValues.length === 0) return [];
    if (sortedValues.length === 1) return [sortedValues[0]];

    const boundaries = [];
    const step = sortedValues.length / numBuckets;

    for (let i = 0; i <= numBuckets; i++) {
        const idx = Math.min(Math.round(i * step), sortedValues.length - 1);
        const val = sortedValues[idx];
        // Use value-aware comparison so object-wrapped values (Decimal, DateValue, UUID) deduplicate accurately.
        if (boundaries.length === 0 || compareRuntimeValues(boundaries[boundaries.length - 1], val) !== 0) {
            boundaries.push(val);
        }
    }

    return boundaries;
}

/**
 * Computes per-column statistics (`nullFrac`, `nDistinct`, `histogram`, `mcvs`) from sampled rows.
 * Uses canonical `serializeKeyValue` for distinct/MCV counting and `compareValues` for histogram ordering
 * so object-wrapped types (`Decimal`, temporal types, `UuidValue`, `BigInt`) are handled identically to primitives.
 *
 * @param {Array<{ value: Array<*> }>} sample - Sampled rows from `reservoirSample`
 * @param {number} colIndex - Column position in each row
 * @param {number} totalCount - Total visible row count in the table
 * @param {{ numBuckets?: number, maxMcvs?: number }} [options={}]
 * @returns {{ nullFrac: number, nDistinct: number, histogram: Array<*>, mcvs: Array<{ value: *, freq: number }> }}
 */
export function computeColumnStats(sample, colIndex, totalCount, options = {}) {
    const numBuckets = options.numBuckets ?? DEFAULT_NUM_BUCKETS;
    const maxMcvs = options.maxMcvs ?? DEFAULT_MAX_MCVS;

    let nullCount = 0;
    const values = [];
    /** @type {Map<string, { value: *, count: number }>} */
    const freqMap = new Map();

    for (const entry of sample) {
        const row = entry.value;
        const rawVal = row ? row[colIndex] : null;
        const val = fromStorageValue(rawVal);
        if (val === null || val === undefined) {
            nullCount++;
        } else {
            values.push(val);
            const key = serializeKeyValue(val);
            const existing = freqMap.get(key);
            if (existing) {
                existing.count++;
            } else {
                freqMap.set(key, { value: val, count: 1 });
            }
        }
    }

    const sampleSize = sample.length;
    const nullFrac = sampleSize > 0 ? parseFloat((nullCount / sampleSize).toFixed(4)) : 0;

    let nDistinct = freqMap.size;
    if (totalCount > MAX_SAMPLE_SIZE && sampleSize > 0 && nDistinct > 0) {
        nDistinct = Math.min(totalCount, Math.round(nDistinct * (totalCount / sampleSize)));
    }

    const mcvs = [];
    if (sampleSize > 0 && maxMcvs > 0) {
        const repeating = [];
        for (const item of freqMap.values()) {
            if (item.count >= 2) {
                repeating.push(item);
            }
        }
        repeating.sort((a, b) => {
            if (b.count !== a.count) return b.count - a.count;
            return compareRuntimeValues(a.value, b.value);
        });
        for (let i = 0; i < Math.min(maxMcvs, repeating.length); i++) {
            mcvs.push({
                value: repeating[i].value,
                freq: parseFloat((repeating[i].count / sampleSize).toFixed(6))
            });
        }
    }

    values.sort(compareRuntimeValues);

    const rawBoundaries = buildEquiDepthHistogram(values, numBuckets);
    const histogram = rawBoundaries.map(truncateBoundary);

    return {
        nullFrac,
        nDistinct,
        histogram,
        mcvs
    };
}

/**
 * Truncates string histogram boundaries to `MAX_STRING_BOUNDARY_LENGTH` chars
 * to cap memory usage on wide VARCHAR columns.
 *
 * @param {*} value
 * @returns {*}
 */
export function truncateBoundary(value) {
    if (typeof value === 'string' && value.length > MAX_STRING_BOUNDARY_LENGTH) {
        return value.slice(0, MAX_STRING_BOUNDARY_LENGTH);
    }
    return value;
}

/**
 * Value-aware comparator supporting primitives, BigInt, Decimal, temporal wrappers,
 * UUID, BYTEA, JSON/JSONB, and arrays, matching index sort order.
 *
 * @param {*} a
 * @param {*} b
 * @returns {number}
 */
export function compareValues(a, b) {
    return compareRuntimeValues(a, b);
}
