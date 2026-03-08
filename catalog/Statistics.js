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

const DEFAULT_NUM_BUCKETS = 100;
const MAX_SAMPLE_SIZE = 30_000;
const MAX_STRING_BOUNDARY_LENGTH = 64;

export { DEFAULT_NUM_BUCKETS, MAX_SAMPLE_SIZE, MAX_STRING_BOUNDARY_LENGTH };

export class Statistics {
    constructor() {
        this._rowCounts = new Map();
        /** @type {Map<string, Map<string, ColumnStats>>} tableName → (columnName → stats) */
        this._columnStats = new Map();
    }

    // ==================== Row Counts ====================

    /**
     * @param {string} tableName
     */
    initTable(tableName) {
        if (!this._rowCounts.has(tableName)) {
            this._rowCounts.set(tableName, 0);
        }
    }

    /**
     * @param {string} tableName
     */
    dropTable(tableName) {
        this._rowCounts.delete(tableName);
        this._columnStats.delete(tableName);
    }

    /**
     * @param {string} tableName
     * @param {number} n
     */
    increment(tableName, n) {
        this._rowCounts.set(tableName, (this._rowCounts.get(tableName) ?? 0) + n);
    }

    // Floors at 0 — negative counts are nonsensical and indicate a bug upstream,
    // but clamping is safer than propagating a corrupt negative.
    /**
     * @param {string} tableName
     * @param {number} n
     */
    decrement(tableName, n) {
        const current = this._rowCounts.get(tableName) ?? 0;
        this._rowCounts.set(tableName, Math.max(0, current - n));
    }

    /**
     * @param {string} tableName
     * @returns {number}
     */
    getRowCount(tableName) {
        return this._rowCounts.get(tableName) ?? 0;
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
            this._rowCounts.set(table, count);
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
        if (!this._columnStats.has(tableName)) {
            this._columnStats.set(tableName, new Map());
        }
        this._columnStats.get(tableName).set(columnName, stats);
    }

    /**
     * Retrieve column statistics for all indexed columns of a table.
     * @param {string} tableName
     * @returns {Map<string, { nullFrac: number, nDistinct: number, histogram: Array<number|string> }>}
     */
    getColumnStats(tableName) {
        return this._columnStats.get(tableName) ?? new Map();
    }

    /**
     * Remove all column statistics for a table. Called at the start of ANALYZE
     * so that columns from dropped indexes don't linger.
     * @param {string} tableName
     */
    clearColumnStats(tableName) {
        this._columnStats.delete(tableName);
    }

    /**
     * Serializes all column statistics for manifest persistence.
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
                    histogram: stats.histogram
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
            const colMap = new Map();
            for (const [col, stats] of Object.entries(columns)) {
                colMap.set(col, {
                    nullFrac: stats.nullFrac,
                    nDistinct: stats.nDistinct,
                    histogram: stats.histogram
                });
            }
            this._columnStats.set(table, colMap);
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
 * @returns {Promise<{ sample: Array<*>, totalCount: number }>}
 */
export async function reservoirSample(stream, k) {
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
            const j = Math.floor(Math.random() * count);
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
        // Avoid consecutive duplicate boundaries to keep the histogram compact
        if (boundaries.length === 0 || boundaries[boundaries.length - 1] !== val) {
            boundaries.push(val);
        }
    }

    return boundaries;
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
 * Generic comparator that handles both numbers and strings, matching the
 * sort order used by B-Tree indexes.
 *
 * @param {number|string} a
 * @param {number|string} b
 * @returns {number}
 */
export function compareValues(a, b) {
    if (typeof a === 'number' && typeof b === 'number') return a - b;
    // String comparison uses locale-insensitive lexicographic order, same as LSM keys
    if (a < b) return -1;
    if (a > b) return 1;
    return 0;
}
