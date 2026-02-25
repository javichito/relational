/**
 * Per-table row count statistics for query planning.
 *
 * Counts are maintained incrementally in memory rather than computed on demand.
 * Persisted to the catalog manifest only on CHECKPOINT or clean shutdown —
 * mirrors how PostgreSQL flushes stats periodically rather than per-DML.
 */
export class Statistics {
    constructor() {
        this._rowCounts = new Map();
    }

    initTable(tableName) {
        if (!this._rowCounts.has(tableName)) {
            this._rowCounts.set(tableName, 0);
        }
    }

    dropTable(tableName) {
        this._rowCounts.delete(tableName);
    }

    increment(tableName, n) {
        this._rowCounts.set(tableName, (this._rowCounts.get(tableName) ?? 0) + n);
    }

    // Floors at 0 — negative counts are nonsensical and indicate a bug upstream,
    // but clamping is safer than propagating a corrupt negative.
    decrement(tableName, n) {
        const current = this._rowCounts.get(tableName) ?? 0;
        this._rowCounts.set(tableName, Math.max(0, current - n));
    }

    getRowCount(tableName) {
        return this._rowCounts.get(tableName) ?? 0;
    }

    // Returns a plain object capturing all current counts for manifest persistence.
    getSnapshot() {
        const snapshot = {};
        for (const [table, count] of this._rowCounts) {
            snapshot[table] = count;
        }
        return snapshot;
    }

    // Loads a snapshot written by a previous CHECKPOINT. Only overwrites counts
    // for tables present in the snapshot — tables created after the snapshot
    // keep their init value (0), which is the expected trade-off.
    loadSnapshot(snapshot) {
        for (const [table, count] of Object.entries(snapshot)) {
            this._rowCounts.set(table, count);
        }
    }
}
