import { monitorEventLoopDelay } from 'node:perf_hooks';
import { LSM_METRIC_DESCRIPTIONS, DEFAULT_LATENCY_BUCKETS_MS } from '../storage/lsm/Metrics.js';

export const QUERY_DURATION_BUCKETS = Object.freeze([
    0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10
]);

/**
 * Escapes Prometheus label values per the text exposition format specification.
 * @param {string|number|boolean} value - Label value
 * @returns {string}
 */
function escapeLabelValue(value) {
    return String(value)
        .replace(/\\/g, '\\\\')
        .replace(/"/g, '\\"')
        .replace(/\n/g, '\\n');
}

/**
 * Normalizes an AST statement type into a coarse low-cardinality Prometheus command label.
 * @param {string|null|undefined} astType - Parser AST statement type
 * @returns {'SELECT'|'INSERT'|'UPDATE'|'DELETE'|'DDL'|'TX'|'OTHER'}
 */
export function classifyAstCommand(astType) {
    if (!astType) return 'OTHER';
    if (astType === 'SELECT_STATEMENT' || astType === 'SET_OPERATION') return 'SELECT';
    if (astType === 'INSERT_INTO_EXPRESSION' || astType === 'INSERT_STATEMENT') return 'INSERT';
    if (astType === 'UPDATE_STATEMENT') return 'UPDATE';
    if (astType === 'DELETE_STATEMENT') return 'DELETE';
    if (
        astType === 'BEGIN_TRANSACTION' ||
        astType === 'COMMIT_TRANSACTION' ||
        astType === 'ROLLBACK_TRANSACTION' ||
        astType === 'SAVEPOINT_STATEMENT' ||
        astType === 'RELEASE_SAVEPOINT_STATEMENT' ||
        astType === 'ROLLBACK_TO_SAVEPOINT_STATEMENT'
    ) {
        return 'TX';
    }
    if (
        astType.startsWith('CREATE_') ||
        astType.startsWith('DROP_') ||
        astType.startsWith('ALTER_') ||
        astType.startsWith('GRANT_') ||
        astType.startsWith('REVOKE_')
    ) {
        return 'DDL';
    }
    return 'OTHER';
}

/**
 * Collects in-memory query, transaction, contention, connection, storage, and Node.js runtime metrics
 * and renders them in Prometheus Text Exposition Format (0.0.4).
 */
export class MetricsRegistry {
    constructor() {
        this._eventLoopHistogram = null;
        this.reset();
    }

    /**
     * Resets all in-memory counters and histograms to zero.
     */
    reset() {
        /** @type {Map<string, number>} */
        this.queriesTotal = new Map();
        this.queryDurationBuckets = new Array(QUERY_DURATION_BUCKETS.length).fill(0);
        this.queryDurationSum = 0;
        this.queryDurationCount = 0;
        /** @type {Map<string, number>} */
        this.transactionsTotal = new Map([
            ['commit', 0],
            ['rollback', 0],
            ['error', 0]
        ]);
        this.deadlocksTotal = 0;
        this.serializationConflictsTotal = 0;
        this.lockTimeoutsTotal = 0;
        this.queryCancellationsTotal = 0;
        this.connectionsTotal = 0;
        /** @type {Map<string, number>} */
        this.connectionsRejectedTotal = new Map([
            ['max_connections', 0],
            ['role_limit', 0],
            ['auth_failed', 0],
            ['connect_denied', 0]
        ]);
    }

    /**
     * Enables the Node.js event-loop delay histogram (stopped cleanly on AdminServer shutdown).
     */
    startEventLoopMonitor() {
        if (!this._eventLoopHistogram) {
            this._eventLoopHistogram = monitorEventLoopDelay({ resolution: 20 });
            this._eventLoopHistogram.enable();
        }
    }

    /**
     * Disables and releases the Node.js event-loop delay monitor so shutdown leaves no open handles.
     */
    stopEventLoopMonitor() {
        if (this._eventLoopHistogram) {
            this._eventLoopHistogram.disable();
            this._eventLoopHistogram = null;
        }
    }

    /**
     * Records a completed SQL statement execution and latency sample.
     * @param {string} command - Coarse command category (`SELECT`, `INSERT`, etc.)
     * @param {'ok'|'error'} status - Completion status
     * @param {number} durationSec - Statement elapsed time in seconds
     */
    recordQuery(command, status, durationSec) {
        const key = `${command || 'OTHER'}|${status === 'error' ? 'error' : 'ok'}`;
        this.queriesTotal.set(key, (this.queriesTotal.get(key) || 0) + 1);

        const safeSec = Number.isFinite(durationSec) && durationSec >= 0 ? durationSec : 0;
        this.queryDurationSum += safeSec;
        this.queryDurationCount += 1;
        for (let i = 0; i < QUERY_DURATION_BUCKETS.length; i++) {
            if (safeSec <= QUERY_DURATION_BUCKETS[i]) {
                this.queryDurationBuckets[i] += 1;
            }
        }
    }

    /**
     * Records a transaction termination outcome (`commit`, `rollback`, or `error`).
     * @param {'commit'|'rollback'|'error'} outcome - Transaction result
     */
    recordTransaction(outcome) {
        const key = outcome === 'commit' || outcome === 'rollback' ? outcome : 'error';
        this.transactionsTotal.set(key, (this.transactionsTotal.get(key) || 0) + 1);
    }

    /**
     * Increments contention/cancellation counters for well-known PostgreSQL SQLSTATE codes.
     * @param {string|null|undefined} sqlState - 5-character PostgreSQL SQLSTATE
     */
    recordErrorSqlState(sqlState) {
        switch (sqlState) {
            case '40P01':
                this.deadlocksTotal += 1;
                break;
            case '40001':
                this.serializationConflictsTotal += 1;
                break;
            case '55P03':
                this.lockTimeoutsTotal += 1;
                break;
            case '57014':
                this.queryCancellationsTotal += 1;
                break;
        }
    }

    /**
     * Increments accepted PgWire connection count.
     */
    recordConnectionAccepted() {
        this.connectionsTotal += 1;
    }

    /**
     * Increments rejected PgWire connection count by reason.
     * @param {'max_connections'|'role_limit'|'auth_failed'|'connect_denied'} reason - Rejection reason
     */
    recordConnectionRejected(reason) {
        const key = reason || 'other';
        this.connectionsRejectedTotal.set(key, (this.connectionsRejectedTotal.get(key) || 0) + 1);
    }

    /**
     * Renders all metrics in Prometheus Text Exposition Format 0.0.4.
     * @param {Object} [sources={}] - Optional runtime state sources
     * @param {Object|null} [sources.databaseManager=null] - DatabaseManager instance
     * @param {Object|null} [sources.sessionRegistry=null] - SessionRegistry instance
     * @returns {string}
     */
    renderPrometheus({ databaseManager = null, sessionRegistry = null } = {}) {
        const lines = [];
        const addHelpType = (name, help, type) => {
            lines.push(`# HELP ${name} ${help}`);
            lines.push(`# TYPE ${name} ${type}`);
        };
        const fmtLabels = (labels) => {
            const entries = Object.entries(labels);
            if (entries.length === 0) return '';
            return `{${entries.map(([k, v]) => `${k}="${escapeLabelValue(v)}"`).join(',')}}`;
        };
        const addSample = (name, labels, value) => {
            lines.push(`${name}${fmtLabels(labels)} ${value}`);
        };

        addHelpType('relational_queries_total', 'Total executed SQL statements by command category and status.', 'counter');
        if (this.queriesTotal.size === 0) {
            addSample('relational_queries_total', { command: 'SELECT', status: 'ok' }, 0);
        } else {
            for (const [key, count] of [...this.queriesTotal.entries()].sort()) {
                const [command, status] = key.split('|');
                addSample('relational_queries_total', { command, status }, count);
            }
        }

        addHelpType('relational_query_duration_seconds', 'Histogram of SQL statement execution latencies in seconds.', 'histogram');
        for (let i = 0; i < QUERY_DURATION_BUCKETS.length; i++) {
            addSample('relational_query_duration_seconds_bucket', { le: String(QUERY_DURATION_BUCKETS[i]) }, this.queryDurationBuckets[i]);
        }
        addSample('relational_query_duration_seconds_bucket', { le: '+Inf' }, this.queryDurationCount);
        addSample('relational_query_duration_seconds_sum', {}, Number(this.queryDurationSum.toFixed(6)));
        addSample('relational_query_duration_seconds_count', {}, this.queryDurationCount);

        addHelpType('relational_transactions_total', 'Total explicit transaction outcomes.', 'counter');
        for (const [outcome, count] of this.transactionsTotal.entries()) {
            addSample('relational_transactions_total', { outcome }, count);
        }

        addHelpType('relational_deadlocks_total', 'Total detected row-lock deadlocks (SQLSTATE 40P01).', 'counter');
        addSample('relational_deadlocks_total', {}, this.deadlocksTotal);

        addHelpType('relational_serialization_conflicts_total', 'Total MVCC/SSI serialization failures (SQLSTATE 40001).', 'counter');
        addSample('relational_serialization_conflicts_total', {}, this.serializationConflictsTotal);

        addHelpType('relational_lock_timeouts_total', 'Total row-lock timeout failures (SQLSTATE 55P03).', 'counter');
        addSample('relational_lock_timeouts_total', {}, this.lockTimeoutsTotal);

        addHelpType('relational_query_cancellations_total', 'Total statement timeouts and user query cancellations (SQLSTATE 57014).', 'counter');
        addSample('relational_query_cancellations_total', {}, this.queryCancellationsTotal);

        addHelpType('relational_connections_total', 'Total accepted PgWire client connections.', 'counter');
        addSample('relational_connections_total', {}, this.connectionsTotal);

        const activeConns = sessionRegistry ? sessionRegistry.getActiveCount() : 0;
        addHelpType('relational_connections_active', 'Number of currently open PgWire backend sessions.', 'gauge');
        addSample('relational_connections_active', {}, activeConns);

        addHelpType('relational_connections_rejected_total', 'Total rejected PgWire connections by reason.', 'counter');
        for (const [reason, count] of this.connectionsRejectedTotal.entries()) {
            addSample('relational_connections_rejected_total', { reason }, count);
        }

        const stateCounts = sessionRegistry ? sessionRegistry.getStateCounts() : { active: 0, idle: 0, 'idle in transaction': 0 };
        addHelpType('relational_sessions_by_state', 'Current backend session counts grouped by execution state.', 'gauge');
        for (const [state, count] of Object.entries(stateCounts)) {
            addSample('relational_sessions_by_state', { state }, count);
        }

        if (databaseManager?.databases instanceof Map && databaseManager.databases.size > 0) {
            const dbs = [...databaseManager.databases.entries()].sort((a, b) => a[0].localeCompare(b[0]));

            addHelpType('relational_wal_bytes', 'Current UnifiedWal file size in bytes per database.', 'gauge');
            for (const [dbName, ctx] of dbs) {
                addSample('relational_wal_bytes', { database: dbName }, ctx.unifiedWal?.wal?.sizeBytes ?? 0);
            }

            addHelpType('relational_wal_checkpoints_total', 'Total completed UnifiedWal checkpoints per database.', 'counter');
            for (const [dbName, ctx] of dbs) {
                addSample('relational_wal_checkpoints_total', { database: dbName }, ctx.unifiedWal?.checkpointCount ?? 0);
            }

            addHelpType('relational_lsm_memtable_bytes', 'Current approximate primary + index MemTable bytes per database.', 'gauge');
            for (const [dbName, ctx] of dbs) {
                let bytes = (ctx.lsm?.activeMemtable?.size || 0) +
                    (ctx.lsm?.immutableMemtables || []).reduce((acc, m) => acc + (m.size || 0), 0);
                if (ctx.indexManager) {
                    for (const idx of ctx.indexManager.getAllIndexes()) {
                        bytes += (idx.lsm?.activeMemtable?.size || 0) +
                            (idx.lsm?.immutableMemtables || []).reduce((acc, m) => acc + (m.size || 0), 0);
                    }
                }
                addSample('relational_lsm_memtable_bytes', { database: dbName }, bytes);
            }

            addHelpType('relational_lsm_sstables_count', 'Total active primary + index SSTable count per database.', 'gauge');
            for (const [dbName, ctx] of dbs) {
                let sstCount = ctx.lsm?.sstables?.length || 0;
                if (ctx.indexManager) {
                    for (const idx of ctx.indexManager.getAllIndexes()) {
                        sstCount += idx.lsm?.sstables?.length || 0;
                    }
                }
                addSample('relational_lsm_sstables_count', { database: dbName }, sstCount);
            }

            addHelpType('relational_active_snapshots', 'Number of currently pinned MVCC read snapshots per database.', 'gauge');
            for (const [dbName, ctx] of dbs) {
                addSample('relational_active_snapshots', { database: dbName }, ctx.txManager?.getActiveSnapshotCount?.() ?? 0);
            }

            addHelpType('relational_locks_held', 'Number of currently granted row locks per database.', 'gauge');
            addHelpType('relational_locks_waiting', 'Number of currently queued row lock waiters per database.', 'gauge');
            const waitingRows = [];
            for (const [dbName, ctx] of dbs) {
                const counts = ctx.lockManager?.getCounts?.() ?? { held: 0, waiting: 0 };
                addSample('relational_locks_held', { database: dbName }, counts.held);
                waitingRows.push([dbName, counts.waiting]);
            }
            for (const [dbName, waiting] of waitingRows) {
                addSample('relational_locks_waiting', { database: dbName }, waiting);
            }

            // Aggregate per-database LSM telemetry across primary + secondary index trees
            const collectDbLsmTrees = (ctx) => {
                const trees = [];
                if (ctx.lsm?.metrics) trees.push(ctx.lsm);
                if (ctx.indexManager) {
                    for (const idx of ctx.indexManager.getAllIndexes()) {
                        if (idx.lsm?.metrics) trees.push(idx.lsm);
                    }
                }
                return trees;
            };

            const dbSnapshots = dbs.map(([dbName, ctx]) => {
                const trees = collectDbLsmTrees(ctx);
                const aggCounters = Object.create(null);
                const aggGauges = Object.create(null);
                const aggLevelBytes = new Map();
                const aggHistograms = Object.create(null);

                for (const name of Object.keys(LSM_METRIC_DESCRIPTIONS.counters)) {
                    aggCounters[name] = 0;
                }
                for (const name of Object.keys(LSM_METRIC_DESCRIPTIONS.gauges)) {
                    aggGauges[name] = 0;
                }
                for (const name of Object.keys(LSM_METRIC_DESCRIPTIONS.histograms)) {
                    aggHistograms[name] = {
                        buckets: DEFAULT_LATENCY_BUCKETS_MS.map((le) => ({ le, count: 0 })),
                        sum: 0,
                        count: 0
                    };
                }

                for (const tree of trees) {
                    const snap = tree.metrics.toJSON();
                    for (const [k, v] of Object.entries(snap.counters)) {
                        aggCounters[k] = (aggCounters[k] ?? 0) + v;
                    }
                    for (const [k, v] of Object.entries(snap.gauges)) {
                        if (k === 'lsm_write_stall_active') {
                            aggGauges[k] = Math.max(aggGauges[k] ?? 0, v);
                        } else if (k === 'lsm_block_cache_size_bytes') {
                            // BlockCache is shared across primary/index trees, so take the max rather than summing duplicates
                            aggGauges[k] = Math.max(aggGauges[k] ?? 0, v);
                        } else {
                            aggGauges[k] = (aggGauges[k] ?? 0) + v;
                        }
                    }
                    for (const entry of (snap.labeledGauges.lsm_level_bytes || [])) {
                        const lvl = entry.labels?.level ?? '0';
                        aggLevelBytes.set(lvl, (aggLevelBytes.get(lvl) ?? 0) + entry.value);
                    }
                    for (const [hName, hVal] of Object.entries(snap.histograms)) {
                        const target = aggHistograms[hName];
                        if (!target) continue;
                        target.sum += hVal.sum;
                        target.count += hVal.count;
                        for (let i = 0; i < target.buckets.length && i < hVal.buckets.length; i++) {
                            target.buckets[i].count += hVal.buckets[i].count;
                        }
                    }
                }

                return { dbName, aggCounters, aggGauges, aggLevelBytes, aggHistograms };
            });

            if (dbSnapshots.some(({ aggLevelBytes }) => aggLevelBytes.size > 0) || dbSnapshots.length > 0) {
                for (const [name, help] of Object.entries(LSM_METRIC_DESCRIPTIONS.counters)) {
                    addHelpType(name, help, 'counter');
                    for (const { dbName, aggCounters } of dbSnapshots) {
                        addSample(name, { database: dbName }, aggCounters[name] ?? 0);
                    }
                }
                for (const [name, help] of Object.entries(LSM_METRIC_DESCRIPTIONS.gauges)) {
                    addHelpType(name, help, 'gauge');
                    for (const { dbName, aggGauges } of dbSnapshots) {
                        addSample(name, { database: dbName }, aggGauges[name] ?? 0);
                    }
                }
                addHelpType('lsm_level_bytes', LSM_METRIC_DESCRIPTIONS.labeledGauges.lsm_level_bytes, 'gauge');
                for (const { dbName, aggLevelBytes } of dbSnapshots) {
                    if (aggLevelBytes.size === 0) {
                        addSample('lsm_level_bytes', { database: dbName, level: '0' }, 0);
                    } else {
                        for (const [lvl, bytes] of [...aggLevelBytes.entries()].sort((a, b) => Number(a[0]) - Number(b[0]))) {
                            addSample('lsm_level_bytes', { database: dbName, level: lvl }, bytes);
                        }
                    }
                }
                for (const [name, help] of Object.entries(LSM_METRIC_DESCRIPTIONS.histograms)) {
                    addHelpType(name, help, 'histogram');
                    for (const { dbName, aggHistograms } of dbSnapshots) {
                        const hist = aggHistograms[name];
                        for (const b of hist.buckets) {
                            addSample(`${name}_bucket`, { database: dbName, le: String(b.le) }, b.count);
                        }
                        addSample(`${name}_bucket`, { database: dbName, le: '+Inf' }, hist.count);
                        addSample(`${name}_sum`, { database: dbName }, Number(hist.sum.toFixed(6)));
                        addSample(`${name}_count`, { database: dbName }, hist.count);
                    }
                }
            }
        }

        if (databaseManager?.replicationManager) {
            const repl = databaseManager.replicationManager;
            addHelpType('relational_replication_role', 'Replication node role (0 = primary, 1 = standby).', 'gauge');
            addSample('relational_replication_role', {}, repl.isStandby() ? 1 : 0);

            addHelpType('relational_replication_timeline', 'Current WAL replication timeline ID.', 'gauge');
            addSample('relational_replication_timeline', {}, repl.getTimeline());

            addHelpType('relational_replication_current_lsn', 'Current cluster WAL LSN position.', 'gauge');
            addSample('relational_replication_current_lsn', {}, Number(repl.getCurrentLsn()));

            addHelpType('relational_replication_connected_standbys', 'Number of currently streaming standby replicas.', 'gauge');
            addSample('relational_replication_connected_standbys', {}, repl.standbys?.size ?? 0);
        }

        const mem = process.memoryUsage();
        addHelpType('relational_nodejs_heap_used_bytes', 'Node.js V8 used heap size in bytes.', 'gauge');
        addSample('relational_nodejs_heap_used_bytes', {}, mem.heapUsed);

        addHelpType('relational_nodejs_heap_total_bytes', 'Node.js V8 total allocated heap size in bytes.', 'gauge');
        addSample('relational_nodejs_heap_total_bytes', {}, mem.heapTotal);

        addHelpType('relational_nodejs_rss_bytes', 'Resident set size of the server process in bytes.', 'gauge');
        addSample('relational_nodejs_rss_bytes', {}, mem.rss);

        const elP50 = this._eventLoopHistogram ? this._eventLoopHistogram.percentile(50) / 1e9 : 0;
        const elP95 = this._eventLoopHistogram ? this._eventLoopHistogram.percentile(95) / 1e9 : 0;
        const elP99 = this._eventLoopHistogram ? this._eventLoopHistogram.percentile(99) / 1e9 : 0;
        addHelpType('relational_nodejs_eventloop_lag_seconds', 'Node.js event-loop delay percentiles in seconds.', 'gauge');
        addSample('relational_nodejs_eventloop_lag_seconds', { quantile: 'p50' }, Number(elP50.toFixed(6)));
        addSample('relational_nodejs_eventloop_lag_seconds', { quantile: 'p95' }, Number(elP95.toFixed(6)));
        addSample('relational_nodejs_eventloop_lag_seconds', { quantile: 'p99' }, Number(elP99.toFixed(6)));

        addHelpType('relational_process_uptime_seconds', 'Process uptime in seconds.', 'gauge');
        addSample('relational_process_uptime_seconds', {}, Number(process.uptime().toFixed(3)));

        return `${lines.join('\n')}\n`;
    }
}

const defaultMetricsRegistry = new MetricsRegistry();

/**
 * Returns the shared process-wide MetricsRegistry singleton.
 * @returns {MetricsRegistry}
 */
export function getMetricsRegistry() {
    return defaultMetricsRegistry;
}
