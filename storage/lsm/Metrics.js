export const DEFAULT_LATENCY_BUCKETS_MS = Object.freeze([
    0.1, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000
]);

export const LSM_METRIC_DESCRIPTIONS = Object.freeze({
    counters: {
        lsm_get_total: 'Total LSM get operations',
        lsm_put_total: 'Total LSM put operations',
        lsm_delete_total: 'Total LSM delete operations',
        lsm_batch_total: 'Total LSM batch operations',
        lsm_bloom_positive: 'Total Bloom filter positive probes',
        lsm_bloom_negative: 'Total Bloom filter negative probes (avoided disk I/O)',
        lsm_cache_hit: 'Total SSTable block cache hits',
        lsm_cache_miss: 'Total SSTable block cache misses',
        lsm_compaction_bytes_written: 'Total bytes written by SSTable/blob compaction',
        lsm_compaction_count: 'Total completed compaction jobs',
        lsm_flush_count: 'Total completed memtable flushes',
        lsm_flush_bytes_written: 'Total bytes written by memtable flushes',
        lsm_tombstones_dropped_total: 'Total tombstones garbage-collected during compaction',
        lsm_write_stall_count: 'Total write stall and slowdown events'
    },
    gauges: {
        lsm_memtable_size_bytes: 'Current active and immutable memtable bytes',
        lsm_immutable_memtable_count: 'Current queued immutable memtables awaiting flush',
        lsm_l0_file_count: 'Current L0 SSTable count',
        lsm_pending_compaction_bytes: 'Estimated excess bytes awaiting leveled compaction',
        lsm_block_cache_size_bytes: 'Current SSTable block cache memory usage in bytes',
        lsm_write_stall_active: 'Whether write backpressure is currently active (1) or normal (0)'
    },
    labeledGauges: {
        lsm_level_bytes: 'Total SSTable bytes stored at each compaction level'
    },
    histograms: {
        lsm_get_latency_ms: 'Get operation latency in milliseconds',
        lsm_put_latency_ms: 'Put/batch operation latency in milliseconds',
        lsm_compaction_duration_ms: 'Compaction job duration in milliseconds',
        lsm_flush_duration_ms: 'Memtable flush duration in milliseconds'
    }
});

function escapeLabelValue(value) {
    return String(value)
        .replace(/\\/g, '\\\\')
        .replace(/"/g, '\\"')
        .replace(/\n/g, '\\n');
}

function formatLabels(labels) {
    if (!labels) return '';
    const entries = Object.entries(labels);
    if (entries.length === 0) return '';
    return `{${entries.map(([k, v]) => `${k}="${escapeLabelValue(v)}"`).join(',')}}`;
}

function normalizeBuckets(buckets) {
    if (!Array.isArray(buckets) || buckets.length === 0) {
        throw new RangeError('Histogram buckets must be a non-empty ascending array of positive numbers');
    }
    let prev = 0;
    for (const b of buckets) {
        if (typeof b !== 'number' || !Number.isFinite(b) || b <= prev) {
            throw new RangeError(`Invalid histogram bucket boundary "${b}": must be strictly ascending > 0`);
        }
        prev = b;
    }
    return Object.freeze([...buckets]);
}

function serializeLabelKey(labels) {
    if (!labels || typeof labels !== 'object') return '';
    const entries = Object.entries(labels).sort((a, b) => a[0].localeCompare(b[0]));
    return JSON.stringify(entries);
}

/**
 * Low-overhead telemetry collector for LSM-tree storage operations, caching, Bloom filters,
 * level occupancy, and compaction/flush latency distributions.
 * Supports JSON snapshots and Prometheus Text Exposition Format 0.0.4 export.
 */
export class LSMMetrics {
    /**
     * @param {Object} [options={}]
     * @param {number[]} [options.buckets=DEFAULT_LATENCY_BUCKETS_MS] - Ascending latency histogram upper bounds (ms)
     */
    constructor(options = {}) {
        this.buckets = options.buckets !== undefined
            ? normalizeBuckets(options.buckets)
            : DEFAULT_LATENCY_BUCKETS_MS;
        this.counters = new Map();
        this.gauges = new Map();
        /** @type {Map<string, Map<string, { labels: Object, value: number }>>} */
        this.labeledGauges = new Map();
        /** @type {Map<string, { boundaries: readonly number[], counts: Float64Array, sum: number, count: number }>} */
        this.histograms = new Map();
        /** @type {(() => void)|null} */
        this._gaugeSyncFn = null;
        this.reset();
    }

    /**
     * Register a lazy synchronization callback invoked before reading snapshots (`toJSON` / `toPrometheus`)
     * so gauges reflect live storage state without per-write update overhead.
     * @param {(() => void)|null} fn
     */
    setGaugeSync(fn) {
        this._gaugeSyncFn = typeof fn === 'function' ? fn : null;
    }

    _syncGauges() {
        if (this._gaugeSyncFn) {
            this._gaugeSyncFn();
        }
    }

    /**
     * Reset all standard and custom counters, gauges, and histograms to zero.
     */
    reset() {
        this.counters.clear();
        this.gauges.clear();
        this.labeledGauges.clear();
        this.histograms.clear();

        for (const name of Object.keys(LSM_METRIC_DESCRIPTIONS.counters)) {
            this.counters.set(name, 0);
        }
        for (const name of Object.keys(LSM_METRIC_DESCRIPTIONS.gauges)) {
            this.gauges.set(name, 0);
        }
        for (const name of Object.keys(LSM_METRIC_DESCRIPTIONS.labeledGauges)) {
            this.labeledGauges.set(name, new Map());
        }
        for (const name of Object.keys(LSM_METRIC_DESCRIPTIONS.histograms)) {
            this._ensureHistogram(name);
        }
    }

    _ensureHistogram(name) {
        let hist = this.histograms.get(name);
        if (!hist) {
            hist = {
                boundaries: this.buckets,
                counts: new Float64Array(this.buckets.length),
                sum: 0,
                count: 0
            };
            this.histograms.set(name, hist);
        }
        return hist;
    }

    /**
     * Increment a monotonically increasing counter in O(1) time.
     * @param {string} name
     * @param {number} [delta=1]
     */
    incrementCounter(name, delta = 1) {
        if (typeof delta !== 'number' || !Number.isFinite(delta) || delta < 0) {
            throw new RangeError(`Invalid counter delta "${delta}": expected a finite number >= 0`);
        }
        this.counters.set(name, (this.counters.get(name) ?? 0) + delta);
    }

    /**
     * Return the current value of a counter (`0` if unset).
     * @param {string} name
     * @returns {number}
     */
    getCounter(name) {
        return this.counters.get(name) ?? 0;
    }

    /**
     * Set a scalar gauge or labeled gauge sample.
     * @param {string} name
     * @param {number} value
     * @param {Object|null} [labels=null]
     */
    setGauge(name, value, labels = null) {
        if (typeof value !== 'number' || !Number.isFinite(value)) {
            throw new RangeError(`Invalid gauge value "${value}": expected a finite number`);
        }
        if (labels && Object.keys(labels).length > 0) {
            let seriesMap = this.labeledGauges.get(name);
            if (!seriesMap) {
                seriesMap = new Map();
                this.labeledGauges.set(name, seriesMap);
            }
            const key = serializeLabelKey(labels);
            seriesMap.set(key, { labels: { ...labels }, value });
            return;
        }
        this.gauges.set(name, value);
    }

    /**
     * Return the current value of a gauge (`0` if unset).
     * @param {string} name
     * @param {Object|null} [labels=null]
     * @returns {number}
     */
    getGauge(name, labels = null) {
        if (labels && Object.keys(labels).length > 0) {
            const seriesMap = this.labeledGauges.get(name);
            if (!seriesMap) return 0;
            return seriesMap.get(serializeLabelKey(labels))?.value ?? 0;
        }
        return this.gauges.get(name) ?? 0;
    }

    /**
     * Record a duration observation (in ms) into cumulative histogram buckets without allocating.
     * @param {string} name
     * @param {number} durationMs
     */
    recordLatency(name, durationMs) {
        const safeMs = typeof durationMs === 'number' && Number.isFinite(durationMs) && durationMs >= 0
            ? durationMs
            : 0;
        const hist = this._ensureHistogram(name);
        hist.sum += safeMs;
        hist.count += 1;
        const { boundaries, counts } = hist;
        for (let i = 0; i < boundaries.length; i++) {
            if (safeMs <= boundaries[i]) {
                counts[i] += 1;
            }
        }
    }

    /**
     * Return a structured snapshot of a latency histogram.
     * @param {string} name
     * @returns {{ buckets: Array<{ le: number, count: number }>, sum: number, count: number, avg: number }}
     */
    getHistogram(name) {
        const hist = this.histograms.get(name);
        if (!hist) {
            return {
                buckets: this.buckets.map((le) => ({ le, count: 0 })),
                sum: 0,
                count: 0,
                avg: 0
            };
        }
        return {
            buckets: hist.boundaries.map((le, idx) => ({ le, count: hist.counts[idx] })),
            sum: hist.sum,
            count: hist.count,
            avg: hist.count > 0 ? hist.sum / hist.count : 0
        };
    }

    /**
     * Export all counters, gauges, labeled gauges, and histograms as plain JSON-serializable objects.
     * @returns {Object}
     */
    toJSON() {
        this._syncGauges();

        const counters = {};
        for (const [name, value] of this.counters.entries()) {
            counters[name] = value;
        }

        const gauges = {};
        for (const [name, value] of this.gauges.entries()) {
            gauges[name] = value;
        }

        const labeledGauges = {};
        for (const [name, seriesMap] of this.labeledGauges.entries()) {
            labeledGauges[name] = [];
            for (const { labels, value } of seriesMap.values()) {
                labeledGauges[name].push({ labels: { ...labels }, value });
            }
        }

        const histograms = {};
        for (const name of this.histograms.keys()) {
            histograms[name] = this.getHistogram(name);
        }

        return { counters, gauges, labeledGauges, histograms };
    }

    /**
     * Render all metrics in Prometheus Text Exposition Format 0.0.4.
     * @param {Object|null} [extraLabels=null] - Optional fixed labels applied to every exported sample
     * @returns {string}
     */
    toPrometheus(extraLabels = null) {
        this._syncGauges();
        const baseLabels = extraLabels ? { ...extraLabels } : {};
        const lines = [];

        const emitHeader = (name, help, type) => {
            lines.push(`# HELP ${name} ${help}`);
            lines.push(`# TYPE ${name} ${type}`);
        };

        for (const [name, value] of [...this.counters.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
            const help = LSM_METRIC_DESCRIPTIONS.counters[name] || `LSM counter ${name}`;
            emitHeader(name, help, 'counter');
            lines.push(`${name}${formatLabels(baseLabels)} ${value}`);
        }

        for (const [name, value] of [...this.gauges.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
            const help = LSM_METRIC_DESCRIPTIONS.gauges[name] || `LSM gauge ${name}`;
            emitHeader(name, help, 'gauge');
            lines.push(`${name}${formatLabels(baseLabels)} ${value}`);
        }

        for (const [name, seriesMap] of [...this.labeledGauges.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
            const help = LSM_METRIC_DESCRIPTIONS.labeledGauges[name] || `LSM gauge ${name}`;
            emitHeader(name, help, 'gauge');
            if (seriesMap.size === 0) {
                lines.push(`${name}${formatLabels({ ...baseLabels, level: '0' })} 0`);
            } else {
                for (const { labels, value } of seriesMap.values()) {
                    lines.push(`${name}${formatLabels({ ...baseLabels, ...labels })} ${value}`);
                }
            }
        }

        for (const [name, hist] of [...this.histograms.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
            const help = LSM_METRIC_DESCRIPTIONS.histograms[name] || `LSM latency histogram ${name}`;
            emitHeader(name, help, 'histogram');
            for (let i = 0; i < hist.boundaries.length; i++) {
                const labels = { ...baseLabels, le: String(hist.boundaries[i]) };
                lines.push(`${name}_bucket${formatLabels(labels)} ${hist.counts[i]}`);
            }
            lines.push(`${name}_bucket${formatLabels({ ...baseLabels, le: '+Inf' })} ${hist.count}`);
            lines.push(`${name}_sum${formatLabels(baseLabels)} ${Number(hist.sum.toFixed(6))}`);
            lines.push(`${name}_count${formatLabels(baseLabels)} ${hist.count}`);
        }

        return `${lines.join('\n')}\n`;
    }
}
