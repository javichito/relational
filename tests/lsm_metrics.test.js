import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { LSMMetrics, DEFAULT_LATENCY_BUCKETS_MS } from '../storage/lsm/Metrics.js';
import { BlockCache } from '../storage/lsm/BlockCache.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { encodeVersionedKey } from '../storage/lsm/mvccUtils.js';
import { MetricsRegistry } from '../utils/MetricsRegistry.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-lsm-metrics-'));
}

describe('LSM Storage Metrics and Observability (#60)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    describe('LSMMetrics unit tests', () => {
        test('tracks counters, scalar & labeled gauges, histograms, and exports JSON & Prometheus', () => {
            expect(() => new LSMMetrics({ buckets: [] })).toThrow(RangeError);
            expect(() => new LSMMetrics({ buckets: [5, 2] })).toThrow(RangeError);

            const metrics = new LSMMetrics({ buckets: [1, 5, 10] });
            expect(DEFAULT_LATENCY_BUCKETS_MS.length).toBeGreaterThan(5);

            expect(() => metrics.incrementCounter('lsm_get_total', -1)).toThrow(RangeError);
            expect(() => metrics.setGauge('lsm_l0_file_count', Number.NaN)).toThrow(RangeError);

            metrics.incrementCounter('lsm_get_total');
            metrics.incrementCounter('lsm_get_total', 4);
            expect(metrics.getCounter('lsm_get_total')).toBe(5);
            expect(metrics.getCounter('unknown_counter')).toBe(0);

            metrics.setGauge('lsm_l0_file_count', 3);
            metrics.setGauge('lsm_level_bytes', 1024, { level: '0' });
            metrics.setGauge('lsm_level_bytes', 8192, { level: '1' });
            expect(metrics.getGauge('lsm_l0_file_count')).toBe(3);
            expect(metrics.getGauge('lsm_level_bytes', { level: '1' })).toBe(8192);
            expect(metrics.getGauge('lsm_level_bytes', { level: '99' })).toBe(0);

            metrics.recordLatency('lsm_get_latency_ms', 0.5);
            metrics.recordLatency('lsm_get_latency_ms', 3.5);
            metrics.recordLatency('lsm_get_latency_ms', 12);

            const hist = metrics.getHistogram('lsm_get_latency_ms');
            expect(hist.count).toBe(3);
            expect(hist.sum).toBeCloseTo(16, 6);
            expect(hist.avg).toBeCloseTo(16 / 3, 6);
            expect(hist.buckets).toEqual([
                { le: 1, count: 1 },
                { le: 5, count: 2 },
                { le: 10, count: 2 }
            ]);

            const json = metrics.toJSON();
            expect(json.counters.lsm_get_total).toBe(5);
            expect(json.gauges.lsm_l0_file_count).toBe(3);
            expect(json.labeledGauges.lsm_level_bytes).toEqual([
                { labels: { level: '0' }, value: 1024 },
                { labels: { level: '1' }, value: 8192 }
            ]);

            const prom = metrics.toPrometheus({ instance: 'primary' });
            expect(prom).toContain('# HELP lsm_get_total Total LSM get operations');
            expect(prom).toContain('# TYPE lsm_get_total counter');
            expect(prom).toContain('lsm_get_total{instance="primary"} 5');
            expect(prom).toContain('lsm_level_bytes{instance="primary",level="1"} 8192');
            expect(prom).toContain('lsm_get_latency_ms_bucket{instance="primary",le="1"} 1');
            expect(prom).toContain('lsm_get_latency_ms_bucket{instance="primary",le="5"} 2');
            expect(prom).toContain('lsm_get_latency_ms_bucket{instance="primary",le="+Inf"} 3');
            expect(prom).toContain('lsm_get_latency_ms_sum{instance="primary"} 16');
            expect(prom).toContain('lsm_get_latency_ms_count{instance="primary"} 3');

            metrics.reset();
            expect(metrics.getCounter('lsm_get_total')).toBe(0);
            expect(metrics.getGauge('lsm_l0_file_count')).toBe(0);
            expect(metrics.getHistogram('lsm_get_latency_ms').count).toBe(0);
        });
    });

    describe('BlockCache standalone metrics instrumentation', () => {
        test('increments lsm_cache_hit and lsm_cache_miss when metrics is explicitly attached', () => {
            const metrics = new LSMMetrics();
            const cache = new BlockCache(4096, { metrics });

            expect(cache.get('/tmp/000001.sst', 0)).toBeNull();
            cache.put('/tmp/000001.sst', 0, [{ key: 'a', value: 1 }], 128);
            expect(cache.get('/tmp/000001.sst', 0)).toEqual([{ key: 'a', value: 1 }]);
            expect(cache.get('/tmp/000001.sst', 0)).toEqual([{ key: 'a', value: 1 }]);

            expect(metrics.getCounter('lsm_cache_miss')).toBe(1);
            expect(metrics.getCounter('lsm_cache_hit')).toBe(2);
        });
    });

    describe('LSMTree instrumentation integration tests', () => {
        test('records read/write, bloom filter, block cache, flush, compaction, and level gauges', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            const lsm = new LSMTree(dir, {
                l0CompactionTrigger: 10
            });
            await lsm.open();

            try {
                // Memtable write telemetry
                await lsm.put('k1', 'v1');
                await lsm.put('k2', 'v2');
                await lsm.batch([
                    { type: 'put', key: 'k3', value: 'v3' },
                    { type: 'del', key: 'k1' }
                ]);
                await lsm.delete('k_absent');

                let snap = lsm.getMetrics().toJSON();
                expect(snap.counters.lsm_put_total).toBe(3); // 2 puts + 1 put inside batch
                expect(snap.counters.lsm_delete_total).toBe(2); // 1 batch del + 1 delete
                expect(snap.counters.lsm_batch_total).toBe(1);
                expect(snap.gauges.lsm_memtable_size_bytes).toBeGreaterThan(0);

                // Flush to L0
                await lsm.flushLocal();
                snap = lsm.getMetrics().toJSON();
                expect(snap.counters.lsm_flush_count).toBe(1);
                expect(snap.counters.lsm_flush_bytes_written).toBeGreaterThan(0);
                expect(snap.histograms.lsm_flush_duration_ms.count).toBe(1);
                expect(snap.gauges.lsm_l0_file_count).toBe(1);
                expect(snap.gauges.lsm_memtable_size_bytes).toBe(0);

                const l0Gauge = snap.labeledGauges.lsm_level_bytes.find((e) => e.labels.level === '0');
                expect(l0Gauge.value).toBeGreaterThan(0);

                // First get for existing key -> bloom positive + block cache miss
                expect(await lsm.get('k2')).toBe('v2');
                // Second get for same key -> bloom positive + block cache hit (no double-counting!)
                expect(await lsm.get('k2')).toBe('v2');
                // Definitely absent key inside [k1, k_absent] -> hits SSTable Bloom negative, no extra cache miss
                expect(await lsm.get('k2_missing')).toBeNull();

                snap = lsm.getMetrics().toJSON();
                expect(snap.counters.lsm_get_total).toBe(3);
                expect(snap.counters.lsm_bloom_positive).toBe(2);
                expect(snap.counters.lsm_bloom_negative).toBe(1);
                expect(snap.counters.lsm_cache_miss).toBe(1);
                expect(snap.counters.lsm_cache_hit).toBe(1);
                expect(snap.gauges.lsm_block_cache_size_bytes).toBeGreaterThan(0);
                expect(snap.histograms.lsm_get_latency_ms.count).toBe(3);

                // Write another L0 file + major compaction drops tombstones and records compaction metrics
                await lsm.put('k4', 'v4');
                await lsm.flushLocal();
                await lsm.compact();

                snap = lsm.getMetrics().toJSON();
                expect(snap.counters.lsm_compaction_count).toBe(1);
                expect(snap.counters.lsm_compaction_bytes_written).toBeGreaterThan(0);
                expect(snap.counters.lsm_tombstones_dropped_total).toBe(2); // k1 and k_absent tombstones dropped
                expect(snap.histograms.lsm_compaction_duration_ms.count).toBe(1);
                expect(snap.gauges.lsm_l0_file_count).toBe(0);

                const l1Gauge = snap.labeledGauges.lsm_level_bytes.find((e) => e.labels.level === '1');
                expect(l1Gauge.value).toBeGreaterThan(0);
            } finally {
                await lsm.close();
            }
        });

        test('tracks write stalls, MVCC point lookups, and external UnifiedWal batches', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            let nowMs = 1000;
            const lsm = new LSMTree(dir, {
                l0CompactionTrigger: 10,
                writeController: {
                    l0SlowdownTrigger: 1,
                    l0StopTrigger: 5,
                    l0SlowdownStepMs: 5,
                    nowFn: () => nowMs,
                    sleepFn: async (ms) => {
                        nowMs += ms;
                    }
                }
            });
            await lsm.open();

            try {
                lsm.applyExternalBatchSync([
                    { type: 'put', key: encodeVersionedKey('mvcc_k', 1), value: 'v1' }
                ]);
                await lsm.flushLocal();
                expect(lsm.getL0FileCount()).toBe(1);

                // Triggers L0 slowdown -> lsm_write_stall_count increments and lsm_write_stall_active === 1
                await lsm.put('extra', 'val');
                expect(await lsm.getVersioned('mvcc_k', 1)).toBe('v1');

                const json = lsm.getMetrics().toJSON();
                expect(json.counters.lsm_batch_total).toBe(1);
                expect(json.counters.lsm_write_stall_count).toBe(1);
                expect(json.gauges.lsm_write_stall_active).toBe(1);
                expect(json.counters.lsm_get_total).toBeGreaterThanOrEqual(1);

                const prom = lsm.metrics.toPrometheus();
                expect(prom).toContain('lsm_write_stall_active 1');
                expect(prom).toContain('lsm_write_stall_count 1');
            } finally {
                await lsm.close();
            }
        });

        test('MetricsRegistry.renderPrometheus exports aggregated per-database LSM metrics cleanly', async () => {
            const dir1 = await makeTempDir();
            const dir2 = await makeTempDir();
            tempDirs.push(dir1, dir2);

            const lsm1 = new LSMTree(dir1);
            const lsm2 = new LSMTree(dir2);
            await lsm1.open();
            await lsm2.open();

            try {
                await lsm1.put('a', '1');
                await lsm1.flushLocal();
                await lsm2.put('b', '2');
                await lsm2.get('b');

                const fakeDbManager = {
                    databases: new Map([
                        ['db_alpha', { lsm: lsm1 }],
                        ['db_beta', { lsm: lsm2 }]
                    ])
                };

                const registry = new MetricsRegistry();
                const prom = registry.renderPrometheus({ databaseManager: fakeDbManager });

                // Each metric family declares # HELP / # TYPE exactly once across all databases
                expect(prom.match(/^# HELP lsm_put_total /gm)).toHaveLength(1);
                expect(prom.match(/^# TYPE lsm_get_latency_ms histogram$/gm)).toHaveLength(1);

                expect(prom).toContain('lsm_put_total{database="db_alpha"} 1');
                expect(prom).toContain('lsm_put_total{database="db_beta"} 1');
                expect(prom).toContain('lsm_flush_count{database="db_alpha"} 1');
                expect(prom).toContain('lsm_get_total{database="db_beta"} 1');
                expect(prom).toContain('lsm_l0_file_count{database="db_alpha"} 1');
                expect(prom).toContain('lsm_level_bytes{database="db_alpha",level="0"}');
                expect(prom).toContain('lsm_get_latency_ms_count{database="db_beta"} 1');
                expect(prom).toContain('lsm_get_latency_ms_bucket{database="db_beta",le="+Inf"} 1');
            } finally {
                await lsm1.close();
                await lsm2.close();
            }
        });
    });
});
