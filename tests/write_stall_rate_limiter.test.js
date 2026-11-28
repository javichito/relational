import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import {
    WriteController,
    RateLimiter,
    WRITE_CONTROLLER_STATES
} from '../storage/lsm/WriteController.js';
import { parseWriteControllerConfig } from '../utils/config.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-write-ctrl-'));
}

describe('Write Stall Controller and Rate Limiter (#58)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    describe('WriteController unit tests', () => {
        test('validates thresholds and computes states across L0, memtable, and pending bytes', () => {
            expect(() => new WriteController({ maxMemtableCount: 0 })).toThrow(RangeError);
            expect(() => new WriteController({ l0SlowdownTrigger: 10, l0StopTrigger: 8 })).toThrow(RangeError);
            expect(() => new WriteController({ softLimit: 1000, hardLimit: 500 })).toThrow(RangeError);

            const wc = new WriteController({
                maxMemtableCount: 4,
                l0SlowdownTrigger: 4,
                l0StopTrigger: 8,
                softLimit: 1000,
                hardLimit: 4000,
                l0SlowdownStepMs: 10,
                maxSlowdownDelayMs: 500
            });

            const mockLsm = (l0, memtables, pending) => ({
                getL0FileCount: () => l0,
                getMemtableCount: () => memtables,
                getPendingCompactionBytes: () => pending
            });

            // Normal
            let res = wc.checkWriteAllowed(mockLsm(2, 1, 200));
            expect(res).toEqual({
                allowed: true,
                state: WRITE_CONTROLLER_STATES.NORMAL,
                reason: null,
                category: null,
                waitMs: 0
            });
            expect(wc.isStalled()).toBe(false);

            // L0 slowdown
            res = wc.checkWriteAllowed(mockLsm(5, 1, 0));
            expect(res).toEqual({
                allowed: true,
                state: WRITE_CONTROLLER_STATES.DELAYED,
                reason: 'L0_SLOWDOWN',
                category: 'l0',
                waitMs: 20
            });
            expect(wc.isStalled()).toBe(true);

            // Pending bytes slowdown
            res = wc.checkWriteAllowed(mockLsm(1, 0, 2000));
            expect(res).toEqual({
                allowed: true,
                state: WRITE_CONTROLLER_STATES.DELAYED,
                reason: 'PENDING_BYTES_SLOWDOWN',
                category: 'pendingBytes',
                waitMs: 50
            });

            // Hard stops take precedence over slowdowns
            expect(wc.checkWriteAllowed(mockLsm(8, 0, 0))).toMatchObject({
                allowed: false,
                state: WRITE_CONTROLLER_STATES.STOPPED,
                reason: 'L0_STOP',
                category: 'l0'
            });
            expect(wc.checkWriteAllowed(mockLsm(2, 4, 0))).toMatchObject({
                allowed: false,
                state: WRITE_CONTROLLER_STATES.STOPPED,
                reason: 'MEMTABLE_STOP',
                category: 'memtable'
            });
            expect(wc.checkWriteAllowed(mockLsm(2, 1, 4000))).toMatchObject({
                allowed: false,
                state: WRITE_CONTROLLER_STATES.STOPPED,
                reason: 'PENDING_BYTES_STOP',
                category: 'pendingBytes'
            });

            wc.recordStall('l0', 25, true);
            wc.recordStall('l0', 10, false);
            const stats = wc.getStats(mockLsm(2, 1, 100));
            expect(stats.writeStalls.l0).toEqual({ count: 2, totalMs: 35, stops: 1, slowdowns: 1 });
            expect(stats.l0FileCount).toBe(2);
            expect(stats.memtableCount).toBe(1);
            expect(stats.pendingCompactionBytes).toBe(100);
        });
    });

    describe('RateLimiter unit tests', () => {
        test('enforces sustained rate, chunks oversized bursts, and serializes concurrent requests', async () => {
            expect(() => new RateLimiter(0)).toThrow(RangeError);
            expect(() => new RateLimiter(1000, { burstBytes: -1 })).toThrow(RangeError);

            let nowMs = 0;
            const sleepCalls = [];
            const limiter = new RateLimiter(1000, {
                burstBytes: 500,
                nowFn: () => nowMs,
                sleepFn: async (ms) => {
                    sleepCalls.push(ms);
                    nowMs += ms;
                }
            });

            expect(await limiter.request(0)).toBe(0);

            // First 500B fit immediately inside initial burst bucket
            expect(await limiter.request(500)).toBe(0);
            expect(sleepCalls).toEqual([]);

            // Next 250B requires waiting 250ms at 1000 B/s
            expect(await limiter.request(250)).toBe(250);
            expect(sleepCalls).toEqual([250]);

            // Oversized 1200B request (> 500B burstBytes) drains cleanly in 500 + 500 + 200 chunks
            const bigWait = await limiter.request(1200);
            expect(bigWait).toBe(1200);

            // Concurrent requests serialize cleanly without token double-spending
            const [w1, w2] = await Promise.all([limiter.request(400), limiter.request(400)]);
            expect(w1 + w2).toBe(800);

            const stats = limiter.getStats();
            expect(stats.totalRequests).toBe(5);
            expect(stats.totalBytes).toBe(2750);
            expect(stats.throttledRequests).toBe(4);
            expect(stats.totalWaitMs).toBe(2250);
        });
    });

    describe('parseWriteControllerConfig', () => {
        test('parses valid environment settings and rejects invalid bounds', () => {
            const defaults = parseWriteControllerConfig({});
            expect(defaults.writeController.maxMemtableCount).toBe(4);
            expect(defaults.writeController.l0SlowdownTrigger).toBe(8);
            expect(defaults.writeController.l0StopTrigger).toBe(12);
            expect(defaults.rateLimiter).toBeNull();

            const custom = parseWriteControllerConfig({
                LSM_MAX_MEMTABLE_COUNT: '6',
                LSM_L0_SLOWDOWN_TRIGGER: '5',
                LSM_L0_STOP_TRIGGER: '10',
                LSM_SOFT_PENDING_COMPACTION_BYTES: '1048576',
                LSM_HARD_PENDING_COMPACTION_BYTES: '4194304',
                LSM_RATE_LIMIT_BYTES_PER_SEC: '5242880'
            });
            expect(custom.writeController).toEqual({
                maxMemtableCount: 6,
                l0SlowdownTrigger: 5,
                l0StopTrigger: 10,
                softPendingCompactionLimit: 1048576,
                hardPendingCompactionLimit: 4194304
            });
            expect(custom.rateLimiter).toEqual({ bytesPerSecond: 5242880 });

            expect(() => parseWriteControllerConfig({ LSM_MAX_MEMTABLE_COUNT: '0' })).toThrow();
            expect(() => parseWriteControllerConfig({
                LSM_L0_SLOWDOWN_TRIGGER: '10',
                LSM_L0_STOP_TRIGGER: '5'
            })).toThrow();
            expect(() => parseWriteControllerConfig({
                LSM_SOFT_PENDING_COMPACTION_BYTES: '5000',
                LSM_HARD_PENDING_COMPACTION_BYTES: '1000'
            })).toThrow();
        });
    });

    describe('LSMTree backpressure integration tests', () => {
        test('throttles writes when L0 reaches l0SlowdownTrigger without stopping compaction', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            let nowMs = 10_000;
            const delays = [];
            const lsm = new LSMTree(dir, {
                l0CompactionTrigger: 10,
                writeController: {
                    l0SlowdownTrigger: 2,
                    l0StopTrigger: 5,
                    l0SlowdownStepMs: 15,
                    nowFn: () => nowMs,
                    sleepFn: async (ms) => {
                        delays.push(ms);
                        nowMs += ms;
                    }
                }
            });
            await lsm.open();

            try {
                await lsm.put('k1', 'v1');
                await lsm.flushLocal();
                await lsm.put('k2', 'v2');
                await lsm.flushLocal();

                expect(lsm.getL0FileCount()).toBe(2);
                await lsm.put('k3', 'v3');
                expect(delays).toEqual([15]);

                const stats = lsm.getStats();
                expect(stats.currentState).toBe(WRITE_CONTROLLER_STATES.DELAYED);
                expect(stats.writeStalls.l0).toEqual({
                    count: 1,
                    totalMs: 15,
                    stops: 0,
                    slowdowns: 1
                });
            } finally {
                await lsm.close();
            }
        });

        test('stalls writes at l0StopTrigger until background compaction reduces L0 file count', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            const lsm = new LSMTree(dir, {
                l0CompactionTrigger: 2,
                writeController: {
                    l0SlowdownTrigger: 2,
                    l0StopTrigger: 3
                }
            });
            await lsm.open();

            const originalWorker = lsm._runCompactionWorker.bind(lsm);
            let releaseWorker;
            const workerStarted = new Promise((resolve) => {
                lsm._runCompactionWorker = async (payload) => {
                    resolve();
                    await new Promise((r) => {
                        releaseWorker = r;
                    });
                    return originalWorker(payload);
                };
            });

            try {
                // Create 3 L0 SSTables so compaction is running (held by gate) and L0 == l0StopTrigger
                await lsm.put('k1', 'v1');
                await lsm.flushLocal();
                await lsm.put('k2', 'v2');
                await lsm.flushLocal();
                await lsm.put('k3', 'v3');
                await lsm.flushLocal();

                await workerStarted;
                expect(lsm.getL0FileCount()).toBe(3);

                let blockedFinished = false;
                const stalledPut = lsm.put('k4', 'after_l0_stall').then(() => {
                    blockedFinished = true;
                });

                await new Promise((r) => setTimeout(r, 25));
                expect(blockedFinished).toBe(false);
                expect(lsm.getWriteControllerStats().currentState).toBe(WRITE_CONTROLLER_STATES.STOPPED);

                // Unblock compaction worker so L0 compacts to L1 and wakes the stalled writer
                releaseWorker();
                await stalledPut;

                expect(blockedFinished).toBe(true);
                expect(await lsm.get('k4')).toBe('after_l0_stall');
                const stats = lsm.getWriteControllerStats();
                expect(stats.currentState).toBe(WRITE_CONTROLLER_STATES.NORMAL);
                expect(stats.writeStalls.l0.stops).toBeGreaterThanOrEqual(1);
                expect(stats.writeStalls.l0.totalMs).toBeGreaterThanOrEqual(0);
            } finally {
                if (releaseWorker) releaseWorker();
                await lsm.close();
            }
        });

        test('stalls and delays on pending compaction bytes limits and recovers after compaction', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            let nowMs = 50_000;
            const delays = [];
            const lsm = new LSMTree(dir, {
                maxLevels: 3,
                l0CompactionTrigger: 1,
                level1MaxBytes: 50,
                levelSizeMultiplier: 100,
                writeController: {
                    l0SlowdownTrigger: 10,
                    l0StopTrigger: 20,
                    softPendingCompactionLimit: 300,
                    hardPendingCompactionLimit: 550,
                    nowFn: () => nowMs,
                    sleepFn: async (ms) => {
                        delays.push(ms);
                        nowMs += ms;
                    }
                }
            });
            await lsm.open();

            const originalWorker = lsm._runCompactionWorker.bind(lsm);
            let releaseWorker = null;
            let workerStartedResolve = null;

            lsm._runCompactionWorker = async (payload) => {
                if (workerStartedResolve) {
                    workerStartedResolve();
                    workerStartedResolve = null;
                }
                await new Promise((r) => {
                    releaseWorker = r;
                });
                return originalWorker(payload);
            };

            try {
                // Create 2 small incompressible L0 files (> 1 l0CompactionTrigger, ~450B total: between 300B soft and 650B hard)
                const firstWorkerPaused = new Promise((r) => {
                    workerStartedResolve = r;
                });
                await lsm.put('seed1', crypto.randomBytes(60).toString('hex'));
                await lsm.flushLocal();
                await lsm.put('seed2', crypto.randomBytes(60).toString('hex'));
                await lsm.flushLocal();
                await firstWorkerPaused;

                const softPending = lsm.getPendingCompactionBytes();
                expect(softPending).toBeGreaterThanOrEqual(300);
                expect(softPending).toBeLessThan(550);

                // Write under soft pending limit experiences PENDING_BYTES_SLOWDOWN
                await lsm.put('slow_ok', crypto.randomBytes(100).toString('hex'));
                expect(delays.length).toBeGreaterThanOrEqual(1);
                expect(lsm.getWriteControllerStats().currentState).toBe(WRITE_CONTROLLER_STATES.DELAYED);
                expect(lsm.getWriteControllerStats().writeStalls.pendingBytes.slowdowns).toBe(1);

                // Flush a 3rd L0 file while compaction is still held -> pendingCompactionBytes >= 550 (hard stop!)
                await lsm.flushLocal();
                expect(lsm.getPendingCompactionBytes()).toBeGreaterThanOrEqual(550);

                let done = false;
                const blocked = lsm.put('k_after_pending_stop', 'ok').then(() => {
                    done = true;
                });
                await new Promise((r) => setTimeout(r, 25));
                expect(done).toBe(false);
                expect(lsm.getWriteControllerStats().currentState).toBe(WRITE_CONTROLLER_STATES.STOPPED);

                // Unblock compaction workers until L0 & pending bytes drain
                const originalCompaction = lsm._runCompactionWorker;
                lsm._runCompactionWorker = originalWorker;
                if (releaseWorker) releaseWorker();

                await blocked;
                expect(done).toBe(true);
                expect(await lsm.get('k_after_pending_stop')).toBe('ok');
                expect(lsm.getWriteControllerStats().writeStalls.pendingBytes.stops).toBeGreaterThanOrEqual(1);
                expect(originalCompaction).toBeDefined();
            } finally {
                if (releaseWorker) releaseWorker();
                await lsm.close();
            }
        });

        test('stalls on MEMTABLE_STOP via WriteController and records memtable stall stats', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            const lsm = new LSMTree(dir, {
                writeController: {
                    maxMemtableCount: 2,
                    l0SlowdownTrigger: 10,
                    l0StopTrigger: 12
                }
            });
            await lsm.open();

            const originalBuild = SSTableBuilder.build;
            const buildGates = [];
            SSTableBuilder.build = async (iter, filePath, opts) => {
                await new Promise((resolve) => {
                    buildGates.push(resolve);
                });
                return originalBuild.call(SSTableBuilder, iter, filePath, opts);
            };

            try {
                await lsm.put('m1', 'v1');
                lsm.freezeActiveMemtable();
                const f1 = lsm._ensureFlushLoop();

                await lsm.put('m2', 'v2');
                lsm.freezeActiveMemtable();
                const f2 = lsm._ensureFlushLoop();

                expect(lsm.getMemtableCount()).toBe(2);

                let finished = false;
                const stalledWrite = lsm.put('m3', 'v3').then(() => {
                    finished = true;
                });

                await new Promise((r) => setTimeout(r, 25));
                expect(finished).toBe(false);
                expect(lsm.getWriteControllerStats().currentState).toBe(WRITE_CONTROLLER_STATES.STOPPED);

                while (lsm.getMemtableCount() > 0 || !finished) {
                    if (buildGates.length > 0) {
                        buildGates.shift()();
                    }
                    await new Promise((r) => setTimeout(r, 10));
                }

                await Promise.all([f1, f2, stalledWrite]);
                expect(finished).toBe(true);
                expect(await lsm.get('m3')).toBe('v3');
                expect(lsm.getWriteControllerStats().writeStalls.memtable.stops).toBeGreaterThanOrEqual(1);
            } finally {
                SSTableBuilder.build = originalBuild;
                while (buildGates.length > 0) buildGates.shift()();
                await lsm.close();
            }
        });

        test('charges write, flush, and compaction bytes against RateLimiter', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            let nowMs = 0;
            const limiter = new RateLimiter(1000, {
                burstBytes: 200,
                nowFn: () => nowMs,
                sleepFn: async (ms) => {
                    nowMs += ms;
                }
            });

            const lsm = new LSMTree(dir, { rateLimiter: limiter });
            await lsm.open();

            try {
                await lsm.put('r1', 'value_payload_1');
                await lsm.flushLocal();
                await lsm.put('r2', 'value_payload_2');
                await lsm.flushLocal();
                await lsm.compact();

                const stats = lsm.getStats().rateLimiter;
                expect(stats).not.toBeNull();
                expect(stats.totalRequests).toBeGreaterThanOrEqual(5); // 2 puts + 2 flushes + 1 compaction
                expect(stats.totalBytes).toBeGreaterThan(200);
                expect(stats.throttledRequests).toBeGreaterThanOrEqual(1);
                expect(stats.totalWaitMs).toBeGreaterThan(0);
            } finally {
                await lsm.close();
            }
        });

        test('close() wakes writers waiting on write capacity cleanly', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            const lsm = new LSMTree(dir, {
                l0CompactionTrigger: 2,
                writeController: {
                    l0SlowdownTrigger: 2,
                    l0StopTrigger: 3
                }
            });
            await lsm.open();

            let releaseWorker = null;
            let workerStartedResolve = null;
            const workerStarted = new Promise((resolve) => {
                workerStartedResolve = resolve;
            });
            lsm._runCompactionWorker = async () => {
                workerStartedResolve();
                await new Promise((resolve) => {
                    releaseWorker = resolve;
                });
                throw new Error('Aborted by test close');
            };

            try {
                await lsm.put('c1', 'v1');
                await lsm.flushLocal();
                await lsm.put('c2', 'v2');
                await lsm.flushLocal();
                await lsm.put('c3', 'v3');
                await lsm.flushLocal();

                await workerStarted;

                let wokeUp = false;
                const waitP = lsm.waitForWriteCapacity().then(() => {
                    wokeUp = true;
                });
                await new Promise((r) => setTimeout(r, 20));
                expect(wokeUp).toBe(false);

                const closeP = lsm.close();
                if (releaseWorker) releaseWorker();
                await Promise.all([waitP, closeP]);
                expect(wokeUp).toBe(true);
                expect(lsm.closed).toBe(true);
            } finally {
                if (releaseWorker) releaseWorker();
                await lsm.close().catch(() => {});
            }
        });
    });
});
