export const DEFAULT_MAX_MEMTABLE_COUNT = 4;
export const DEFAULT_L0_SLOWDOWN_TRIGGER = 8;
export const DEFAULT_L0_STOP_TRIGGER = 12;
export const DEFAULT_SOFT_PENDING_COMPACTION_LIMIT = 64 * 1024 * 1024; // 64 MB
export const DEFAULT_HARD_PENDING_COMPACTION_LIMIT = 256 * 1024 * 1024; // 256 MB
export const DEFAULT_L0_SLOWDOWN_STEP_MS = 10;
export const DEFAULT_MAX_SLOWDOWN_DELAY_MS = 1000;

export const WRITE_CONTROLLER_STATES = Object.freeze({
    NORMAL: 'NORMAL',
    DELAYED: 'DELAYED',
    STOPPED: 'STOPPED'
});

function defaultSleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

function assertPositiveInt(value, name) {
    if (!Number.isSafeInteger(value) || value < 1) {
        throw new RangeError(`Invalid ${name} value "${value}": expected a positive integer >= 1`);
    }
}

function assertFiniteNonNegative(value, name, minValue = 0) {
    if (typeof value !== 'number' || !Number.isFinite(value) || value < minValue) {
        throw new RangeError(
            `Invalid ${name} value "${value}": expected a finite number >= ${minValue}`
        );
    }
}

/**
 * Adaptive write backpressure controller for LSMTree.
 * Enforces memtable queue limits, L0 file slowdown/stop triggers, and pending compaction byte bounds
 * to protect read latency and bound memory/disk exhaustion under sustained write bursts.
 */
export class WriteController {
    /**
     * @param {Object} [options={}]
     * @param {number} [options.maxMemtableCount=DEFAULT_MAX_MEMTABLE_COUNT] - Hard stop limit on queued immutable memtables
     * @param {number} [options.l0SlowdownTrigger=DEFAULT_L0_SLOWDOWN_TRIGGER] - L0 file count triggering write throttling
     * @param {number} [options.l0StopTrigger=DEFAULT_L0_STOP_TRIGGER] - L0 file count triggering hard write stall
     * @param {number} [options.softPendingCompactionLimit=DEFAULT_SOFT_PENDING_COMPACTION_LIMIT] - Pending compaction bytes triggering slowdown
     * @param {number} [options.softLimit] - Alias for `softPendingCompactionLimit`
     * @param {number} [options.hardPendingCompactionLimit=DEFAULT_HARD_PENDING_COMPACTION_LIMIT] - Pending compaction bytes triggering hard stop
     * @param {number} [options.hardLimit] - Alias for `hardPendingCompactionLimit`
     * @param {number} [options.l0SlowdownStepMs=DEFAULT_L0_SLOWDOWN_STEP_MS] - Base delay ms per L0 file at/above slowdown trigger
     * @param {number} [options.maxSlowdownDelayMs=DEFAULT_MAX_SLOWDOWN_DELAY_MS] - Maximum per-write throttle delay in ms
     * @param {(() => number)|null} [options.nowFn=null] - Optional clock function for deterministic testing
     * @param {((ms: number) => Promise<void>)|null} [options.sleepFn=null] - Optional async sleep function for deterministic testing
     */
    constructor(options = {}) {
        const maxMemtableCount = options.maxMemtableCount ?? DEFAULT_MAX_MEMTABLE_COUNT;
        assertPositiveInt(maxMemtableCount, 'maxMemtableCount');

        const l0SlowdownTrigger = options.l0SlowdownTrigger ?? DEFAULT_L0_SLOWDOWN_TRIGGER;
        assertPositiveInt(l0SlowdownTrigger, 'l0SlowdownTrigger');

        const l0StopTrigger = options.l0StopTrigger ?? Math.max(DEFAULT_L0_STOP_TRIGGER, l0SlowdownTrigger);
        assertPositiveInt(l0StopTrigger, 'l0StopTrigger');
        if (l0StopTrigger < l0SlowdownTrigger) {
            throw new RangeError(
                `l0StopTrigger (${l0StopTrigger}) must be >= l0SlowdownTrigger (${l0SlowdownTrigger})`
            );
        }

        const softPending = options.softPendingCompactionLimit ?? options.softLimit ?? DEFAULT_SOFT_PENDING_COMPACTION_LIMIT;
        assertFiniteNonNegative(softPending, 'softPendingCompactionLimit', 1);

        const hardPending = options.hardPendingCompactionLimit ?? options.hardLimit ?? Math.max(DEFAULT_HARD_PENDING_COMPACTION_LIMIT, softPending);
        assertFiniteNonNegative(hardPending, 'hardPendingCompactionLimit', 1);
        if (hardPending < softPending) {
            throw new RangeError(
                `hardPendingCompactionLimit (${hardPending}) must be >= softPendingCompactionLimit (${softPending})`
            );
        }

        const l0SlowdownStepMs = options.l0SlowdownStepMs ?? DEFAULT_L0_SLOWDOWN_STEP_MS;
        assertFiniteNonNegative(l0SlowdownStepMs, 'l0SlowdownStepMs', 0);

        const maxSlowdownDelayMs = options.maxSlowdownDelayMs ?? DEFAULT_MAX_SLOWDOWN_DELAY_MS;
        assertFiniteNonNegative(maxSlowdownDelayMs, 'maxSlowdownDelayMs', 0);

        this.maxMemtableCount = maxMemtableCount;
        this.l0SlowdownTrigger = l0SlowdownTrigger;
        this.l0StopTrigger = l0StopTrigger;
        this.softPendingCompactionLimit = softPending;
        this.hardPendingCompactionLimit = hardPending;
        this.l0SlowdownStepMs = l0SlowdownStepMs;
        this.maxSlowdownDelayMs = maxSlowdownDelayMs;
        this._now = typeof options.nowFn === 'function' ? options.nowFn : () => Date.now();
        this._sleep = typeof options.sleepFn === 'function' ? options.sleepFn : defaultSleep;

        this.state = WRITE_CONTROLLER_STATES.NORMAL;
        this.stats = {
            l0: { count: 0, totalMs: 0, stops: 0, slowdowns: 0 },
            memtable: { count: 0, totalMs: 0, stops: 0, slowdowns: 0 },
            pendingBytes: { count: 0, totalMs: 0, stops: 0, slowdowns: 0 }
        };
    }

    /**
     * Evaluate current LSM backlog metrics and return whether a write may proceed immediately,
     * must sleep briefly (throttled), or must block until flush/compaction reduces pressure.
     * @param {{ getL0FileCount(): number, getPendingCompactionBytes(): number, getMemtableCount(): number }} lsm
     * @returns {{ allowed: boolean, state: 'NORMAL'|'DELAYED'|'STOPPED', reason: string|null, category: 'l0'|'memtable'|'pendingBytes'|null, waitMs: number|null }}
     */
    checkWriteAllowed(lsm) {
        const l0Count = lsm.getL0FileCount();
        const pendingBytes = lsm.getPendingCompactionBytes();
        const memtableCount = lsm.getMemtableCount();

        if (l0Count >= this.l0StopTrigger) {
            this.state = WRITE_CONTROLLER_STATES.STOPPED;
            return {
                allowed: false,
                state: this.state,
                reason: 'L0_STOP',
                category: 'l0',
                waitMs: null
            };
        }

        if (memtableCount >= this.maxMemtableCount) {
            this.state = WRITE_CONTROLLER_STATES.STOPPED;
            return {
                allowed: false,
                state: this.state,
                reason: 'MEMTABLE_STOP',
                category: 'memtable',
                waitMs: null
            };
        }

        if (pendingBytes >= this.hardPendingCompactionLimit) {
            this.state = WRITE_CONTROLLER_STATES.STOPPED;
            return {
                allowed: false,
                state: this.state,
                reason: 'PENDING_BYTES_STOP',
                category: 'pendingBytes',
                waitMs: null
            };
        }

        if (l0Count >= this.l0SlowdownTrigger) {
            const rawDelay = (l0Count - this.l0SlowdownTrigger + 1) * this.l0SlowdownStepMs;
            const waitMs = Math.min(rawDelay, this.maxSlowdownDelayMs);
            this.state = WRITE_CONTROLLER_STATES.DELAYED;
            return {
                allowed: true,
                state: this.state,
                reason: 'L0_SLOWDOWN',
                category: 'l0',
                waitMs
            };
        }

        if (pendingBytes >= this.softPendingCompactionLimit) {
            const ratio = pendingBytes / this.hardPendingCompactionLimit;
            const waitMs = Math.min(Math.max(1, Math.round(ratio * 100)), this.maxSlowdownDelayMs);
            this.state = WRITE_CONTROLLER_STATES.DELAYED;
            return {
                allowed: true,
                state: this.state,
                reason: 'PENDING_BYTES_SLOWDOWN',
                category: 'pendingBytes',
                waitMs
            };
        }

        this.state = WRITE_CONTROLLER_STATES.NORMAL;
        return {
            allowed: true,
            state: this.state,
            reason: null,
            category: null,
            waitMs: 0
        };
    }

    /**
     * Record duration and count for a write stall or throttle event.
     * @param {'l0'|'memtable'|'pendingBytes'} category
     * @param {number} durationMs
     * @param {boolean} isStop - True for hard stops, false for delayed slowdowns
     */
    recordStall(category, durationMs, isStop) {
        const bucket = this.stats[category];
        if (!bucket) return;
        bucket.count += 1;
        bucket.totalMs += Math.max(0, durationMs);
        if (isStop) {
            bucket.stops += 1;
        } else {
            bucket.slowdowns += 1;
        }
    }

    /**
     * Whether writes are currently experiencing slowdown or a hard stall.
     * @returns {boolean}
     */
    isStalled() {
        return this.state !== WRITE_CONTROLLER_STATES.NORMAL;
    }

    /**
     * Return snapshot write-stall counters, current controller state, and optional live LSM metrics.
     * @param {{ getL0FileCount(): number, getPendingCompactionBytes(): number, getMemtableCount(): number }|null} [lsm=null]
     * @returns {Object}
     */
    getStats(lsm = null) {
        const snapshot = {
            writeStalls: {
                l0: { ...this.stats.l0 },
                memtable: { ...this.stats.memtable },
                pendingBytes: { ...this.stats.pendingBytes }
            },
            currentState: this.state
        };

        if (lsm) {
            snapshot.l0FileCount = lsm.getL0FileCount();
            snapshot.memtableCount = lsm.getMemtableCount();
            snapshot.pendingCompactionBytes = lsm.getPendingCompactionBytes();
        }

        return snapshot;
    }
}

/**
 * Token-bucket I/O bandwidth rate limiter for smoothing flush, compaction, and write I/O bursts.
 * Requests serialize FIFO so concurrent writers never overspend available tokens.
 */
export class RateLimiter {
    /**
     * @param {number} bytesPerSecond - Sustained byte throughput limit (> 0)
     * @param {Object} [options={}]
     * @param {number} [options.burstBytes=bytesPerSecond] - Maximum token bucket burst capacity (> 0)
     * @param {(() => number)|null} [options.nowFn=null] - Optional clock function for testing
     * @param {((ms: number) => Promise<void>)|null} [options.sleepFn=null] - Optional async sleep function for testing
     */
    constructor(bytesPerSecond, options = {}) {
        assertFiniteNonNegative(bytesPerSecond, 'bytesPerSecond', 1);
        const burstBytes = options.burstBytes ?? bytesPerSecond;
        assertFiniteNonNegative(burstBytes, 'burstBytes', 1);

        this.bytesPerSecond = bytesPerSecond;
        this.burstBytes = burstBytes;
        this._now = typeof options.nowFn === 'function' ? options.nowFn : () => Date.now();
        this._sleep = typeof options.sleepFn === 'function' ? options.sleepFn : defaultSleep;

        this.availableBytes = burstBytes;
        this.lastRefillMs = this._now();
        this._queue = Promise.resolve();

        this.totalRequests = 0;
        this.totalBytes = 0;
        this.throttledRequests = 0;
        this.totalWaitMs = 0;
    }

    _refill() {
        const now = this._now();
        const elapsedMs = Math.max(0, now - this.lastRefillMs);
        if (elapsedMs > 0) {
            const added = (elapsedMs / 1000) * this.bytesPerSecond;
            this.availableBytes = Math.min(this.burstBytes, this.availableBytes + added);
            this.lastRefillMs = now;
        }
    }

    /**
     * Request permission to write `bytes`, waiting asynchronously if the token bucket is depleted.
     * Requests larger than `burstBytes` are chunked safely across refill intervals.
     * @param {number} bytes
     * @returns {Promise<number>} Total milliseconds waited
     */
    async request(bytes) {
        assertFiniteNonNegative(bytes, 'bytes', 0);
        if (bytes === 0) {
            return 0;
        }

        const run = async () => {
            this.totalRequests += 1;
            this.totalBytes += bytes;

            let remaining = bytes;
            let waitedMs = 0;
            let throttled = false;

            while (remaining > 0) {
                const chunk = Math.min(remaining, this.burstBytes);
                this._refill();

                while (this.availableBytes < chunk) {
                    throttled = true;
                    const deficit = chunk - this.availableBytes;
                    const waitMs = Math.max(1, Math.ceil((deficit / this.bytesPerSecond) * 1000));
                    // eslint-disable-next-line no-await-in-loop
                    await this._sleep(waitMs);
                    waitedMs += waitMs;
                    this._refill();
                }

                this.availableBytes -= chunk;
                remaining -= chunk;
            }

            if (throttled) {
                this.throttledRequests += 1;
                this.totalWaitMs += waitedMs;
            }

            return waitedMs;
        };

        const task = this._queue.then(run, run);
        this._queue = task.catch(() => {});
        return task;
    }

    /**
     * Return cumulative rate limiter throughput and wait statistics.
     * @returns {{ bytesPerSecond: number, burstBytes: number, availableBytes: number, totalRequests: number, totalBytes: number, throttledRequests: number, totalWaitMs: number }}
     */
    getStats() {
        this._refill();
        return {
            bytesPerSecond: this.bytesPerSecond,
            burstBytes: this.burstBytes,
            availableBytes: this.availableBytes,
            totalRequests: this.totalRequests,
            totalBytes: this.totalBytes,
            throttledRequests: this.throttledRequests,
            totalWaitMs: this.totalWaitMs
        };
    }
}
