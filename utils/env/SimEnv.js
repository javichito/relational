import crypto from 'node:crypto';
import { SimFS } from './SimFS.js';
import { SimNet } from './SimNet.js';
import { SimRng, parseSeed } from './SimRng.js';
import { SimScheduler } from './SimScheduler.js';

const DEFAULT_TRACE_CAPACITY = 500;

/**
 * Deterministic simulation runtime combining `SimRng`, `SimScheduler`, and `SimFS`
 * behind the same interface as `RealEnv`.
 */
export class SimEnv {
    /**
     * @param {bigint|number|string} seed - 64-bit simulation seed
     * @param {Object} [options={}]
     * @param {boolean} [options.buggifyEnabled=false] - Enable `rng.buggify()` fault triggers
     * @param {Object} [options.scheduler={}] - Options passed to `SimScheduler` (`startTimeMs`, `fuzzOrdering`)
     * @param {Object} [options.faultConfig={}] - Initial `SimFS` fault injection probabilities
     * @param {number} [options.traceCapacity=500] - Bounded ring-buffer size for `recordEvent()`
     */
    constructor(seed, options = {}) {
        this.isSimulated = true;
        this.bootId = 0;
        this._activeLocks = new Set();
        this.seed = parseSeed(seed);
        this._rootRng = new SimRng(this.seed, {
            buggifyEnabled: Boolean(options.buggifyEnabled)
        });

        // Fork per-subsystem streams so adding/removing RNG calls in one layer does not shift others.
        const schedulerRng = this._rootRng.fork('scheduler');
        const fsRng = this._rootRng.fork('fs');
        const netRng = this._rootRng.fork('net');
        this.rng = this._rootRng.fork('rng');

        this.scheduler = new SimScheduler(schedulerRng, options.scheduler);
        this.fs = new SimFS(this.scheduler, fsRng, {
            faultConfig: options.faultConfig
        });
        this.net = new SimNet(this.scheduler, netRng, {
            faultConfig: options.netFaultConfig
        });

        this.clock = {
            now: () => this.scheduler.now(),
            hrtimeMs: () => this.scheduler.hrtimeMs(),
            setTimeout: (fn, delayMs) => this.scheduler.setTimeout(fn, delayMs),
            clearTimeout: (id) => this.scheduler.clearTimeout(id),
            setInterval: (fn, intervalMs) => this.scheduler.setInterval(fn, intervalMs),
            clearInterval: (id) => this.scheduler.clearInterval(id),
            setImmediate: (fn) => this.scheduler.setImmediate(fn),
            clearImmediate: (id) => this.scheduler.clearImmediate(id),
            sleep: (ms) => this.scheduler.sleep(ms)
        };

        this._traceCapacity = Number.isSafeInteger(options.traceCapacity) && options.traceCapacity > 0
            ? options.traceCapacity
            : DEFAULT_TRACE_CAPACITY;
        this._trace = new Array(this._traceCapacity);
        this._traceHead = 0;
        this._traceCount = 0;
        this._traceSeq = 0;
    }

    /**
     * Record a simulation lifecycle or workload event in the bounded trace ring buffer.
     * @param {string} type - Event category (e.g. `'put'`, `'crash'`, `'compact'`)
     * @param {Object} [details={}] - Structured JSON-serializable metadata
     */
    recordEvent(type, details = {}) {
        const entry = {
            seq: this._traceSeq++,
            timeMs: this.scheduler.now(),
            type,
            details
        };
        const idx = (this._traceHead + this._traceCount) % this._traceCapacity;
        if (this._traceCount < this._traceCapacity) {
            this._trace[idx] = entry;
            this._traceCount += 1;
        } else {
            this._trace[this._traceHead] = entry;
            this._traceHead = (this._traceHead + 1) % this._traceCapacity;
        }
    }

    /**
     * Return recorded trace events in chronological order.
     * @returns {Array<{ seq: number, timeMs: number, type: string, details: Object }>}
     */
    getTrace() {
        const out = new Array(this._traceCount);
        for (let i = 0; i < this._traceCount; i++) {
            out[i] = this._trace[(this._traceHead + i) % this._traceCapacity];
        }
        return out;
    }

    /**
     * Simulate an abrupt power failure: cancel all pending timers/I/Os and roll `SimFS` back to durable state.
     */
    crash() {
        this.recordEvent('crash', { openHandles: this.fs.openHandleCount() });
        this.bootId += 1;
        this._activeLocks.clear();
        this.scheduler.cancelAll();
        this.fs.crash();
    }

    /**
     * Update active `SimFS` fault-injection configuration.
     * @param {Object} partial - Partial fault-config overrides
     */
    setFaultConfig(partial) {
        this.fs.setFaultConfig(partial);
    }

    /**
     * Compute a deterministic hash over durable filesystem state and virtual clock time.
     * @returns {string}
     */
    stateHash() {
        return crypto
            .createHash('sha256')
            .update(this.fs.stateHash())
            .update(':')
            .update(String(this.clock.now()))
            .digest('hex');
    }
}
