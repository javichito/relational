const DEFAULT_START_TIME_MS = 1700000000000;

/**
 * Compare two scheduled event nodes by virtual fire time, optional PRNG tie-breaker, and sequence number.
 * @param {Object} a
 * @param {Object} b
 * @returns {number}
 */
function compareEvents(a, b) {
    if (a.fireAtMs !== b.fireAtMs) {
        return a.fireAtMs - b.fireAtMs;
    }
    if (a.tieBreaker !== b.tieBreaker) {
        return a.tieBreaker - b.tieBreaker;
    }
    return a.seqNo - b.seqNo;
}

/**
 * Discrete-event scheduler providing virtual time, timers, and deterministic async I/O interleaving.
 * All simulated delays resolve in virtual time without real wall-clock waiting.
 */
export class SimScheduler {
    /**
     * @param {import('./SimRng.js').SimRng} rng - Seeded PRNG used for tie-breaking and simulated I/O latency
     * @param {Object} [options={}]
     * @param {number} [options.startTimeMs=1700000000000] - Initial virtual epoch timestamp in milliseconds
     * @param {boolean} [options.fuzzOrdering=false] - Randomize execution order among events scheduled at the same timestamp
     */
    constructor(rng, options = {}) {
        this._rng = rng;
        this._startTimeMs = Number.isFinite(options.startTimeMs) ? options.startTimeMs : DEFAULT_START_TIME_MS;
        this._virtualTimeMs = this._startTimeMs;
        this._fuzzOrdering = Boolean(options.fuzzOrdering);
        this._heap = [];
        this._eventsById = new Map();
        this._nextId = 1;
        this._nextSeqNo = 1;
    }

    /**
     * Current virtual wall-clock epoch time in milliseconds.
     * @returns {number}
     */
    now() {
        return this._virtualTimeMs;
    }

    /**
     * Monotonic elapsed simulation time in milliseconds since scheduler start.
     * @returns {number}
     */
    hrtimeMs() {
        return this._virtualTimeMs - this._startTimeMs;
    }

    /**
     * Schedule a one-shot callback after `delayMs` virtual milliseconds.
     * @param {Function} fn - Callback to invoke
     * @param {number} [delayMs=0] - Delay in milliseconds
     * @returns {number} Numeric timer handle
     */
    setTimeout(fn, delayMs = 0) {
        const clamped = Number.isFinite(delayMs) && delayMs > 0 ? delayMs : 0;
        return this._enqueue(fn, this._virtualTimeMs + clamped, null);
    }

    /**
     * Cancel a timer previously created by `setTimeout`.
     * @param {number|null|undefined} id - Timer handle
     */
    clearTimeout(id) {
        this._cancel(id);
    }

    /**
     * Schedule a repeating callback every `intervalMs` virtual milliseconds.
     * Intervals are clamped to at least 1 ms so zero-delay intervals cannot spin infinitely at one timestamp.
     * @param {Function} fn - Callback to invoke
     * @param {number} intervalMs - Interval in milliseconds
     * @returns {number} Numeric interval handle
     */
    setInterval(fn, intervalMs) {
        const raw = Number(intervalMs);
        const clamped = Number.isFinite(raw) && raw >= 1 ? Math.floor(raw) : 1;
        return this._enqueue(fn, this._virtualTimeMs + clamped, clamped);
    }

    /**
     * Cancel a repeating interval previously created by `setInterval`.
     * @param {number|null|undefined} id - Interval handle
     */
    clearInterval(id) {
        this._cancel(id);
    }

    /**
     * Schedule a callback at the current virtual timestamp.
     * @param {Function} fn - Callback to invoke
     * @returns {number} Numeric handle
     */
    setImmediate(fn) {
        return this._enqueue(fn, this._virtualTimeMs, null);
    }

    /**
     * Cancel a callback previously scheduled with `setImmediate`.
     * @param {number|null|undefined} id - Immediate handle
     */
    clearImmediate(id) {
        this._cancel(id);
    }

    /**
     * Return a Promise that resolves after `ms` virtual milliseconds.
     * @param {number} [ms=0] - Virtual delay in milliseconds
     * @returns {Promise<void>}
     */
    sleep(ms = 0) {
        return new Promise((resolve) => {
            this.setTimeout(resolve, ms);
        });
    }

    /**
     * Execute an async or synchronous I/O closure on the simulated timeline with deterministic latency.
     * @template T
     * @param {() => T|Promise<T>} fn - I/O body executed when the simulated operation completes
     * @param {Object} [options={}]
     * @param {number} [options.minDelayMs=0] - Minimum virtual I/O latency
     * @param {number} [options.maxDelayMs=0] - Maximum virtual I/O latency
     * @returns {Promise<T>}
     */
    scheduleIo(fn, { minDelayMs = 0, maxDelayMs = 0 } = {}) {
        return new Promise((resolve, reject) => {
            const run = () => {
                Promise.resolve().then(fn).then(resolve, reject);
            };
            if (maxDelayMs <= 0 && !this._fuzzOrdering) {
                this.setImmediate(run);
                return;
            }
            const low = Math.max(0, Math.floor(minDelayMs));
            const high = Math.max(low, Math.floor(maxDelayMs));
            const delay = high > low ? this._rng.nextInt(low, high) : low;
            this.setTimeout(run, delay);
        });
    }

    /**
     * Number of active (non-cancelled) events currently queued.
     * @returns {number}
     */
    pendingCount() {
        return this._eventsById.size;
    }

    /**
     * Pop and run the earliest non-cancelled event, advance virtual time, and drain microtasks.
     * @returns {Promise<boolean>} True if an event was executed, false if the queue is empty
     */
    async tick() {
        const event = this._popNextValid();
        if (!event) {
            return false;
        }
        this._virtualTimeMs = Math.max(this._virtualTimeMs, event.fireAtMs);

        if (event.intervalMs != null && !event.cancelled) {
            const nextEvent = {
                id: event.id,
                fireAtMs: this._virtualTimeMs + event.intervalMs,
                tieBreaker: this._fuzzOrdering ? this._rng.nextUint32() : 0,
                seqNo: this._nextSeqNo++,
                fn: event.fn,
                cancelled: false,
                intervalMs: event.intervalMs
            };
            this._eventsById.set(event.id, nextEvent);
            this._pushHeap(nextEvent);
        } else {
            this._eventsById.delete(event.id);
        }

        event.fn();
        // Yield to a check-phase macrotask so V8 drains the entire microtask queue regardless of async depth.
        await new Promise((resolve) => setImmediate(resolve));
        return true;
    }

    /**
     * Run scheduled events until the queue is empty or `maxSteps` is exceeded.
     * @param {Object} [options={}]
     * @param {number} [options.maxSteps=100000] - Safety cap to detect runaway timer/interval loops
     * @returns {Promise<number>} Number of executed events
     */
    async runUntilIdle({ maxSteps = 100000 } = {}) {
        let steps = 0;
        while (steps < maxSteps) {
            // eslint-disable-next-line no-await-in-loop
            const ran = await this.tick();
            if (!ran) {
                return steps;
            }
            steps += 1;
        }
        throw new Error(`SimScheduler.runUntilIdle exceeded maxSteps (${maxSteps})`);
    }

    /**
     * Advance virtual time by `ms`, executing all scheduled events due at or before the target time.
     * @param {number} ms - Non-negative virtual milliseconds to advance
     * @returns {Promise<number>} Number of executed events
     */
    async advanceBy(ms) {
        const delta = Number.isFinite(ms) && ms > 0 ? ms : 0;
        const targetTimeMs = this._virtualTimeMs + delta;
        let steps = 0;

        while (true) {
            const next = this._peekNextValid();
            if (!next || next.fireAtMs > targetTimeMs) {
                break;
            }
            // eslint-disable-next-line no-await-in-loop
            await this.tick();
            steps += 1;
        }

        this._virtualTimeMs = Math.max(this._virtualTimeMs, targetTimeMs);
        return steps;
    }

    /**
     * Cancel and discard every pending timer and I/O completion (e.g., on simulated crash).
     */
    cancelAll() {
        for (const event of this._eventsById.values()) {
            event.cancelled = true;
        }
        this._eventsById.clear();
        this._heap.length = 0;
    }

    /**
     * @private
     */
    _enqueue(fn, fireAtMs, intervalMs) {
        const id = this._nextId++;
        const event = {
            id,
            fireAtMs,
            tieBreaker: this._fuzzOrdering ? this._rng.nextUint32() : 0,
            seqNo: this._nextSeqNo++,
            fn,
            cancelled: false,
            intervalMs
        };
        this._eventsById.set(id, event);
        this._pushHeap(event);
        return id;
    }

    /**
     * @private
     */
    _cancel(id) {
        if (id == null) {
            return;
        }
        const event = this._eventsById.get(id);
        if (event) {
            event.cancelled = true;
            this._eventsById.delete(id);
        }
    }

    /**
     * @private
     */
    _peekNextValid() {
        while (this._heap.length > 0 && this._heap[0].cancelled) {
            this._popHeap();
        }
        return this._heap.length > 0 ? this._heap[0] : null;
    }

    /**
     * @private
     */
    _popNextValid() {
        while (this._heap.length > 0) {
            const top = this._popHeap();
            if (!top.cancelled) {
                return top;
            }
        }
        return null;
    }

    /**
     * @private
     */
    _pushHeap(node) {
        this._heap.push(node);
        let idx = this._heap.length - 1;
        while (idx > 0) {
            const parent = (idx - 1) >> 1;
            if (compareEvents(this._heap[idx], this._heap[parent]) >= 0) {
                break;
            }
            const tmp = this._heap[parent];
            this._heap[parent] = this._heap[idx];
            this._heap[idx] = tmp;
            idx = parent;
        }
    }

    /**
     * @private
     */
    _popHeap() {
        const top = this._heap[0];
        const last = this._heap.pop();
        if (this._heap.length > 0) {
            this._heap[0] = last;
            let idx = 0;
            const len = this._heap.length;
            while (true) {
                const left = idx * 2 + 1;
                const right = left + 1;
                let smallest = idx;
                if (left < len && compareEvents(this._heap[left], this._heap[smallest]) < 0) {
                    smallest = left;
                }
                if (right < len && compareEvents(this._heap[right], this._heap[smallest]) < 0) {
                    smallest = right;
                }
                if (smallest === idx) {
                    break;
                }
                const tmp = this._heap[idx];
                this._heap[idx] = this._heap[smallest];
                this._heap[smallest] = tmp;
                idx = smallest;
            }
        }
        return top;
    }
}
