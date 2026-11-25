import ValidationError from './errors/ValidationError.js';

const VALID_LOCK_MODES = new Set(['SHARE', 'EXCLUSIVE']);

const TIMEOUT_UNIT_MULTIPLIERS = Object.freeze({
    ms: 1,
    s: 1000,
    min: 60 * 1000,
    h: 60 * 60 * 1000,
    d: 24 * 60 * 60 * 1000
});

/**
 * Checks whether two row-level lock modes can be held concurrently by different transactions.
 * @param {'SHARE'|'EXCLUSIVE'} modeA - Existing or ahead lock mode
 * @param {'SHARE'|'EXCLUSIVE'} modeB - Requested lock mode
 * @returns {boolean}
 */
function isCompatible(modeA, modeB) {
    return modeA === 'SHARE' && modeB === 'SHARE';
}

/**
 * Parses a session `lock_timeout` GUC setting into non-negative integer milliseconds.
 * Accepts numeric values, plain integer strings (ms), or unit-suffixed strings (`ms`, `s`, `min`, `h`, `d`).
 * Returns `0` (wait indefinitely) for null, undefined, or zero values.
 * @param {string|number|null|undefined} raw - Raw GUC value
 * @returns {number} Timeout in milliseconds (`0` disables timeout)
 */
export function parseLockTimeoutMs(raw) {
    if (raw === null || raw === undefined) {
        return 0;
    }
    if (typeof raw === 'number') {
        if (!Number.isFinite(raw) || raw <= 0) {
            return 0;
        }
        return Math.floor(raw);
    }
    const str = String(raw).trim().toLowerCase();
    if (!str || str === '0') {
        return 0;
    }
    const match = str.match(/^(\d+)\s*(ms|s|min|h|d)?$/);
    if (!match) {
        return 0;
    }
    const value = Number(match[1]);
    const unit = match[2] || 'ms';
    const ms = value * TIMEOUT_UNIT_MULTIPLIERS[unit];
    return Number.isSafeInteger(ms) && ms > 0 ? ms : 0;
}

/**
 * Per-database pessimistic row-level LockManager enforcing Strict 2PL.
 *
 * Supports `'SHARE'` and `'EXCLUSIVE'` lock modes, re-entrant acquisition,
 * `'SHARE'` -> `'EXCLUSIVE'` upgrades, writer-starvation prevention,
 * `NOWAIT` / `SKIP LOCKED`, `lock_timeout` (`55P03`), and exact wait-for graph
 * cycle detection (`40P01`).
 */
export class LockManager {
    constructor() {
        /** @type {Map<string, { holders: Map<number, 'SHARE'|'EXCLUSIVE'>, waitQueue: Array<Object> }>} */
        this.locks = new Map();
        /** @type {Map<number, Set<string>>} */
        this.txLocks = new Map();
        /** @type {Map<number, Set<{ key: string, waiter: Object }>>} */
        this.txWaiters = new Map();
    }

    /**
     * Acquire a row-level lock on `key` for transaction `txId`.
     *
     * MUST NOT be awaited while holding `commitMutex` — commits require `commitMutex`
     * before releasing held locks, so awaiting a row lock inside `commitMutex` would deadlock.
     *
     * @param {number} txId - Owning transaction (or ephemeral autocommit) identifier
     * @param {string} key - Logical row key (`row:{schema}.{table}:{encodedPk}`)
     * @param {'SHARE'|'EXCLUSIVE'} mode - Requested lock strength
     * @param {Object} [options] - Lock acquisition options
     * @param {'NOWAIT'|'SKIP LOCKED'|null} [options.option=null] - Non-blocking clause modifier
     * @param {number} [options.timeoutMs=0] - Wait timeout in milliseconds (`0` = no timeout)
     * @returns {Promise<{ acquired: boolean, skipped: boolean }>}
     */
    async acquire(txId, key, mode, options = {}) {
        if (!VALID_LOCK_MODES.has(mode)) {
            throw new ValidationError(`Invalid row lock mode: ${mode}`, '0A000');
        }

        const option = options.option ?? null;
        const timeoutMs = options.timeoutMs ?? 0;
        const signal = options.signal ?? null;
        if (signal?.aborted) {
            throw signal.reason || new ValidationError('canceling statement due to user request', '57014');
        }

        let entry = this.locks.get(key);
        if (!entry) {
            entry = { holders: new Map(), waitQueue: [] };
            this.locks.set(key, entry);
            this._grantLock(entry, txId, key, mode);
            return { acquired: true, skipped: false };
        }

        const heldMode = entry.holders.get(txId);
        if (heldMode) {
            // Re-entrant acquisition: already holding an equal or stronger lock
            if (heldMode === 'EXCLUSIVE' || mode === 'SHARE') {
                return { acquired: true, skipped: false };
            }

            // Lock upgrade: SHARE -> EXCLUSIVE succeeds immediately when sole holder
            if (entry.holders.size === 1) {
                entry.holders.set(txId, 'EXCLUSIVE');
                return { acquired: true, skipped: false };
            }

            if (option === 'NOWAIT') {
                throw new ValidationError('could not obtain lock on row', '55P03');
            }
            if (option === 'SKIP LOCKED') {
                return { acquired: false, skipped: true };
            }

            // Place upgrade waiters ahead of non-holder waiters so a queued non-holder
            // waiting on our SHARE lock cannot create an artificial cycle against our upgrade.
            const insertIdx = this._findUpgradeInsertIndex(entry);
            const candidateBlockers = this._computeBlockersForPosition(entry, txId, mode, true, insertIdx);
            if (this._wouldCauseDeadlock(txId, candidateBlockers)) {
                throw new ValidationError('deadlock detected', '40P01');
            }

            return this._enqueueWaiter(entry, key, txId, mode, true, insertIdx, timeoutMs, signal);
        }

        // Non-holder request: must be compatible with every current holder and must not
        // leapfrog queued EXCLUSIVE waiters (prevents writer starvation).
        if (this._canGrantImmediately(entry, mode)) {
            this._grantLock(entry, txId, key, mode);
            return { acquired: true, skipped: false };
        }

        if (option === 'NOWAIT') {
            throw new ValidationError('could not obtain lock on row', '55P03');
        }
        if (option === 'SKIP LOCKED') {
            return { acquired: false, skipped: true };
        }

        const insertIdx = entry.waitQueue.length;
        const candidateBlockers = this._computeBlockersForPosition(entry, txId, mode, false, insertIdx);
        if (this._wouldCauseDeadlock(txId, candidateBlockers)) {
            throw new ValidationError('deadlock detected', '40P01');
        }

        return this._enqueueWaiter(entry, key, txId, mode, false, insertIdx, timeoutMs, signal);
    }

    /**
     * Check whether transaction `txId` currently holds a lock on `key`
     * (optionally verifying it holds at least `mode`).
     * @param {number} txId - Transaction identifier
     * @param {string} key - Logical row key
     * @param {'SHARE'|'EXCLUSIVE'|null} [mode=null] - Optional minimum lock mode
     * @returns {boolean}
     */
    hasLock(txId, key, mode = null) {
        const entry = this.locks.get(key);
        if (!entry) {
            return false;
        }
        const held = entry.holders.get(txId);
        if (!held) {
            return false;
        }
        if (mode === 'EXCLUSIVE') {
            return held === 'EXCLUSIVE';
        }
        return true;
    }

    /**
     * Release a single row lock held by `txId` on `key` and wake compatible waiters.
     * Used when EvalPlanQual or `SKIP LOCKED` on a join discards a row whose lock was
     * just newly acquired for that statement.
     * @param {number} txId - Transaction identifier
     * @param {string} key - Logical row key
     */
    releaseKey(txId, key) {
        const entry = this.locks.get(key);
        if (!entry || !entry.holders.has(txId)) {
            return;
        }
        entry.holders.delete(txId);
        const heldSet = this.txLocks.get(txId);
        if (heldSet) {
            heldSet.delete(key);
            if (heldSet.size === 0) {
                this.txLocks.delete(txId);
            }
        }
        this._promoteWaiters(key);
    }

    /**
     * Release all row locks held by `txId`, cancel any pending lock waits for `txId`,
     * and wake compatible queued waiters in FIFO order. Safe to call multiple times.
     * @param {number} txId - Transaction identifier
     */
    releaseAll(txId) {
        const affectedKeys = new Set();

        const pending = this.txWaiters.get(txId);
        if (pending) {
            for (const { key, waiter } of pending) {
                affectedKeys.add(key);
                if (!waiter.settled) {
                    waiter.settled = true;
                    if (waiter.timer) {
                        clearTimeout(waiter.timer);
                        waiter.timer = null;
                    }
                    if (waiter.signal && waiter.onAbort) {
                        waiter.signal.removeEventListener('abort', waiter.onAbort);
                        waiter.onAbort = null;
                    }
                    const entry = this.locks.get(key);
                    if (entry) {
                        const idx = entry.waitQueue.indexOf(waiter);
                        if (idx !== -1) {
                            entry.waitQueue.splice(idx, 1);
                        }
                    }
                    waiter.reject(new ValidationError('transaction aborted while waiting for lock', '40001'));
                }
            }
            this.txWaiters.delete(txId);
        }

        const heldKeys = this.txLocks.get(txId);
        if (heldKeys) {
            for (const key of heldKeys) {
                affectedKeys.add(key);
                const entry = this.locks.get(key);
                if (entry) {
                    entry.holders.delete(txId);
                }
            }
            this.txLocks.delete(txId);
        }

        for (const key of affectedKeys) {
            this._promoteWaiters(key);
        }
    }

    /**
     * Return the number of row locks currently held by `txId`.
     * @param {number} txId - Transaction identifier
     * @returns {number}
     */
    getHeldLockCount(txId) {
        return this.txLocks.get(txId)?.size ?? 0;
    }

    /**
     * Capture a snapshot of all row locks and modes currently held by `txId`.
     * Used by `SAVEPOINT` so `ROLLBACK TO SAVEPOINT` can release locks acquired afterwards.
     * @param {number} txId - Transaction identifier
     * @returns {Map<string, 'SHARE'|'EXCLUSIVE'>}
     */
    snapshotHeldLocks(txId) {
        const snapshot = new Map();
        const heldKeys = this.txLocks.get(txId);
        if (!heldKeys) {
            return snapshot;
        }
        for (const key of heldKeys) {
            const entry = this.locks.get(key);
            const mode = entry?.holders.get(txId);
            if (mode) {
                snapshot.set(key, mode);
            }
        }
        return snapshot;
    }

    /**
     * Restore `txId`'s held locks to an earlier savepoint snapshot, releasing any locks
     * acquired after the savepoint and downgrading any post-savepoint SHARE->EXCLUSIVE upgrades.
     * @param {number} txId - Transaction identifier
     * @param {Map<string, 'SHARE'|'EXCLUSIVE'>} savedLocks - Snapshot from `snapshotHeldLocks`
     */
    restoreHeldLocks(txId, savedLocks) {
        const heldKeys = this.txLocks.get(txId);
        if (!heldKeys || heldKeys.size === 0) {
            return;
        }
        for (const key of [...heldKeys]) {
            if (!savedLocks.has(key)) {
                this.releaseKey(txId, key);
            } else {
                const savedMode = savedLocks.get(key);
                const entry = this.locks.get(key);
                if (entry && entry.holders.get(txId) === 'EXCLUSIVE' && savedMode === 'SHARE') {
                    entry.holders.set(txId, 'SHARE');
                    this._promoteWaiters(key);
                }
            }
        }
    }

    /**
     * Return the number of distinct keys currently tracked in the lock table.
     * @returns {number}
     */
    getTotalLockedKeys() {
        return this.locks.size;
    }

    /**
     * Cancel all pending lock waits, clear timers, and empty the lock table on database shutdown.
     */
    close() {
        for (const entry of this.locks.values()) {
            for (const waiter of entry.waitQueue) {
                if (!waiter.settled) {
                    waiter.settled = true;
                    if (waiter.timer) {
                        clearTimeout(waiter.timer);
                        waiter.timer = null;
                    }
                    waiter.reject(new ValidationError('database closed while waiting for lock', '57P01'));
                }
            }
        }
        this.locks.clear();
        this.txLocks.clear();
        this.txWaiters.clear();
    }

    /**
     * Record a granted lock in both `entry.holders` and `this.txLocks`.
     * @param {Object} entry - Lock table entry
     * @param {number} txId - Transaction identifier
     * @param {string} key - Logical row key
     * @param {'SHARE'|'EXCLUSIVE'} mode - Granted lock mode
     * @private
     */
    _grantLock(entry, txId, key, mode) {
        entry.holders.set(txId, mode);
        let held = this.txLocks.get(txId);
        if (!held) {
            held = new Set();
            this.txLocks.set(txId, held);
        }
        held.add(key);
    }

    /**
     * Determine whether a non-holder request can be granted without waiting.
     * @param {Object} entry - Lock table entry
     * @param {'SHARE'|'EXCLUSIVE'} mode - Requested lock mode
     * @returns {boolean}
     * @private
     */
    _canGrantImmediately(entry, mode) {
        for (const heldMode of entry.holders.values()) {
            if (!isCompatible(heldMode, mode)) {
                return false;
            }
        }
        // Prevent writer starvation: incoming SHARE requests wait behind queued EXCLUSIVE waiters
        if (mode === 'SHARE') {
            for (const waiter of entry.waitQueue) {
                if (waiter.mode === 'EXCLUSIVE') {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Find the insertion index for a lock upgrade waiter (after existing upgrades, before non-upgrades).
     * @param {Object} entry - Lock table entry
     * @returns {number}
     * @private
     */
    _findUpgradeInsertIndex(entry) {
        let idx = 0;
        while (idx < entry.waitQueue.length && entry.waitQueue[idx].isUpgrade) {
            idx++;
        }
        return idx;
    }

    /**
     * Compute the set of blocker transaction IDs that a waiter at `position` must wait on.
     * Includes conflicting holders and conflicting waiters ahead in the queue so wait-for DFS
     * remains exact under writer-starvation fairness.
     * @param {Object} entry - Lock table entry
     * @param {number} txId - Waiting transaction identifier
     * @param {'SHARE'|'EXCLUSIVE'} mode - Requested lock mode
     * @param {boolean} isUpgrade - True if upgrading from SHARE to EXCLUSIVE
     * @param {number} position - Index in `entry.waitQueue`
     * @returns {Set<number>}
     * @private
     */
    _computeBlockersForPosition(entry, txId, mode, isUpgrade, position) {
        const blockers = new Set();

        for (const [holderTxId, holderMode] of entry.holders.entries()) {
            if (holderTxId === txId) {
                continue;
            }
            if (isUpgrade || !isCompatible(holderMode, mode)) {
                blockers.add(holderTxId);
            }
        }

        for (let i = 0; i < position && i < entry.waitQueue.length; i++) {
            const ahead = entry.waitQueue[i];
            if (ahead.txId === txId) {
                continue;
            }
            if (!isCompatible(ahead.mode, mode)) {
                blockers.add(ahead.txId);
            }
        }

        return blockers;
    }

    /**
     * Recompute wait-for blocker sets for every queued waiter on `entry` after queue or holder changes.
     * @param {Object} entry - Lock table entry
     * @private
     */
    _recomputeBlockers(entry) {
        for (let i = 0; i < entry.waitQueue.length; i++) {
            const waiter = entry.waitQueue[i];
            waiter.blockers = this._computeBlockersForPosition(
                entry, waiter.txId, waiter.mode, waiter.isUpgrade, i
            );
        }
    }

    /**
     * Detect whether adding edges `txId -> candidateBlockers` creates a cycle in the wait-for graph.
     * @param {number} txId - Requesting transaction identifier
     * @param {Set<number>} candidateBlockers - Transactions that `txId` would wait on
     * @returns {boolean} True if a deadlock cycle would be formed
     * @private
     */
    _wouldCauseDeadlock(txId, candidateBlockers) {
        if (candidateBlockers.size === 0) {
            return false;
        }
        const visited = new Set();
        const stack = [...candidateBlockers];

        while (stack.length > 0) {
            const current = stack.pop();
            if (current === txId) {
                return true;
            }
            if (visited.has(current)) {
                continue;
            }
            visited.add(current);

            const waiterSet = this.txWaiters.get(current);
            if (!waiterSet) {
                continue;
            }
            for (const { waiter } of waiterSet) {
                for (const nextBlocker of waiter.blockers) {
                    if (nextBlocker === txId) {
                        return true;
                    }
                    if (!visited.has(nextBlocker)) {
                        stack.push(nextBlocker);
                    }
                }
            }
        }

        return false;
    }

    /**
     * Enqueue a waiter promise on `entry.waitQueue` with optional `lock_timeout` timer.
     * @param {Object} entry - Lock table entry
     * @param {string} key - Logical row key
     * @param {number} txId - Waiting transaction identifier
     * @param {'SHARE'|'EXCLUSIVE'} mode - Requested lock mode
     * @param {boolean} isUpgrade - True if upgrading from SHARE to EXCLUSIVE
     * @param {number} insertIdx - Insertion position in `entry.waitQueue`
     * @param {number} timeoutMs - Timeout in milliseconds (`0` = no timeout)
     * @returns {Promise<{ acquired: boolean, skipped: boolean }>}
     * @private
     */
    _enqueueWaiter(entry, key, txId, mode, isUpgrade, insertIdx, timeoutMs, signal = null) {
        return new Promise((resolve, reject) => {
            const waiter = {
                txId,
                mode,
                isUpgrade,
                resolve,
                reject,
                timer: null,
                signal,
                onAbort: null,
                settled: false,
                blockers: new Set()
            };

            const waiterRef = { key, waiter };

            entry.waitQueue.splice(insertIdx, 0, waiter);
            let txSet = this.txWaiters.get(txId);
            if (!txSet) {
                txSet = new Set();
                this.txWaiters.set(txId, txSet);
            }
            txSet.add(waiterRef);
            this._recomputeBlockers(entry);

            const detachSignal = () => {
                if (waiter.signal && waiter.onAbort) {
                    waiter.signal.removeEventListener('abort', waiter.onAbort);
                    waiter.onAbort = null;
                }
            };

            if (timeoutMs > 0) {
                waiter.timer = setTimeout(() => {
                    if (waiter.settled) {
                        return;
                    }
                    waiter.settled = true;
                    waiter.timer = null;
                    detachSignal();

                    const idx = entry.waitQueue.indexOf(waiter);
                    if (idx !== -1) {
                        entry.waitQueue.splice(idx, 1);
                    }
                    this._removeTxWaiterRef(txId, waiterRef);
                    this._promoteWaiters(key);

                    reject(new ValidationError('canceling statement due to lock timeout', '55P03'));
                }, timeoutMs);
                waiter.timer.unref?.();
            }

            if (signal) {
                waiter.onAbort = () => {
                    if (waiter.settled) {
                        return;
                    }
                    waiter.settled = true;
                    if (waiter.timer) {
                        clearTimeout(waiter.timer);
                        waiter.timer = null;
                    }
                    waiter.onAbort = null;

                    const idx = entry.waitQueue.indexOf(waiter);
                    if (idx !== -1) {
                        entry.waitQueue.splice(idx, 1);
                    }
                    this._removeTxWaiterRef(txId, waiterRef);
                    this._promoteWaiters(key);

                    reject(signal.reason || new ValidationError('canceling statement due to user request', '57014'));
                };
                signal.addEventListener('abort', waiter.onAbort, { once: true });
            }
        });
    }

    /**
     * Remove a waiter tracking reference from `this.txWaiters`.
     * @param {number} txId - Transaction identifier
     * @param {{ key: string, waiter: Object }} waiterRef - Tracking entry to remove
     * @private
     */
    _removeTxWaiterRef(txId, waiterRef) {
        const txSet = this.txWaiters.get(txId);
        if (!txSet) {
            return;
        }
        txSet.delete(waiterRef);
        if (txSet.size === 0) {
            this.txWaiters.delete(txId);
        }
    }

    /**
     * Remove all tracking entries matching `waiter` from `this.txWaiters` for `txId`.
     * @param {number} txId - Transaction identifier
     * @param {Object} waiter - Waiter object being settled
     * @private
     */
    _removeTxWaiterByObject(txId, waiter) {
        const txSet = this.txWaiters.get(txId);
        if (!txSet) {
            return;
        }
        for (const ref of txSet) {
            if (ref.waiter === waiter) {
                txSet.delete(ref);
                break;
            }
        }
        if (txSet.size === 0) {
            this.txWaiters.delete(txId);
        }
    }

    /**
     * Promote eligible waiters at the front of `key`'s queue in strict FIFO order
     * (preserving upgrade priority and writer-starvation fairness).
     * @param {string} key - Logical row key
     * @private
     */
    _promoteWaiters(key) {
        const entry = this.locks.get(key);
        if (!entry) {
            return;
        }

        while (entry.waitQueue.length > 0) {
            const front = entry.waitQueue[0];

            if (front.isUpgrade) {
                // Upgrade succeeds only once all other SHARE holders have released
                if (entry.holders.size === 1 && entry.holders.has(front.txId)) {
                    entry.waitQueue.shift();
                    this._removeTxWaiterByObject(front.txId, front);
                    if (front.timer) {
                        clearTimeout(front.timer);
                        front.timer = null;
                    }
                    if (front.signal && front.onAbort) {
                        front.signal.removeEventListener('abort', front.onAbort);
                        front.onAbort = null;
                    }
                    entry.holders.set(front.txId, 'EXCLUSIVE');
                    front.settled = true;
                    front.resolve({ acquired: true, skipped: false });
                }
                // Either upgraded to EXCLUSIVE or still waiting on other holders — stop here
                break;
            }

            let compatible = true;
            for (const [holderTxId, holderMode] of entry.holders.entries()) {
                if (holderTxId === front.txId) {
                    continue;
                }
                if (!isCompatible(holderMode, front.mode)) {
                    compatible = false;
                    break;
                }
            }

            if (!compatible) {
                break;
            }

            entry.waitQueue.shift();
            this._removeTxWaiterByObject(front.txId, front);
            if (front.timer) {
                clearTimeout(front.timer);
                front.timer = null;
            }
            if (front.signal && front.onAbort) {
                front.signal.removeEventListener('abort', front.onAbort);
                front.onAbort = null;
            }
            this._grantLock(entry, front.txId, key, front.mode);
            front.settled = true;
            front.resolve({ acquired: true, skipped: false });

            if (front.mode === 'EXCLUSIVE') {
                break;
            }
        }

        if (entry.holders.size === 0 && entry.waitQueue.length === 0) {
            this.locks.delete(key);
        } else {
            this._recomputeBlockers(entry);
        }
    }

    /**
     * Parses a logical row lock key (`row:{schema}.{table}:{encodedPk}`) into components.
     * @param {string} key - Logical lock key
     * @returns {{ schemaName: string|null, tableName: string|null, encodedPk: string|null }}
     * @private
     */
    _parseRowLockKey(key) {
        if (typeof key !== 'string' || !key.startsWith('row:')) {
            return { schemaName: null, tableName: null, encodedPk: null };
        }
        const firstSep = 4;
        const secondSep = key.indexOf(':', firstSep);
        if (secondSep === -1) {
            return { schemaName: null, tableName: null, encodedPk: null };
        }
        const qualified = key.slice(firstSep, secondSep);
        const dotIdx = qualified.indexOf('.');
        const schemaName = dotIdx === -1 ? 'public' : qualified.slice(0, dotIdx);
        const tableName = dotIdx === -1 ? qualified : qualified.slice(dotIdx + 1);
        const encodedPk = key.slice(secondSep + 1);
        return { schemaName, tableName, encodedPk };
    }

    /**
     * Returns whether `txId` is currently blocked waiting in any lock queue.
     * @param {number|null|undefined} txId - Transaction identifier
     * @returns {boolean}
     */
    isWaiting(txId) {
        if (txId === null || txId === undefined) {
            return false;
        }
        const waiters = this.txWaiters.get(txId);
        return Boolean(waiters && waiters.size > 0);
    }

    /**
     * Returns aggregate counts of currently held and queued lock entries for Prometheus gauges.
     * @returns {{ held: number, waiting: number }}
     */
    getCounts() {
        let held = 0;
        let waiting = 0;
        for (const entry of this.locks.values()) {
            held += entry.holders.size;
            waiting += entry.waitQueue.length;
        }
        return { held, waiting };
    }

    /**
     * Captures a consistent snapshot of all held and waiting row locks for `pg_locks`.
     * @returns {Array<{ locktype: string, key: string, schemaName: string|null, tableName: string|null, encodedPk: string|null, transactionid: number, mode: 'ExclusiveLock'|'ShareLock', granted: boolean }>}
     */
    getLocksSnapshot() {
        const snapshot = [];
        const formatMode = (mode) => (mode === 'EXCLUSIVE' ? 'ExclusiveLock' : 'ShareLock');

        for (const [key, entry] of this.locks.entries()) {
            const parsed = this._parseRowLockKey(key);
            for (const [txId, mode] of entry.holders.entries()) {
                snapshot.push({
                    locktype: 'tuple',
                    key,
                    ...parsed,
                    transactionid: txId,
                    mode: formatMode(mode),
                    granted: true
                });
            }
            for (const waiter of entry.waitQueue) {
                snapshot.push({
                    locktype: 'tuple',
                    key,
                    ...parsed,
                    transactionid: waiter.txId,
                    mode: formatMode(waiter.mode),
                    granted: false
                });
            }
        }
        return snapshot;
    }
}
