import ValidationError from './errors/ValidationError.js';
import { defaultRealEnv } from '../utils/env/index.js';

const VALID_LOCK_MODES = new Set(['SHARE', 'EXCLUSIVE']);

export const TABLE_LOCK_MODES = Object.freeze([
    'ACCESS SHARE',
    'ROW SHARE',
    'ROW EXCLUSIVE',
    'SHARE UPDATE EXCLUSIVE',
    'SHARE',
    'SHARE ROW EXCLUSIVE',
    'EXCLUSIVE',
    'ACCESS EXCLUSIVE'
]);

const TABLE_LOCK_CONFLICTS = Object.freeze({
    'ACCESS SHARE': new Set(['ACCESS EXCLUSIVE']),
    'ROW SHARE': new Set(['EXCLUSIVE', 'ACCESS EXCLUSIVE']),
    'ROW EXCLUSIVE': new Set(['SHARE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
    'SHARE UPDATE EXCLUSIVE': new Set(['SHARE UPDATE EXCLUSIVE', 'SHARE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
    'SHARE': new Set(['ROW EXCLUSIVE', 'SHARE UPDATE EXCLUSIVE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
    'SHARE ROW EXCLUSIVE': new Set(['ROW EXCLUSIVE', 'SHARE UPDATE EXCLUSIVE', 'SHARE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
    'EXCLUSIVE': new Set(['ROW SHARE', 'ROW EXCLUSIVE', 'SHARE UPDATE EXCLUSIVE', 'SHARE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
    'ACCESS EXCLUSIVE': new Set(TABLE_LOCK_MODES)
});

const TABLE_LOCK_PG_NAMES = Object.freeze({
    'ACCESS SHARE': 'AccessShareLock',
    'ROW SHARE': 'RowShareLock',
    'ROW EXCLUSIVE': 'RowExclusiveLock',
    'SHARE UPDATE EXCLUSIVE': 'ShareUpdateExclusiveLock',
    'SHARE': 'ShareLock',
    'SHARE ROW EXCLUSIVE': 'ShareRowExclusiveLock',
    'EXCLUSIVE': 'ExclusiveLock',
    'ACCESS EXCLUSIVE': 'AccessExclusiveLock'
});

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
 * Checks whether two PostgreSQL table-level lock modes are compatible.
 * @param {string} modeA - Existing or ahead table lock mode
 * @param {string} modeB - Requested table lock mode
 * @returns {boolean}
 */
function isTableModeCompatible(modeA, modeB) {
    const conflicts = TABLE_LOCK_CONFLICTS[modeA];
    return conflicts ? !conflicts.has(modeB) : false;
}

/**
 * Builds the canonical lock table key for a schema-qualified relation.
 * @param {string} schemaName - Schema name
 * @param {string} tableName - Table name
 * @returns {string}
 */
function buildTableLockKey(schemaName, tableName) {
    return `table:${schemaName || 'public'}.${tableName}`;
}

const INT32_MIN = -2147483648;
const INT32_MAX = 2147483647;
const INT64_MIN = -9223372036854775808n;
const INT64_MAX = 9223372036854775807n;

/**
 * Normalizes single-BIGINT or two-INT4 advisory lock arguments into a canonical
 * lock key and PostgreSQL `pg_locks` `(classid, objid, objsubid)` triple.
 * Single-key (`objsubid = 1`) and two-key (`objsubid = 2`) namespaces are disjoint,
 * matching PostgreSQL advisory lock semantics.
 * @param {bigint|number} key1 - 64-bit key (1-arg form) or first 32-bit key (2-arg form)
 * @param {number} [key2] - Optional second 32-bit key
 * @returns {{ key: string, classid: number, objid: number, objsubid: 1|2 }}
 */
export function buildAdvisoryLockKey(key1, key2 = undefined) {
    if (key2 === undefined) {
        const bigKey = typeof key1 === 'bigint' ? key1 : BigInt(Math.trunc(Number(key1)));
        if (bigKey < INT64_MIN || bigKey > INT64_MAX) {
            throw new ValidationError(`bigint out of range: ${bigKey}`, '22003');
        }
        const classid = Number(BigInt.asIntN(32, bigKey >> 32n));
        const objid = Number(BigInt.asIntN(32, bigKey & 0xffffffffn));
        return {
            key: `adv:1:${bigKey.toString()}`,
            classid,
            objid,
            objsubid: 1
        };
    }
    const k1 = typeof key1 === 'bigint' ? Number(key1) : Math.trunc(Number(key1));
    const k2 = typeof key2 === 'bigint' ? Number(key2) : Math.trunc(Number(key2));
    if (!Number.isInteger(k1) || k1 < INT32_MIN || k1 > INT32_MAX) {
        throw new ValidationError(`integer out of range: ${key1}`, '22003');
    }
    if (!Number.isInteger(k2) || k2 < INT32_MIN || k2 > INT32_MAX) {
        throw new ValidationError(`integer out of range: ${key2}`, '22003');
    }
    return {
        key: `adv:2:${k1}:${k2}`,
        classid: k1,
        objid: k2,
        objsubid: 2
    };
}

/**
 * Checks whether a per-session advisory holder record has no remaining session or xact lock counts.
 * @param {Object} holder - Advisory lock holder state
 * @returns {boolean}
 */
function isAdvisoryHolderEmpty(holder) {
    return (
        holder.sessionShared === 0 &&
        holder.sessionExclusive === 0 &&
        holder.xactShared.size === 0 &&
        holder.xactExclusive.size === 0
    );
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
    /**
     * @param {Object} [options={}]
     * @param {import('../utils/env/RealEnv.js').RealEnv|import('../utils/env/SimEnv.js').SimEnv} [options.env=defaultRealEnv]
     */
    constructor(options = {}) {
        this.env = options.env || defaultRealEnv;
        /** @type {Map<string, { isTableLock?: boolean, holders: Map<number, any>, waitQueue: Array<Object> }>} */
        this.locks = new Map();
        /** @type {Map<number, Set<string>>} */
        this.txLocks = new Map();
        /** @type {Map<number, Set<string>>} */
        this.txTableLocks = new Map();
        /** @type {Map<number, Set<{ key: string, waiter: Object }>>} */
        this.txWaiters = new Map();
        /** @type {Map<string, { classid: number, objid: number, objsubid: 1|2, holders: Map<string, Object>, waitQueue: Array<Object> }>} */
        this.advisoryLocks = new Map();
        /** @type {Map<string, Set<string>>} */
        this.sessionAdvisoryKeys = new Map();
        /** @type {Map<number, { sessionId: string, keys: Set<string> }>} */
        this.txAdvisoryKeys = new Map();
        /** @type {Map<string, Set<{ key: string, waiter: Object }>>} */
        this.advisoryWaiters = new Map();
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
            throw (signal.reason && signal.reason.sqlState)
                ? signal.reason
                : new ValidationError('canceling statement due to user request', '57014');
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
     * Acquire a table-level lock on `schemaName.tableName` for transaction `txId`.
     *
     * MUST NOT be awaited while holding `commitMutex`.
     *
     * @param {number} txId - Owning transaction (or ephemeral autocommit) identifier
     * @param {string} schemaName - Schema name
     * @param {string} tableName - Table name
     * @param {string} mode - PostgreSQL table lock mode
     * @param {Object} [options={}] - Lock acquisition options (`option`, `timeoutMs`, `signal`)
     * @returns {Promise<{ acquired: boolean, skipped: boolean, waited: boolean }>}
     */
    async acquireTableLock(txId, schemaName, tableName, mode, options = {}) {
        const normalizedMode = String(mode || '').toUpperCase().trim();
        if (!TABLE_LOCK_CONFLICTS[normalizedMode]) {
            throw new ValidationError(`Invalid table lock mode: ${mode}`, '0A000');
        }

        const option = options.option ?? null;
        const timeoutMs = options.timeoutMs ?? 0;
        const signal = options.signal ?? null;
        if (signal?.aborted) {
            throw (signal.reason && signal.reason.sqlState)
                ? signal.reason
                : new ValidationError('canceling statement due to user request', '57014');
        }

        const key = buildTableLockKey(schemaName, tableName);
        let entry = this.locks.get(key);
        if (!entry) {
            entry = { isTableLock: true, holders: new Map(), waitQueue: [] };
            this.locks.set(key, entry);
            this._grantTableLock(entry, txId, key, normalizedMode);
            return { acquired: true, skipped: false, waited: false };
        }

        const heldModes = entry.holders.get(txId);
        if (heldModes) {
            // Re-entrant acquisition: already holding the requested mode or ACCESS EXCLUSIVE
            if (heldModes.has(normalizedMode) || heldModes.has('ACCESS EXCLUSIVE')) {
                return { acquired: true, skipped: false, waited: false };
            }

            // Lock strengthening succeeds immediately if compatible with every other current holder
            // so a holder upgrading its lock never starves or self-deadlocks behind queued waiters.
            if (!this._tableConflictsWithOtherHolders(entry, txId, normalizedMode)) {
                this._grantTableLock(entry, txId, key, normalizedMode);
                return { acquired: true, skipped: false, waited: false };
            }

            if (option === 'NOWAIT') {
                throw new ValidationError(`could not obtain lock on relation "${tableName}"`, '55P03');
            }

            const insertIdx = this._findUpgradeInsertIndex(entry);
            const candidateBlockers = this._computeBlockersForPosition(entry, txId, normalizedMode, true, insertIdx);
            if (this._wouldCauseDeadlock(txId, candidateBlockers)) {
                throw new ValidationError('deadlock detected', '40P01');
            }

            return this._enqueueWaiter(
                entry, key, txId, normalizedMode, true, insertIdx, timeoutMs, signal, 'relation'
            );
        }

        if (this._canGrantTableLockImmediately(entry, normalizedMode)) {
            this._grantTableLock(entry, txId, key, normalizedMode);
            return { acquired: true, skipped: false, waited: false };
        }

        if (option === 'NOWAIT') {
            throw new ValidationError(`could not obtain lock on relation "${tableName}"`, '55P03');
        }

        const insertIdx = entry.waitQueue.length;
        const candidateBlockers = this._computeBlockersForPosition(entry, txId, normalizedMode, false, insertIdx);
        if (this._wouldCauseDeadlock(txId, candidateBlockers)) {
            throw new ValidationError('deadlock detected', '40P01');
        }

        return this._enqueueWaiter(
            entry, key, txId, normalizedMode, false, insertIdx, timeoutMs, signal, 'relation'
        );
    }

    /**
     * Check whether transaction `txId` currently holds a table lock on `schemaName.tableName`
     * (optionally verifying it holds `mode` or `ACCESS EXCLUSIVE`).
     * @param {number} txId - Transaction identifier
     * @param {string} schemaName - Schema name
     * @param {string} tableName - Table name
     * @param {string|null} [mode=null] - Optional specific lock mode
     * @returns {boolean}
     */
    hasTableLock(txId, schemaName, tableName, mode = null) {
        const entry = this.locks.get(buildTableLockKey(schemaName, tableName));
        if (!entry || !entry.isTableLock) {
            return false;
        }
        const heldModes = entry.holders.get(txId);
        if (!heldModes || heldModes.size === 0) {
            return false;
        }
        if (!mode) {
            return true;
        }
        const normalizedMode = String(mode).toUpperCase().trim();
        return heldModes.has(normalizedMode) || heldModes.has('ACCESS EXCLUSIVE');
    }

    /**
     * Return the number of distinct table locks currently held by `txId`.
     * @param {number} txId - Transaction identifier
     * @returns {number}
     */
    getHeldTableLockCount(txId) {
        return this.txTableLocks.get(txId)?.size ?? 0;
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
     * Release all row and table locks held by `txId`, cancel any pending lock waits for `txId`,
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
                        this.env.clock.clearTimeout(waiter.timer);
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

        const heldTableKeys = this.txTableLocks.get(txId);
        if (heldTableKeys) {
            for (const key of heldTableKeys) {
                affectedKeys.add(key);
                const entry = this.locks.get(key);
                if (entry) {
                    entry.holders.delete(txId);
                }
            }
            this.txTableLocks.delete(txId);
        }

        for (const key of affectedKeys) {
            this._promoteWaiters(key);
        }

        this.releaseTransactionAdvisoryLocks(txId);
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
     * Capture a snapshot of all row and table locks and modes currently held by `txId`.
     * Used by `SAVEPOINT` so `ROLLBACK TO SAVEPOINT` can release locks acquired afterwards.
     * @param {number} txId - Transaction identifier
     * @returns {Map<string, 'SHARE'|'EXCLUSIVE'|Set<string>>}
     */
    snapshotHeldLocks(txId) {
        const snapshot = new Map();
        const heldKeys = this.txLocks.get(txId);
        if (heldKeys) {
            for (const key of heldKeys) {
                const entry = this.locks.get(key);
                const mode = entry?.holders.get(txId);
                if (mode) {
                    snapshot.set(key, mode);
                }
            }
        }
        const heldTableKeys = this.txTableLocks.get(txId);
        if (heldTableKeys) {
            for (const key of heldTableKeys) {
                const entry = this.locks.get(key);
                const modes = entry?.holders.get(txId);
                if (modes && modes.size > 0) {
                    snapshot.set(key, new Set(modes));
                }
            }
        }
        return snapshot;
    }

    /**
     * Restore `txId`'s held locks to an earlier savepoint snapshot, releasing any locks
     * acquired after the savepoint and downgrading any post-savepoint lock upgrades.
     * @param {number} txId - Transaction identifier
     * @param {Map<string, 'SHARE'|'EXCLUSIVE'|Set<string>>} savedLocks - Snapshot from `snapshotHeldLocks`
     */
    restoreHeldLocks(txId, savedLocks) {
        const heldKeys = this.txLocks.get(txId);
        if (heldKeys && heldKeys.size > 0) {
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

        const heldTableKeys = this.txTableLocks.get(txId);
        if (heldTableKeys && heldTableKeys.size > 0) {
            for (const key of [...heldTableKeys]) {
                const entry = this.locks.get(key);
                if (!savedLocks.has(key)) {
                    if (entry) {
                        entry.holders.delete(txId);
                    }
                    heldTableKeys.delete(key);
                    if (heldTableKeys.size === 0) {
                        this.txTableLocks.delete(txId);
                    }
                    this._promoteWaiters(key);
                } else {
                    const savedModes = savedLocks.get(key);
                    const currentModes = entry?.holders.get(txId);
                    if (
                        entry &&
                        currentModes instanceof Set &&
                        savedModes instanceof Set &&
                        (currentModes.size !== savedModes.size ||
                            [...currentModes].some(m => !savedModes.has(m)))
                    ) {
                        entry.holders.set(txId, new Set(savedModes));
                        this._promoteWaiters(key);
                    }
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
                        this.env.clock.clearTimeout(waiter.timer);
                        waiter.timer = null;
                    }
                    if (waiter.signal && waiter.onAbort) {
                        waiter.signal.removeEventListener('abort', waiter.onAbort);
                        waiter.onAbort = null;
                    }
                    waiter.reject(new ValidationError('database closed while waiting for lock', '57P01'));
                }
            }
        }
        for (const entry of this.advisoryLocks.values()) {
            for (const waiter of entry.waitQueue) {
                if (!waiter.settled) {
                    waiter.settled = true;
                    this._clearWaiterHandles(waiter);
                    waiter.reject(new ValidationError('database closed while waiting for lock', '57P01'));
                }
            }
        }
        this.locks.clear();
        this.txLocks.clear();
        this.txTableLocks.clear();
        this.txWaiters.clear();
        this.advisoryLocks.clear();
        this.sessionAdvisoryKeys.clear();
        this.txAdvisoryKeys.clear();
        this.advisoryWaiters.clear();
    }

    /**
     * Record a granted table lock mode in both `entry.holders` and `this.txTableLocks`.
     * @param {Object} entry - Lock table entry
     * @param {number} txId - Transaction identifier
     * @param {string} key - Logical table lock key
     * @param {string} mode - Granted table lock mode
     * @private
     */
    _grantTableLock(entry, txId, key, mode) {
        let modeSet = entry.holders.get(txId);
        if (!modeSet) {
            modeSet = new Set();
            entry.holders.set(txId, modeSet);
        }
        modeSet.add(mode);
        let held = this.txTableLocks.get(txId);
        if (!held) {
            held = new Set();
            this.txTableLocks.set(txId, held);
        }
        held.add(key);
    }

    /**
     * Check whether `mode` conflicts with any holder on `entry` other than `txId`.
     * @param {Object} entry - Table lock entry
     * @param {number} txId - Requesting transaction identifier
     * @param {string} mode - Requested table lock mode
     * @returns {boolean}
     * @private
     */
    _tableConflictsWithOtherHolders(entry, txId, mode) {
        for (const [holderTxId, heldModes] of entry.holders.entries()) {
            if (holderTxId === txId) {
                continue;
            }
            for (const heldMode of heldModes) {
                if (!isTableModeCompatible(heldMode, mode)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Determine whether a non-holder table lock request can be granted without waiting.
     * @param {Object} entry - Table lock entry
     * @param {string} mode - Requested table lock mode
     * @returns {boolean}
     * @private
     */
    _canGrantTableLockImmediately(entry, mode) {
        for (const heldModes of entry.holders.values()) {
            for (const heldMode of heldModes) {
                if (!isTableModeCompatible(heldMode, mode)) {
                    return false;
                }
            }
        }
        // Prevent lock starvation: do not leapfrog conflicting queued waiters
        for (const waiter of entry.waitQueue) {
            if (!isTableModeCompatible(waiter.mode, mode)) {
                return false;
            }
        }
        return true;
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
     * @param {string} mode - Requested lock mode
     * @param {boolean} isUpgrade - True if upgrading an existing held lock
     * @param {number} position - Index in `entry.waitQueue`
     * @returns {Set<number>}
     * @private
     */
    _computeBlockersForPosition(entry, txId, mode, isUpgrade, position) {
        const blockers = new Set();

        if (entry.isTableLock) {
            for (const [holderTxId, heldModes] of entry.holders.entries()) {
                if (holderTxId === txId) {
                    continue;
                }
                for (const heldMode of heldModes) {
                    if (!isTableModeCompatible(heldMode, mode)) {
                        blockers.add(holderTxId);
                        break;
                    }
                }
            }

            for (let i = 0; i < position && i < entry.waitQueue.length; i++) {
                const ahead = entry.waitQueue[i];
                if (ahead.txId === txId) {
                    continue;
                }
                if (!isTableModeCompatible(ahead.mode, mode)) {
                    blockers.add(ahead.txId);
                }
            }

            return blockers;
        }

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
     * @param {string} key - Logical lock key
     * @param {number} txId - Waiting transaction identifier
     * @param {string} mode - Requested lock mode
     * @param {boolean} isUpgrade - True if upgrading an existing held lock
     * @param {number} insertIdx - Insertion position in `entry.waitQueue`
     * @param {number} timeoutMs - Timeout in milliseconds (`0` = no timeout)
     * @param {AbortSignal|null} [signal=null] - Cancellation signal
     * @param {'tuple'|'relation'} [locktype='tuple'] - Lock granularity
     * @returns {Promise<{ acquired: boolean, skipped: boolean, waited?: boolean }>}
     * @private
     */
    _enqueueWaiter(entry, key, txId, mode, isUpgrade, insertIdx, timeoutMs, signal = null, locktype = 'tuple') {
        return new Promise((resolve, reject) => {
            const waiter = {
                txId,
                mode,
                isUpgrade,
                locktype,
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
                waiter.timer = this.env.clock.setTimeout(() => {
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
                        this.env.clock.clearTimeout(waiter.timer);
                        waiter.timer = null;
                    }
                    waiter.onAbort = null;

                    const idx = entry.waitQueue.indexOf(waiter);
                    if (idx !== -1) {
                        entry.waitQueue.splice(idx, 1);
                    }
                    this._removeTxWaiterRef(txId, waiterRef);
                    this._promoteWaiters(key);

                    reject(
                        (signal.reason && signal.reason.sqlState)
                            ? signal.reason
                            : new ValidationError('canceling statement due to user request', '57014')
                    );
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
     * Clear pending timer and abort listener for a settling waiter.
     * @param {Object} waiter - Waiter object
     * @private
     */
    _clearWaiterHandles(waiter) {
        if (waiter.timer) {
            this.env.clock.clearTimeout(waiter.timer);
            waiter.timer = null;
        }
        if (waiter.signal && waiter.onAbort) {
            waiter.signal.removeEventListener('abort', waiter.onAbort);
            waiter.onAbort = null;
        }
    }

    /**
     * Promote eligible waiters at the front of `key`'s queue in strict FIFO order
     * (preserving upgrade priority and writer-starvation fairness).
     * @param {string} key - Logical lock key
     * @private
     */
    _promoteWaiters(key) {
        const entry = this.locks.get(key);
        if (!entry) {
            return;
        }

        if (entry.isTableLock) {
            while (entry.waitQueue.length > 0) {
                const front = entry.waitQueue[0];
                if (this._tableConflictsWithOtherHolders(entry, front.txId, front.mode)) {
                    break;
                }
                entry.waitQueue.shift();
                this._removeTxWaiterByObject(front.txId, front);
                this._clearWaiterHandles(front);
                this._grantTableLock(entry, front.txId, key, front.mode);
                front.settled = true;
                front.resolve({ acquired: true, skipped: false, waited: true });
            }

            if (entry.holders.size === 0 && entry.waitQueue.length === 0) {
                this.locks.delete(key);
            } else {
                this._recomputeBlockers(entry);
            }
            return;
        }

        while (entry.waitQueue.length > 0) {
            const front = entry.waitQueue[0];

            if (front.isUpgrade) {
                // Upgrade succeeds only once all other SHARE holders have released
                if (entry.holders.size === 1 && entry.holders.has(front.txId)) {
                    entry.waitQueue.shift();
                    this._removeTxWaiterByObject(front.txId, front);
                    this._clearWaiterHandles(front);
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
            this._clearWaiterHandles(front);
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
     * Parses a logical table lock key (`table:{schema}.{table}`) into components.
     * @param {string} key - Logical table lock key
     * @returns {{ schemaName: string|null, tableName: string|null, encodedPk: null }}
     * @private
     */
    _parseTableLockKey(key) {
        if (typeof key !== 'string' || !key.startsWith('table:')) {
            return { schemaName: null, tableName: null, encodedPk: null };
        }
        const qualified = key.slice(6);
        const dotIdx = qualified.indexOf('.');
        const schemaName = dotIdx === -1 ? 'public' : qualified.slice(0, dotIdx);
        const tableName = dotIdx === -1 ? qualified : qualified.slice(dotIdx + 1);
        return { schemaName, tableName, encodedPk: null };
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
     * Returns the lock granularity (`'tuple'` or `'relation'`) that `txId` is currently waiting on, or null.
     * @param {number|null|undefined} txId - Transaction identifier
     * @returns {'tuple'|'relation'|null}
     */
    getWaitLockType(txId) {
        if (txId === null || txId === undefined) {
            return null;
        }
        const waiters = this.txWaiters.get(txId);
        if (!waiters || waiters.size === 0) {
            return null;
        }
        for (const { waiter } of waiters) {
            return waiter.locktype === 'relation' ? 'relation' : 'tuple';
        }
        return null;
    }

    /**
     * Returns aggregate counts of currently held and queued row lock entries for Prometheus gauges.
     * @returns {{ held: number, waiting: number }}
     */
    getCounts() {
        let held = 0;
        let waiting = 0;
        for (const entry of this.locks.values()) {
            if (entry.isTableLock) {
                continue;
            }
            held += entry.holders.size;
            waiting += entry.waitQueue.length;
        }
        return { held, waiting };
    }

    /**
     * Acquires a session-level or transaction-level advisory lock, blocking until granted
     * or canceled by `lock_timeout` (`55P03`), `AbortSignal` (`57014`), or deadlock (`40P01`).
     * Re-entrant per session across both session and transaction scopes.
     * @param {string} sessionId - Stable session identifier
     * @param {{ key: string, classid: number, objid: number, objsubid: 1|2 }} keyInfo - Normalized advisory key
     * @param {'SHARE'|'EXCLUSIVE'} mode - Requested lock mode
     * @param {Object} [options={}] - Options (`isXact`, `txId`, `pid`, `timeoutMs`, `signal`)
     * @returns {Promise<boolean>}
     */
    async acquireAdvisoryLock(sessionId, keyInfo, mode, options = {}) {
        if (!VALID_LOCK_MODES.has(mode)) {
            throw new ValidationError(`Invalid advisory lock mode: ${mode}`, '0A000');
        }
        const isXact = Boolean(options.isXact);
        const txId = options.txId ?? null;
        const pid = options.pid ?? null;
        const timeoutMs = options.timeoutMs ?? 0;
        const signal = options.signal ?? null;

        if (signal?.aborted) {
            throw (signal.reason && signal.reason.sqlState)
                ? signal.reason
                : new ValidationError('canceling statement due to user request', '57014');
        }

        let entry = this.advisoryLocks.get(keyInfo.key);
        if (!entry) {
            entry = {
                classid: keyInfo.classid,
                objid: keyInfo.objid,
                objsubid: keyInfo.objsubid,
                holders: new Map(),
                waitQueue: []
            };
            this.advisoryLocks.set(keyInfo.key, entry);
            this._grantAdvisoryLock(entry, keyInfo.key, sessionId, pid, txId, mode, isXact);
            return true;
        }

        const existing = entry.holders.get(sessionId);
        if (existing) {
            const hasExcl = existing.sessionExclusive > 0 || existing.xactExclusive.size > 0;
            if (hasExcl || mode === 'SHARE' || !this._advisoryConflictsWithOtherHolders(entry, sessionId, mode)) {
                this._grantAdvisoryLock(entry, keyInfo.key, sessionId, pid, txId, mode, isXact);
                return true;
            }
            const insertIdx = this._findUpgradeInsertIndex(entry);
            const candidateBlockers = this._computeAdvisoryBlockersForPosition(entry, sessionId, mode, true, insertIdx);
            if (this._wouldCauseAdvisoryDeadlock(sessionId, candidateBlockers)) {
                throw new ValidationError('deadlock detected', '40P01');
            }
            return this._enqueueAdvisoryWaiter(
                entry, keyInfo.key, sessionId, pid, txId, mode, isXact, true, insertIdx, timeoutMs, signal
            );
        }

        if (this._canGrantAdvisoryImmediately(entry, sessionId, mode)) {
            this._grantAdvisoryLock(entry, keyInfo.key, sessionId, pid, txId, mode, isXact);
            return true;
        }

        const insertIdx = entry.waitQueue.length;
        const candidateBlockers = this._computeAdvisoryBlockersForPosition(entry, sessionId, mode, false, insertIdx);
        if (this._wouldCauseAdvisoryDeadlock(sessionId, candidateBlockers)) {
            throw new ValidationError('deadlock detected', '40P01');
        }
        return this._enqueueAdvisoryWaiter(
            entry, keyInfo.key, sessionId, pid, txId, mode, isXact, false, insertIdx, timeoutMs, signal
        );
    }

    /**
     * Attempts to acquire an advisory lock without waiting. Returns `true` if granted, `false` otherwise.
     * @param {string} sessionId - Stable session identifier
     * @param {{ key: string, classid: number, objid: number, objsubid: 1|2 }} keyInfo - Normalized advisory key
     * @param {'SHARE'|'EXCLUSIVE'} mode - Requested lock mode
     * @param {Object} [options={}] - Options (`isXact`, `txId`, `pid`)
     * @returns {boolean}
     */
    tryAcquireAdvisoryLock(sessionId, keyInfo, mode, options = {}) {
        if (!VALID_LOCK_MODES.has(mode)) {
            throw new ValidationError(`Invalid advisory lock mode: ${mode}`, '0A000');
        }
        const isXact = Boolean(options.isXact);
        const txId = options.txId ?? null;
        const pid = options.pid ?? null;

        let entry = this.advisoryLocks.get(keyInfo.key);
        if (!entry) {
            entry = {
                classid: keyInfo.classid,
                objid: keyInfo.objid,
                objsubid: keyInfo.objsubid,
                holders: new Map(),
                waitQueue: []
            };
            this.advisoryLocks.set(keyInfo.key, entry);
            this._grantAdvisoryLock(entry, keyInfo.key, sessionId, pid, txId, mode, isXact);
            return true;
        }

        const existing = entry.holders.get(sessionId);
        if (existing) {
            const hasExcl = existing.sessionExclusive > 0 || existing.xactExclusive.size > 0;
            if (hasExcl || mode === 'SHARE' || !this._advisoryConflictsWithOtherHolders(entry, sessionId, mode)) {
                this._grantAdvisoryLock(entry, keyInfo.key, sessionId, pid, txId, mode, isXact);
                return true;
            }
            return false;
        }

        if (this._canGrantAdvisoryImmediately(entry, sessionId, mode)) {
            this._grantAdvisoryLock(entry, keyInfo.key, sessionId, pid, txId, mode, isXact);
            return true;
        }
        return false;
    }

    /**
     * Decrements a session-level advisory lock count held by `sessionId` for `keyInfo` and `mode`.
     * Does not release transaction-level advisory locks. Returns `true` if a lock was released.
     * @param {string} sessionId - Stable session identifier
     * @param {{ key: string }} keyInfo - Normalized advisory key
     * @param {'SHARE'|'EXCLUSIVE'} mode - Lock mode to release
     * @returns {boolean}
     */
    releaseAdvisoryLock(sessionId, keyInfo, mode) {
        const entry = this.advisoryLocks.get(keyInfo.key);
        if (!entry) {
            return false;
        }
        const holder = entry.holders.get(sessionId);
        if (!holder) {
            return false;
        }
        if (mode === 'EXCLUSIVE') {
            if (holder.sessionExclusive <= 0) {
                return false;
            }
            holder.sessionExclusive -= 1;
        } else {
            if (holder.sessionShared <= 0) {
                return false;
            }
            holder.sessionShared -= 1;
        }

        if (holder.sessionShared === 0 && holder.sessionExclusive === 0) {
            const sessSet = this.sessionAdvisoryKeys.get(sessionId);
            if (sessSet) {
                sessSet.delete(keyInfo.key);
                if (sessSet.size === 0) {
                    this.sessionAdvisoryKeys.delete(sessionId);
                }
            }
        }
        if (isAdvisoryHolderEmpty(holder)) {
            entry.holders.delete(sessionId);
        }
        this._promoteAdvisoryWaiters(keyInfo.key);
        return true;
    }

    /**
     * Releases all session-level advisory locks held by `sessionId`.
     * When `cancelWaiters` is true (session disconnect), also aborts any queued advisory waits.
     * @param {string} sessionId - Stable session identifier
     * @param {boolean} [cancelWaiters=false] - Whether to reject pending advisory waiters for this session
     */
    releaseAllSessionAdvisoryLocks(sessionId, cancelWaiters = false) {
        const affectedKeys = new Set();

        if (cancelWaiters) {
            const pending = this.advisoryWaiters.get(sessionId);
            if (pending) {
                for (const { key, waiter } of pending) {
                    affectedKeys.add(key);
                    if (!waiter.settled) {
                        waiter.settled = true;
                        this._clearWaiterHandles(waiter);
                        const entry = this.advisoryLocks.get(key);
                        if (entry) {
                            const idx = entry.waitQueue.indexOf(waiter);
                            if (idx !== -1) {
                                entry.waitQueue.splice(idx, 1);
                            }
                        }
                        waiter.reject(new ValidationError('terminating connection while waiting for advisory lock', '57P01'));
                    }
                }
                this.advisoryWaiters.delete(sessionId);
            }
        }

        const heldKeys = this.sessionAdvisoryKeys.get(sessionId);
        if (heldKeys) {
            for (const key of heldKeys) {
                affectedKeys.add(key);
                const entry = this.advisoryLocks.get(key);
                const holder = entry?.holders.get(sessionId);
                if (holder) {
                    holder.sessionShared = 0;
                    holder.sessionExclusive = 0;
                    if (isAdvisoryHolderEmpty(holder)) {
                        entry.holders.delete(sessionId);
                    }
                }
            }
            this.sessionAdvisoryKeys.delete(sessionId);
        }

        for (const key of affectedKeys) {
            this._promoteAdvisoryWaiters(key);
        }
    }

    /**
     * Releases all transaction-level advisory locks acquired under `txId` (including
     * ephemeral statement-scoped autocommit identifiers) and wakes compatible waiters.
     * @param {number|string} txId - Transaction or ephemeral statement identifier
     */
    releaseTransactionAdvisoryLocks(txId) {
        if (txId === null || txId === undefined) {
            return;
        }
        const rec = this.txAdvisoryKeys.get(txId);
        if (!rec) {
            return;
        }
        this.txAdvisoryKeys.delete(txId);
        for (const key of rec.keys) {
            const entry = this.advisoryLocks.get(key);
            const holder = entry?.holders.get(rec.sessionId);
            if (holder) {
                holder.xactShared.delete(txId);
                holder.xactExclusive.delete(txId);
                if (isAdvisoryHolderEmpty(holder)) {
                    entry.holders.delete(rec.sessionId);
                }
            }
            this._promoteAdvisoryWaiters(key);
        }
    }

    /**
     * Returns whether `sessionId` is currently waiting on an advisory lock.
     * @param {string|null|undefined} sessionId - Stable session identifier
     * @returns {boolean}
     */
    isSessionWaitingOnAdvisory(sessionId) {
        if (!sessionId) return false;
        const set = this.advisoryWaiters.get(sessionId);
        return Boolean(set && set.size > 0);
    }

    /**
     * Records a granted advisory lock on `entry` and its session/tx ownership index.
     * @private
     */
    _grantAdvisoryLock(entry, key, sessionId, pid, txId, mode, isXact) {
        let holder = entry.holders.get(sessionId);
        if (!holder) {
            holder = {
                pid,
                sessionShared: 0,
                sessionExclusive: 0,
                xactShared: new Map(),
                xactExclusive: new Map()
            };
            entry.holders.set(sessionId, holder);
        } else if (pid !== null && pid !== undefined) {
            holder.pid = pid;
        }

        if (isXact) {
            const targetMap = mode === 'EXCLUSIVE' ? holder.xactExclusive : holder.xactShared;
            targetMap.set(txId, (targetMap.get(txId) || 0) + 1);
            let txRec = this.txAdvisoryKeys.get(txId);
            if (!txRec) {
                txRec = { sessionId, keys: new Set() };
                this.txAdvisoryKeys.set(txId, txRec);
            }
            txRec.keys.add(key);
        } else {
            if (mode === 'EXCLUSIVE') {
                holder.sessionExclusive += 1;
            } else {
                holder.sessionShared += 1;
            }
            let sessSet = this.sessionAdvisoryKeys.get(sessionId);
            if (!sessSet) {
                sessSet = new Set();
                this.sessionAdvisoryKeys.set(sessionId, sessSet);
            }
            sessSet.add(key);
        }
    }

    /**
     * Checks whether `mode` conflicts with any advisory lock holder other than `sessionId`.
     * @private
     */
    _advisoryConflictsWithOtherHolders(entry, sessionId, mode) {
        for (const [otherSessId, holder] of entry.holders.entries()) {
            if (otherSessId === sessionId) {
                continue;
            }
            const otherExcl = holder.sessionExclusive > 0 || holder.xactExclusive.size > 0;
            const otherShared = holder.sessionShared > 0 || holder.xactShared.size > 0;
            if (mode === 'EXCLUSIVE' && (otherExcl || otherShared)) {
                return true;
            }
            if (mode === 'SHARE' && otherExcl) {
                return true;
            }
        }
        return false;
    }

    /**
     * Checks whether a non-holder advisory request can be granted without waiting.
     * @private
     */
    _canGrantAdvisoryImmediately(entry, sessionId, mode) {
        if (this._advisoryConflictsWithOtherHolders(entry, sessionId, mode)) {
            return false;
        }
        for (const waiter of entry.waitQueue) {
            if (waiter.sessionId === sessionId) {
                continue;
            }
            if (!isCompatible(waiter.mode, mode)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Computes blocking session IDs for a queued advisory waiter at `position`.
     * @private
     */
    _computeAdvisoryBlockersForPosition(entry, sessionId, mode, isUpgrade, position) {
        const blockers = new Set();
        for (const [otherSessId, holder] of entry.holders.entries()) {
            if (otherSessId === sessionId) continue;
            const otherExcl = holder.sessionExclusive > 0 || holder.xactExclusive.size > 0;
            const otherShared = holder.sessionShared > 0 || holder.xactShared.size > 0;
            if (isUpgrade || (mode === 'EXCLUSIVE' && (otherExcl || otherShared)) || (mode === 'SHARE' && otherExcl)) {
                blockers.add(otherSessId);
            }
        }
        for (let i = 0; i < position && i < entry.waitQueue.length; i++) {
            const ahead = entry.waitQueue[i];
            if (ahead.sessionId === sessionId) continue;
            if (!isCompatible(ahead.mode, mode)) {
                blockers.add(ahead.sessionId);
            }
        }
        return blockers;
    }

    /**
     * Recomputes wait-for blocker sets on all queued advisory waiters for `entry`.
     * @private
     */
    _recomputeAdvisoryBlockers(entry) {
        for (let i = 0; i < entry.waitQueue.length; i++) {
            const waiter = entry.waitQueue[i];
            waiter.blockers = this._computeAdvisoryBlockersForPosition(
                entry, waiter.sessionId, waiter.mode, waiter.isUpgrade, i
            );
        }
    }

    /**
     * Detects whether adding advisory wait edges `sessionId -> candidateBlockers` forms a cycle.
     * @private
     */
    _wouldCauseAdvisoryDeadlock(sessionId, candidateBlockers) {
        if (candidateBlockers.size === 0) return false;
        const visited = new Set();
        const stack = [...candidateBlockers];
        while (stack.length > 0) {
            const current = stack.pop();
            if (current === sessionId) return true;
            if (visited.has(current)) continue;
            visited.add(current);
            const waiterSet = this.advisoryWaiters.get(current);
            if (!waiterSet) continue;
            for (const { waiter } of waiterSet) {
                for (const nextBlocker of waiter.blockers) {
                    if (nextBlocker === sessionId) return true;
                    if (!visited.has(nextBlocker)) stack.push(nextBlocker);
                }
            }
        }
        return false;
    }

    /**
     * Removes an advisory waiter tracking reference from `this.advisoryWaiters`.
     * @private
     */
    _removeAdvisoryWaiterByObject(sessionId, waiter) {
        const set = this.advisoryWaiters.get(sessionId);
        if (!set) return;
        for (const ref of set) {
            if (ref.waiter === waiter) {
                set.delete(ref);
                break;
            }
        }
        if (set.size === 0) {
            this.advisoryWaiters.delete(sessionId);
        }
    }

    /**
     * Enqueues a blocking advisory lock waiter honoring `lock_timeout` and `AbortSignal`.
     * @private
     */
    _enqueueAdvisoryWaiter(entry, key, sessionId, pid, txId, mode, isXact, isUpgrade, insertIdx, timeoutMs, signal) {
        return new Promise((resolve, reject) => {
            const waiter = {
                sessionId,
                pid,
                txId,
                mode,
                isXact,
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
            let sessWaiters = this.advisoryWaiters.get(sessionId);
            if (!sessWaiters) {
                sessWaiters = new Set();
                this.advisoryWaiters.set(sessionId, sessWaiters);
            }
            sessWaiters.add(waiterRef);
            this._recomputeAdvisoryBlockers(entry);

            const removeFromQueue = () => {
                const idx = entry.waitQueue.indexOf(waiter);
                if (idx !== -1) {
                    entry.waitQueue.splice(idx, 1);
                }
                this._removeAdvisoryWaiterByObject(sessionId, waiter);
                this._promoteAdvisoryWaiters(key);
            };

            if (timeoutMs > 0) {
                waiter.timer = this.env.clock.setTimeout(() => {
                    if (waiter.settled) return;
                    waiter.settled = true;
                    this._clearWaiterHandles(waiter);
                    removeFromQueue();
                    reject(new ValidationError('canceling statement due to lock timeout', '55P03'));
                }, timeoutMs);
                waiter.timer.unref?.();
            }

            if (signal) {
                waiter.onAbort = () => {
                    if (waiter.settled) return;
                    waiter.settled = true;
                    this._clearWaiterHandles(waiter);
                    removeFromQueue();
                    reject(
                        (signal.reason && signal.reason.sqlState)
                            ? signal.reason
                            : new ValidationError('canceling statement due to user request', '57014')
                    );
                };
                signal.addEventListener('abort', waiter.onAbort, { once: true });
            }
        });
    }

    /**
     * Promotes eligible queued advisory lock waiters in FIFO order.
     * @private
     */
    _promoteAdvisoryWaiters(key) {
        const entry = this.advisoryLocks.get(key);
        if (!entry) return;

        while (entry.waitQueue.length > 0) {
            const front = entry.waitQueue[0];
            if (this._advisoryConflictsWithOtherHolders(entry, front.sessionId, front.mode)) {
                break;
            }
            entry.waitQueue.shift();
            this._removeAdvisoryWaiterByObject(front.sessionId, front);
            this._clearWaiterHandles(front);
            this._grantAdvisoryLock(entry, key, front.sessionId, front.pid, front.txId, front.mode, front.isXact);
            front.settled = true;
            front.resolve(true);
        }

        if (entry.holders.size === 0 && entry.waitQueue.length === 0) {
            this.advisoryLocks.delete(key);
        } else {
            this._recomputeAdvisoryBlockers(entry);
        }
    }

    /**
     * Captures a consistent snapshot of all held and waiting row, table, and advisory locks for `pg_locks`.
     * @returns {Array<Object>}
     */
    getLocksSnapshot() {
        const snapshot = [];
        const formatRowMode = (mode) => (mode === 'EXCLUSIVE' ? 'ExclusiveLock' : 'ShareLock');
        const formatTableMode = (mode) => TABLE_LOCK_PG_NAMES[mode] || mode;

        for (const [key, entry] of this.locks.entries()) {
            if (entry.isTableLock) {
                const parsed = this._parseTableLockKey(key);
                for (const [txId, modeSet] of entry.holders.entries()) {
                    for (const mode of modeSet) {
                        snapshot.push({
                            locktype: 'relation',
                            key,
                            ...parsed,
                            transactionid: txId,
                            mode: formatTableMode(mode),
                            granted: true
                        });
                    }
                }
                for (const waiter of entry.waitQueue) {
                    snapshot.push({
                        locktype: 'relation',
                        key,
                        ...parsed,
                        transactionid: waiter.txId,
                        mode: formatTableMode(waiter.mode),
                        granted: false
                    });
                }
                continue;
            }

            const parsed = this._parseRowLockKey(key);
            for (const [txId, mode] of entry.holders.entries()) {
                snapshot.push({
                    locktype: 'tuple',
                    key,
                    ...parsed,
                    transactionid: txId,
                    mode: formatRowMode(mode),
                    granted: true
                });
            }
            for (const waiter of entry.waitQueue) {
                snapshot.push({
                    locktype: 'tuple',
                    key,
                    ...parsed,
                    transactionid: waiter.txId,
                    mode: formatRowMode(waiter.mode),
                    granted: false
                });
            }
        }

        for (const [key, entry] of this.advisoryLocks.entries()) {
            for (const holder of entry.holders.values()) {
                if (holder.sessionShared > 0) {
                    snapshot.push({
                        locktype: 'advisory',
                        key,
                        schemaName: null,
                        tableName: null,
                        encodedPk: null,
                        classid: entry.classid,
                        objid: entry.objid,
                        objsubid: entry.objsubid,
                        transactionid: null,
                        pid: holder.pid ?? null,
                        mode: 'ShareLock',
                        granted: true
                    });
                }
                if (holder.sessionExclusive > 0) {
                    snapshot.push({
                        locktype: 'advisory',
                        key,
                        schemaName: null,
                        tableName: null,
                        encodedPk: null,
                        classid: entry.classid,
                        objid: entry.objid,
                        objsubid: entry.objsubid,
                        transactionid: null,
                        pid: holder.pid ?? null,
                        mode: 'ExclusiveLock',
                        granted: true
                    });
                }
                for (const txId of holder.xactShared.keys()) {
                    snapshot.push({
                        locktype: 'advisory',
                        key,
                        schemaName: null,
                        tableName: null,
                        encodedPk: null,
                        classid: entry.classid,
                        objid: entry.objid,
                        objsubid: entry.objsubid,
                        transactionid: txId,
                        pid: holder.pid ?? null,
                        mode: 'ShareLock',
                        granted: true
                    });
                }
                for (const txId of holder.xactExclusive.keys()) {
                    snapshot.push({
                        locktype: 'advisory',
                        key,
                        schemaName: null,
                        tableName: null,
                        encodedPk: null,
                        classid: entry.classid,
                        objid: entry.objid,
                        objsubid: entry.objsubid,
                        transactionid: txId,
                        pid: holder.pid ?? null,
                        mode: 'ExclusiveLock',
                        granted: true
                    });
                }
            }
            for (const waiter of entry.waitQueue) {
                snapshot.push({
                    locktype: 'advisory',
                    key,
                    schemaName: null,
                    tableName: null,
                    encodedPk: null,
                    classid: entry.classid,
                    objid: entry.objid,
                    objsubid: entry.objsubid,
                    transactionid: waiter.txId,
                    pid: waiter.pid ?? null,
                    mode: formatRowMode(waiter.mode),
                    granted: false
                });
            }
        }
        return snapshot;
    }
}
