import path from 'path';
import { crc32, CorruptionError } from '../storage/lsm/FormatVersion.js';
import { fsyncDirectory } from '../storage/lsm/VersionSet.js';
import Mutex from '../utils/Mutex.js';
import { defaultRealEnv } from '../utils/env/index.js';

export const TX_EPOCH_FILENAME = 'TX_EPOCH';
export const DEFAULT_EPOCH_BLOCK_SIZE = 1000;

/**
 * Per-database MVCC transaction, commit timestamp, and snapshot coordinator.
 *
 * Commit timestamps are monotonically allocated via epoch pre-allocation persisted in `TX_EPOCH`
 * (advancing and fsyncing a durable ceiling in blocks of `epochBlockSize`), eliminating per-commit
 * fsync overhead while guaranteeing timestamps strictly increase across crashes and restarts.
 */
export class TransactionManager {
    /**
     * @param {string} dataDir - Database storage directory
     * @param {Object} [options]
     * @param {number} [options.epochBlockSize=1000] - Number of commit timestamps pre-allocated per durable epoch advance
     * @param {import('../utils/env/RealEnv.js').RealEnv|import('../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(dataDir, options = {}) {
        this.dataDir = dataDir;
        this.env = options.env || defaultRealEnv;
        this.epochPath = path.join(dataDir, TX_EPOCH_FILENAME);
        this.epochBlockSize = options.epochBlockSize ?? DEFAULT_EPOCH_BLOCK_SIZE;
        this.lastCommittedTs = 0;
        this.lastAllocatedTs = 0;
        this.persistedCeiling = 0;
        this.hadEpochFile = false;
        this._nextTxId = 1;
        this._nextSnapshotId = 1;
        /** @type {Map<number, { id: number, readTs: number }>} */
        this.activeSnapshots = new Map();
        /** @type {Array<{ ts: number, completed: boolean }>} */
        this.pendingCommits = [];
        /** @type {Set<number>} In-flight commit timestamps awaiting WAL/replication durability */
        this.pendingIncompleteTs = new Set();
        /** @type {Set<number>} Commit timestamps whose durability failed after memtable staging */
        this.abortedCommitTs = new Set();
        /** @type {Set<number>} Aborted commit timestamps that may still reside in WAL or SSTables */
        this.unreclaimedAbortedTs = new Set();
        /** @type {Set<number>} Aborted commit timestamps that may have flushed to an SSTable */
        this.sstableAbortedTs = new Set();
        this._persistMutex = new Mutex();
        this._opened = false;
        this.closed = false;
    }

    /**
     * Open and load the durable timestamp epoch from `TX_EPOCH` if present.
     * Advancing `lastCommittedTs` to `persistedCeiling` ensures post-restart timestamps
     * never collide with or sort behind pre-crash commits.
     */
    async open() {
        await this.env.fs.mkdir(this.dataDir, { recursive: true });
        this.closed = false;

        // Clean up any partial temp file left behind by an interrupted epoch advance
        await this.env.fs.unlink(`${this.epochPath}.tmp`).catch(() => {});

        let ceiling = 0;
        this.hadEpochFile = false;
        this.pendingIncompleteTs.clear();
        this.abortedCommitTs.clear();
        this.unreclaimedAbortedTs.clear();
        this.sstableAbortedTs.clear();

        try {
            const raw = await this.env.fs.readFile(this.epochPath, 'utf8');
            if (!raw.trim()) {
                throw new CorruptionError(this.epochPath, 0, null, null, 'tx_epoch', `Empty ${TX_EPOCH_FILENAME} file`);
            }
            let parsed;
            try {
                parsed = JSON.parse(raw.trim());
            } catch (parseErr) {
                throw new CorruptionError(this.epochPath, 0, null, null, 'tx_epoch', `Invalid JSON in ${TX_EPOCH_FILENAME}: ${parseErr.message}`);
            }
            if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
                throw new CorruptionError(this.epochPath, 0, null, null, 'tx_epoch', `Invalid ${TX_EPOCH_FILENAME} payload`);
            }
            if (!Number.isSafeInteger(parsed.ceiling) || parsed.ceiling < 0) {
                throw new CorruptionError(this.epochPath, 0, null, null, 'tx_epoch', `Invalid ceiling in ${TX_EPOCH_FILENAME}`);
            }
            if (parsed.abortedCommitTs !== undefined) {
                if (
                    !Array.isArray(parsed.abortedCommitTs) ||
                    parsed.abortedCommitTs.some((ts) => !Number.isSafeInteger(ts) || ts <= 0)
                ) {
                    throw new CorruptionError(this.epochPath, 0, null, null, 'tx_epoch', `Invalid abortedCommitTs in ${TX_EPOCH_FILENAME}`);
                }
            }
            if (parsed.crc32 !== undefined) {
                const canonicalState = parsed.abortedCommitTs !== undefined
                    ? { ceiling: parsed.ceiling, abortedCommitTs: parsed.abortedCommitTs }
                    : { ceiling: parsed.ceiling };
                const expectedCrc = crc32(Buffer.from(JSON.stringify(canonicalState), 'utf8'));
                if (!Number.isSafeInteger(parsed.crc32) || parsed.crc32 !== expectedCrc) {
                    throw new CorruptionError(
                        this.epochPath,
                        0,
                        Number.isSafeInteger(parsed.crc32) ? parsed.crc32 : null,
                        expectedCrc,
                        'tx_epoch',
                        `${TX_EPOCH_FILENAME} CRC32 mismatch`
                    );
                }
            }

            ceiling = parsed.ceiling;
            this.hadEpochFile = true;
            if (Array.isArray(parsed.abortedCommitTs)) {
                for (const ts of parsed.abortedCommitTs) {
                    this.abortedCommitTs.add(ts);
                    this.unreclaimedAbortedTs.add(ts);
                    this.sstableAbortedTs.add(ts);
                }
            }
        } catch (err) {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        }

        this.persistedCeiling = ceiling;
        this.lastCommittedTs = ceiling;
        this.lastAllocatedTs = ceiling;
        this._nextTxId = ceiling + 1;
        this._opened = true;
    }

    /**
     * Observe a versioned timestamp replayed from WAL or SSTables during crash recovery
     * so `lastCommittedTs` is guaranteed to be at least as high as any recovered record.
     * @param {number} ts - Replayed commit timestamp
     */
    observeReplayedTs(ts) {
        if (!Number.isSafeInteger(ts) || ts <= 0) {
            return;
        }
        if (ts > this.lastCommittedTs) {
            this.lastCommittedTs = ts;
        }
        if (ts > this.lastAllocatedTs) {
            this.lastAllocatedTs = ts;
        }
        if (this._nextTxId <= this.lastCommittedTs) {
            this._nextTxId = this.lastCommittedTs + 1;
        }
    }

    /**
     * Persist an updated epoch ceiling after recovery if replayed timestamps exceeded `persistedCeiling`.
     */
    async finalizeRecovery() {
        if (this.lastCommittedTs > this.persistedCeiling) {
            const newCeiling = Math.ceil(this.lastCommittedTs / this.epochBlockSize) * this.epochBlockSize;
            await this._persistCeiling(newCeiling);
        }
    }

    /**
     * Begin a new explicit transaction block.
     * The snapshot stays `null` initially so `SET TRANSACTION ISOLATION LEVEL` can take effect
     * before the first query or DML statement acquires a snapshot.
     * @param {string} [isolationLevel='read committed'] - Normalized SQL isolation level
     * @returns {Object} Transaction descriptor stored on the client session
     */
    beginTransaction(isolationLevel = 'read committed') {
        const txId = this._nextTxId++;
        return {
            txId,
            isolationLevel,
            snapshot: null,
            writeOverlay: new Map(),
            hasExecutedStatement: false,
            preTxGucs: null,
            localGucs: new Map(),
            deferredConstraints: new Map(),
            deferredAll: null,
            savepoints: [],
            failed: false,
            committed: false,
            ssiRegistered: false,
            txManager: this,
            lockManager: null,
            ssiManager: null
        };
    }

    /**
     * Allocate a unique transaction identifier for an autocommit DML or locking SELECT
     * statement so it participates cleanly in `LockManager` without creating an explicit
     * transaction block.
     * @returns {number}
     */
    allocateEphemeralTxId() {
        return this._nextTxId++;
    }

    /**
     * Acquire a registered MVCC snapshot pinned at the current `lastCommittedTs`.
     * Active snapshots prevent compaction GC from reclaiming versions still visible to them.
     * @returns {{ id: number, readTs: number }}
     */
    acquireSnapshot() {
        const snapshot = {
            id: this._nextSnapshotId++,
            readTs: this.lastCommittedTs
        };
        this.activeSnapshots.set(snapshot.id, snapshot);
        return snapshot;
    }

    /**
     * Release a previously acquired snapshot so compaction can reclaim older versions.
     * Safe to call multiple times or with null/undefined.
     * @param {{ id: number, readTs: number }|null|undefined} snapshot
     */
    releaseSnapshot(snapshot) {
        if (!snapshot) {
            return;
        }
        this.activeSnapshots.delete(snapshot.id);
    }

    /**
     * Allocate the next monotonic commit timestamp. Must be invoked while holding `commitMutex`.
     * Advances and fsyncs `TX_EPOCH` in blocks whenever allocation crosses `persistedCeiling`.
     * Does NOT publish the timestamp to concurrent readers until `publishCommitTs()` is called.
     * @returns {Promise<number>}
     */
    async allocateCommitTs() {
        const nextTs = Math.max(this.lastCommittedTs, this.lastAllocatedTs) + 1;
        if (nextTs > this.persistedCeiling) {
            const newCeiling = Math.ceil(nextTs / this.epochBlockSize) * this.epochBlockSize;
            await this._persistCeiling(newCeiling);
        }
        this.lastAllocatedTs = nextTs;
        return nextTs;
    }

    /**
     * Registers an in-flight commit timestamp whose WAL fsync has not yet completed
     * so `lastCommittedTs` advances monotonically in commit order without holes.
     * @param {number} commitTs - Timestamp returned by `allocateCommitTs()`
     */
    registerPendingCommit(commitTs) {
        this.pendingCommits.push({ ts: commitTs, completed: false });
        this.pendingIncompleteTs.add(commitTs);
    }

    /**
     * Check whether a commit timestamp aborted during durability or replication and must stay invisible.
     * @param {number} txId - MVCC commit timestamp
     * @returns {boolean}
     */
    isCommitAborted(txId) {
        return this.abortedCommitTs.has(txId);
    }

    /**
     * Check whether a commit timestamp is either still awaiting durability or aborted,
     * so internal latest-version (`readTs = Infinity`) checks never observe uncommitted data.
     * @param {number} txId - MVCC commit timestamp
     * @returns {boolean}
     */
    isCommitInvisible(txId) {
        return this.abortedCommitTs.has(txId) || this.pendingIncompleteTs.has(txId);
    }

    /**
     * Return a snapshot array of aborted commit timestamps so compaction can purge lingering entries.
     * @returns {number[]}
     */
    getAbortedCommitTs() {
        return [...this.abortedCommitTs];
    }

    /**
     * Record a commit timestamp as aborted after staged memtable writes failed durability.
     * @param {number} commitTs - Aborted MVCC commit timestamp
     * @param {Object} [options={}]
     * @param {boolean} [options.unreclaimed=false] - True when entries may still reside in WAL or SSTables
     * @param {boolean} [options.inSstable=false] - True when a concurrent flush may have written entries to an SSTable
     */
    markCommitAborted(commitTs, options = {}) {
        if (!Number.isSafeInteger(commitTs) || commitTs <= 0) {
            return;
        }
        this.abortedCommitTs.add(commitTs);
        if (options.unreclaimed) {
            this.unreclaimedAbortedTs.add(commitTs);
        }
        if (options.inSstable) {
            this.sstableAbortedTs.add(commitTs);
            this.unreclaimedAbortedTs.add(commitTs);
        }
    }

    /**
     * Record that an in-flight commit timestamp could not be fully removed from memtables
     * during rollback (e.g., an SSTable flush had already begun) and must remain protected
     * until SSTable compaction purges it.
     * @param {number} commitTs - Commit timestamp
     */
    markAbortedInSstable(commitTs) {
        if (!Number.isSafeInteger(commitTs) || commitTs <= 0) {
            return;
        }
        this.sstableAbortedTs.add(commitTs);
        this.unreclaimedAbortedTs.add(commitTs);
    }

    /**
     * Durably persist `abortedCommitTs` into `TX_EPOCH` so failed sync-replication or WAL commits
     * remain invisible even if local WAL replay runs after a crash before checkpoint.
     * @returns {Promise<void>}
     */
    async persistAbortedCommits() {
        if (!this._opened || this.closed) {
            return;
        }
        await this._persistCeiling(this.persistedCeiling);
    }

    /**
     * Clear WAL-only unreclaimed markers for aborted timestamps that existed before a
     * completed checkpoint truncated the WAL and flushed all memtables.
     * @param {number[]} abortedBeforeCheckpoint - Snapshot of aborted timestamps taken before checkpoint
     * @returns {number} Number of aborted timestamps pruned from memory
     */
    reclaimWalAbortedCommits(abortedBeforeCheckpoint) {
        if (!Array.isArray(abortedBeforeCheckpoint) || abortedBeforeCheckpoint.length === 0) {
            return 0;
        }
        for (const ts of abortedBeforeCheckpoint) {
            if (!this.sstableAbortedTs.has(ts)) {
                this.unreclaimedAbortedTs.delete(ts);
            }
        }
        return this.pruneAbortedCommits();
    }

    /**
     * Prune aborted commit timestamps strictly below `safeGcTs` once no WAL or SSTable
     * references remain.
     * @param {number} [safeGcTs=this.getSafeGcTs()] - Safe garbage-collection timestamp watermark
     * @param {Object} [options={}]
     * @param {boolean} [options.clearUnreclaimed=false] - True after checkpoint and full major compaction
     * @returns {number} Number of pruned entries
     */
    pruneAbortedCommits(safeGcTs = this.getSafeGcTs(), options = {}) {
        if (options.clearUnreclaimed) {
            this.unreclaimedAbortedTs.clear();
            this.sstableAbortedTs.clear();
        }
        let pruned = 0;
        for (const ts of this.abortedCommitTs) {
            if (ts < safeGcTs && !this.unreclaimedAbortedTs.has(ts)) {
                this.abortedCommitTs.delete(ts);
                pruned += 1;
            }
        }
        return pruned;
    }

    /**
     * Removes a failed/aborted in-flight commit timestamp from the ordered commit queue,
     * marks it aborted so any lingering staged versions remain invisible, and advances
     * the committed watermark over any already-durable followers behind it.
     * @param {number} commitTs - Timestamp previously registered via `registerPendingCommit()`
     * @param {Object} [options={}]
     * @param {boolean} [options.unreclaimed=true] - Keep persisted until checkpoint/compaction reclaims disk copies
     * @param {boolean} [options.inSstable=false] - True if entries may have flushed to an SSTable
     */
    abortPendingCommit(commitTs, options = {}) {
        this.pendingIncompleteTs.delete(commitTs);
        this.markCommitAborted(commitTs, {
            unreclaimed: options.unreclaimed ?? true,
            inSstable: options.inSstable ?? false
        });
        const idx = this.pendingCommits.findIndex((entry) => entry.ts === commitTs);
        if (idx !== -1) {
            this.pendingCommits.splice(idx, 1);
        }
        while (this.pendingCommits.length > 0 && this.pendingCommits[0].completed) {
            const head = this.pendingCommits.shift();
            if (head.ts > this.lastCommittedTs) {
                this.lastCommittedTs = head.ts;
            }
            if (head.ts > this.lastAllocatedTs) {
                this.lastAllocatedTs = head.ts;
            }
        }
        this.pruneAbortedCommits();
    }

    /**
     * Make a durably applied commit visible to subsequent snapshots.
     * Must be called ONLY after WAL durability completes; when `registerPendingCommit()`
     * was used for concurrent group commit, holds back watermark advancement until all
     * earlier in-flight commits become durable or abort.
     * @param {number} commitTs - Timestamp returned by `allocateCommitTs()`
     */
    publishCommitTs(commitTs) {
        this.pendingIncompleteTs.delete(commitTs);
        if (this.pendingCommits.length === 0) {
            if (commitTs > this.lastCommittedTs) {
                this.lastCommittedTs = commitTs;
            }
            if (commitTs > this.lastAllocatedTs) {
                this.lastAllocatedTs = commitTs;
            }
            return;
        }

        const entry = this.pendingCommits.find((item) => item.ts === commitTs);
        if (entry) {
            entry.completed = true;
        } else if (commitTs > this.lastCommittedTs) {
            // Keep unregistered commits ordered behind earlier in-flight pending commits
            const insertIdx = this.pendingCommits.findIndex((item) => item.ts > commitTs);
            const completedEntry = { ts: commitTs, completed: true };
            if (insertIdx === -1) {
                this.pendingCommits.push(completedEntry);
            } else {
                this.pendingCommits.splice(insertIdx, 0, completedEntry);
            }
        }
        while (this.pendingCommits.length > 0 && this.pendingCommits[0].completed) {
            const head = this.pendingCommits.shift();
            if (head.ts > this.lastCommittedTs) {
                this.lastCommittedTs = head.ts;
            }
            if (head.ts > this.lastAllocatedTs) {
                this.lastAllocatedTs = head.ts;
            }
        }
    }

    /**
     * Compute the highest timestamp at or below which superseded versions and MVCC tombstones
     * are invisible to every active and future snapshot and can be reclaimed by compaction.
     * @returns {number}
     */
    getSafeGcTs() {
        let minTs = this.lastCommittedTs;
        for (const snap of this.activeSnapshots.values()) {
            if (snap.readTs < minTs) {
                minTs = snap.readTs;
            }
        }
        return minTs;
    }

    /**
     * Return the count of currently pinned snapshots.
     * @returns {number}
     */
    getActiveSnapshotCount() {
        return this.activeSnapshots.size;
    }

    /**
     * Atomically persist the durable epoch ceiling and any unreclaimed aborted commit timestamps
     * via temp-file write, fsync, rename, and dir fsync.
     * @param {number} newCeiling
     * @private
     */
    async _persistCeiling(newCeiling) {
        return this._persistMutex.runExclusive(async () => {
            const tmpPath = `${this.epochPath}.tmp`;
            const targetCeiling = Math.max(this.persistedCeiling, newCeiling);
            const persistedAborted = [...this.abortedCommitTs]
                .filter((ts) => this.unreclaimedAbortedTs.has(ts))
                .sort((a, b) => a - b);
            const stateObj = persistedAborted.length > 0
                ? { ceiling: targetCeiling, abortedCommitTs: persistedAborted }
                : { ceiling: targetCeiling };
            const crcValue = crc32(Buffer.from(JSON.stringify(stateObj), 'utf8'));
            const payload = `${JSON.stringify({ ...stateObj, crc32: crcValue })}\n`;
            let handle = null;
            try {
                handle = await this.env.fs.open(tmpPath, 'w');
                await handle.writeFile(payload, 'utf8');
                await handle.sync();
                await handle.close();
                handle = null;

                await this.env.fs.rename(tmpPath, this.epochPath);
                await fsyncDirectory(this.dataDir, this.env);
                this.persistedCeiling = targetCeiling;
            } catch (err) {
                if (handle) {
                    await handle.close().catch(() => {});
                }
                await this.env.fs.unlink(tmpPath).catch(() => {});
                throw err;
            }
        });
    }

    /**
     * Release all tracked snapshot state on database shutdown.
     */
    close() {
        this.activeSnapshots.clear();
        this.closed = true;
    }
}
