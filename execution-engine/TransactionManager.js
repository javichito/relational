import fs from 'node:fs/promises';
import path from 'path';
import { fsyncDirectory } from '../storage/lsm/VersionSet.js';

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
     */
    constructor(dataDir, options = {}) {
        this.dataDir = dataDir;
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
        this.closed = false;
    }

    /**
     * Open and load the durable timestamp epoch from `TX_EPOCH` if present.
     * Advancing `lastCommittedTs` to `persistedCeiling` ensures post-restart timestamps
     * never collide with or sort behind pre-crash commits.
     */
    async open() {
        await fs.mkdir(this.dataDir, { recursive: true });
        this.closed = false;

        // Clean up any partial temp file left behind by an interrupted epoch advance
        await fs.unlink(`${this.epochPath}.tmp`).catch(() => {});

        let ceiling = 0;
        this.hadEpochFile = false;

        try {
            const raw = await fs.readFile(this.epochPath, 'utf8');
            if (raw.trim()) {
                const parsed = JSON.parse(raw.trim());
                if (Number.isSafeInteger(parsed.ceiling) && parsed.ceiling >= 0) {
                    ceiling = parsed.ceiling;
                    this.hadEpochFile = true;
                }
            }
        } catch (err) {
            if (err.code !== 'ENOENT') {
                console.error(`TransactionManager: ignoring unreadable ${TX_EPOCH_FILENAME}:`, err.message);
            }
        }

        this.persistedCeiling = ceiling;
        this.lastCommittedTs = ceiling;
        this.lastAllocatedTs = ceiling;
        this._nextTxId = ceiling + 1;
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
    }

    /**
     * Removes a failed/aborted in-flight commit timestamp from the ordered commit queue
     * and advances the committed watermark over any already-durable followers behind it.
     * @param {number} commitTs - Timestamp previously registered via `registerPendingCommit()`
     */
    abortPendingCommit(commitTs) {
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
    }

    /**
     * Make a durably applied commit visible to subsequent snapshots.
     * Must be called ONLY after WAL durability completes; when `registerPendingCommit()`
     * was used for concurrent group commit, holds back watermark advancement until all
     * earlier in-flight commits become durable or abort.
     * @param {number} commitTs - Timestamp returned by `allocateCommitTs()`
     */
    publishCommitTs(commitTs) {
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
     * Atomically persist a new durable epoch ceiling via temp-file write, fsync, rename, and dir fsync.
     * @param {number} newCeiling
     * @private
     */
    async _persistCeiling(newCeiling) {
        const tmpPath = `${this.epochPath}.tmp`;
        const payload = `${JSON.stringify({ ceiling: newCeiling })}\n`;
        let handle = null;
        try {
            handle = await fs.open(tmpPath, 'w');
            await handle.writeFile(payload, 'utf8');
            await handle.sync();
            await handle.close();
            handle = null;

            await fs.rename(tmpPath, this.epochPath);
            await fsyncDirectory(this.dataDir);
            this.persistedCeiling = newCeiling;
        } catch (err) {
            if (handle) {
                await handle.close().catch(() => {});
            }
            await fs.unlink(tmpPath).catch(() => {});
            throw err;
        }
    }

    /**
     * Release all tracked snapshot state on database shutdown.
     */
    close() {
        this.activeSnapshots.clear();
        this.closed = true;
    }
}
