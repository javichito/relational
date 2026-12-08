import path from 'path';
import { Wal } from './Wal.js';
import { decodeVersionedKey } from './mvccUtils.js';
import Mutex from '../../utils/Mutex.js';
import { defaultRealEnv } from '../../utils/env/index.js';

export const UNIFIED_WAL_FILENAME = 'unified.log';

/**
 * UnifiedWal coordinates atomic writes, crash recovery, and coordinated checkpoints
 * across multiple LSM trees (primary data + secondary indexes) using a dedicated
 * `unified.log` file isolated from standalone LSM `memtable.log` files.
 *
 * State Machine: CLOSED → RECOVERING → OPEN → CLOSING → CLOSED
 */
export class UnifiedWal {
    /** @type {'CLOSED' | 'RECOVERING' | 'OPEN' | 'CLOSING'} */
    #state = 'CLOSED';

    /**
     * @param {string} dataDir - Root data directory for this database
     * @param {Object} [options]
     * @param {((entry: { type: string, key: string, value?: any }) => void)|null} [options.onReplayEntry=null] - Optional hook invoked for each WAL entry replayed during recovery
     * @param {number} [options.maxWalSizeBytes=0] - WAL byte threshold triggering automatic background checkpoints (`0` disables)
     * @param {number} [options.checkpointIntervalMs=0] - Periodic background checkpoint interval in ms (`0` disables)
     * @param {((abortedBeforeCheckpoint: number[]) => Promise<void>)|null} [options.onAfterCheckpoint=null] - Optional callback invoked after a successful checkpoint truncation
     * @param {import('./WalArchive.js').WalArchive|null} [options.walArchive=null] - Optional WAL archiver run before WAL truncation
     * @param {((txId: number) => boolean)|null} [options.isCommitAborted=null] - Predicate identifying aborted MVCC commits to skip on WAL replay
     * @param {(() => number[])|null} [options.getAbortedCommitTs=null] - Provider returning currently aborted MVCC commit timestamps
     * @param {((txIds: Set<number>) => void)|null} [options.onStagedRollbackIncomplete=null] - Callback invoked when staged memtable rollback could not purge all entries (e.g., flush already started)
     * @param {(() => Promise<Buffer|null>)|null} [options.getCatalogManifestBytes=null] - Optional catalog MANIFEST reader for segment snapshots
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(dataDir, options = {}) {
        this.dataDir = dataDir;
        this.env = options.env || defaultRealEnv;
        const walGroupCommit = options.walGroupCommit || {};
        this.wal = new Wal(dataDir, UNIFIED_WAL_FILENAME, {
            groupCommitDelayMs: walGroupCommit.delayMs ?? 0,
            groupCommitMaxBatchSize: walGroupCommit.maxBatchSize ?? 64,
            env: this.env
        });
        /** @type {Map<string, import('./LSMTree.js').LSMTree>} */
        this.lsmRegistry = new Map();
        this._writeMutex = new Mutex();
        this._checkpointMutex = new Mutex();
        this._writeSeq = 0;
        /** @type {Map<number, number>} Maps committed MVCC txId -> wall-clock commit ms since last checkpoint */
        this._txCommitTimes = new Map();
        /** @type {import('./WalArchive.js').WalArchive|null} */
        this.walArchive = options.walArchive || null;
        /** @type {(() => Promise<Buffer|null>)|null} */
        this.getCatalogManifestBytes = typeof options.getCatalogManifestBytes === 'function'
            ? options.getCatalogManifestBytes
            : null;
        /** @type {((entry: { type: string, key: string, value?: any }) => void)|null} */
        this.onReplayEntry = typeof options.onReplayEntry === 'function' ? options.onReplayEntry : null;
        /** @type {((txId: number) => boolean)|null} */
        this.isCommitAborted = typeof options.isCommitAborted === 'function' ? options.isCommitAborted : null;
        /** @type {(() => number[])|null} */
        this.getAbortedCommitTs = typeof options.getAbortedCommitTs === 'function' ? options.getAbortedCommitTs : null;
        /** @type {((txIds: Set<number>) => void)|null} */
        this.onStagedRollbackIncomplete = typeof options.onStagedRollbackIncomplete === 'function'
            ? options.onStagedRollbackIncomplete
            : null;
        this.maxWalSizeBytes = options.maxWalSizeBytes ?? 0;
        this.checkpointIntervalMs = options.checkpointIntervalMs ?? 0;
        this.archiveTimeoutMs = options.archiveTimeoutMs ?? 0;
        this.checkpointBackoffBaseMs = options.checkpointBackoffBaseMs ?? 1000;
        this.checkpointBackoffMaxMs = options.checkpointBackoffMaxMs ?? 60_000;
        /** @type {((lsmName: string) => boolean)|null} */
        this.isDroppedLsm = typeof options.isDroppedLsm === 'function' ? options.isDroppedLsm : null;
        /** @type {((abortedBeforeCheckpoint: number[]) => Promise<void>)|null} */
        this.onAfterCheckpoint = typeof options.onAfterCheckpoint === 'function' ? options.onAfterCheckpoint : null;
        this._checkpointTimer = null;
        this._archiveTimer = null;
        this._bgCheckpointRetryTimer = null;
        this._bgCheckpointConsecutiveFailures = 0;
        this._bgCheckpointNextRetryAt = 0;
        this._autoCheckpointPromise = null;
        this._autoCheckpointPending = false;
        this.checkpointCount = 0;
        this.lastCheckpointAt = null;
        this.lastArchiveAt = this.env.clock.now();
        /** @type {((lsmBatches: Map, maxCommitTs: number) => ({ lsn: bigint, flushPromise: Promise<void> }|null))|null} */
        this.onStageBatch = typeof options.onStageBatch === 'function' ? options.onStageBatch : null;
        /** @type {((lsn: bigint, syncCommitMode?: string|null) => Promise<void>)|null} */
        this.onWaitSync = typeof options.onWaitSync === 'function' ? options.onWaitSync : null;
    }

    /**
     * Get current state (for testing/debugging).
     * @returns {'CLOSED' | 'RECOVERING' | 'OPEN' | 'CLOSING'}
     */
    get state() {
        return this.#state;
    }

    /**
     * Open the unified WAL and replay any pending records into registered LSMs.
     * Also smoothly migrates any pre-existing legacy `memtable.log` in `dataDir`
     * if no registered LSM already replayed it.
     * @param {Object} [options={}]
     * @param {boolean} [options.skipReplay=false] - Open WAL handle without replaying records (used after custom PITR replay)
     * @param {number} [options.maxTxId=Infinity] - Optional inclusive MVCC txId cutoff during replay
     * @param {((entry: Object) => void)|null} [options.onSkipEntry=null] - Optional callback for entries skipped beyond `maxTxId`
     */
    async open(options = {}) {
        if (this.#state !== 'CLOSED') {
            throw new Error(`Cannot open UnifiedWal: current state is ${this.#state}`);
        }

        const {
            skipReplay = false,
            maxTxId = Infinity,
            onSkipEntry = null,
            isDroppedLsm = null
        } = options;

        await this.wal.open();
        this.#state = 'RECOVERING';

        try {
            if (!skipReplay) {
                await this._migrateLegacyMemtableLog({ maxTxId, onSkipEntry, isDroppedLsm });
                await this.replay({ maxTxId, onSkipEntry, isDroppedLsm });
            }
            this.#state = 'OPEN';
            this.lastArchiveAt = this.env.clock.now();
            this._startCheckpointTimer();
            this._startArchiveTimer();
        } catch (err) {
            this._stopCheckpointTimer();
            await this.wal.close().catch(() => {});
            this.#state = 'CLOSED';
            throw err;
        }
    }

    _hasUnflushedData() {
        if (this.wal.sizeBytes > 0) {
            return true;
        }
        for (const lsm of this.lsmRegistry.values()) {
            if (!lsm.activeMemtable.isEmpty() || lsm.immutableMemtables.length > 0) {
                return true;
            }
        }
        return false;
    }

    _startCheckpointTimer() {
        this._stopCheckpointTimer();
        if (this.checkpointIntervalMs <= 0 || this.#state !== 'OPEN') {
            return;
        }
        this._checkpointTimer = this.env.clock.setInterval(() => {
            if (this.#state === 'OPEN' && this._hasUnflushedData()) {
                this.triggerBackgroundCheckpoint();
            }
        }, this.checkpointIntervalMs);
        // Unref so idle interval timers never prevent process exit or hang test runners.
        if (typeof this._checkpointTimer?.unref === 'function') {
            this._checkpointTimer.unref();
        }
    }

    _stopCheckpointTimer() {
        if (this._checkpointTimer) {
            this.env.clock.clearInterval(this._checkpointTimer);
            this._checkpointTimer = null;
        }
        if (this._archiveTimer) {
            this.env.clock.clearInterval(this._archiveTimer);
            this._archiveTimer = null;
        }
        if (this._bgCheckpointRetryTimer) {
            this.env.clock.clearTimeout(this._bgCheckpointRetryTimer);
            this._bgCheckpointRetryTimer = null;
        }
    }

    _startArchiveTimer() {
        if (this._archiveTimer) {
            this.env.clock.clearInterval(this._archiveTimer);
            this._archiveTimer = null;
        }
        if (!this.walArchive || this.archiveTimeoutMs <= 0 || this.#state !== 'OPEN') {
            return;
        }
        this._archiveTimer = this.env.clock.setInterval(() => {
            if (
                this.#state === 'OPEN' &&
                this.wal.sizeBytes > 0 &&
                (this.env.clock.now() - this.lastArchiveAt) >= this.archiveTimeoutMs
            ) {
                this.triggerBackgroundCheckpoint();
            }
        }, this.archiveTimeoutMs);
        if (typeof this._archiveTimer?.unref === 'function') {
            this._archiveTimer.unref();
        }
    }

    _resetBgCheckpointBackoff() {
        this._bgCheckpointConsecutiveFailures = 0;
        this._bgCheckpointNextRetryAt = 0;
        if (this._bgCheckpointRetryTimer) {
            this.env.clock.clearTimeout(this._bgCheckpointRetryTimer);
            this._bgCheckpointRetryTimer = null;
        }
    }

    _scheduleBgCheckpointRetry(delayMs) {
        if (this._bgCheckpointRetryTimer) {
            this.env.clock.clearTimeout(this._bgCheckpointRetryTimer);
            this._bgCheckpointRetryTimer = null;
        }
        if (this.#state !== 'OPEN') {
            return;
        }
        this._bgCheckpointRetryTimer = this.env.clock.setTimeout(() => {
            this._bgCheckpointRetryTimer = null;
            if (this.#state === 'OPEN' && this._hasUnflushedData()) {
                this.triggerBackgroundCheckpoint();
            }
        }, delayMs);
        if (typeof this._bgCheckpointRetryTimer?.unref === 'function') {
            this._bgCheckpointRetryTimer.unref();
        }
    }

    /**
     * Trigger a non-blocking background checkpoint if the WAL is open, coalescing
     * overlapping requests so at most one background run executes at a time.
     * Applies exponential backoff on repeated failures (e.g. failing `WAL_ARCHIVE_COMMAND`).
     * @returns {Promise<void>|null}
     */
    triggerBackgroundCheckpoint() {
        if (this.#state !== 'OPEN') {
            return null;
        }
        if (this._autoCheckpointPromise) {
            this._autoCheckpointPending = true;
            return this._autoCheckpointPromise;
        }
        if (this._bgCheckpointConsecutiveFailures > 0 && this.env.clock.now() < this._bgCheckpointNextRetryAt) {
            return null;
        }

        this._autoCheckpointPending = false;
        this._autoCheckpointPromise = (async () => {
            let succeeded = false;
            try {
                await this.checkpointAll();
                succeeded = true;
            } catch (err) {
                if (this.#state === 'OPEN') {
                    this._bgCheckpointConsecutiveFailures += 1;
                    const delayMs = Math.min(
                        this.checkpointBackoffMaxMs,
                        this.checkpointBackoffBaseMs * (2 ** (this._bgCheckpointConsecutiveFailures - 1))
                    );
                    this._bgCheckpointNextRetryAt = this.env.clock.now() + delayMs;
                    this._scheduleBgCheckpointRetry(delayMs);
                    console.error('[UnifiedWal] Background checkpoint error:', err);
                }
            } finally {
                this._autoCheckpointPromise = null;
            }

            if (
                succeeded &&
                this._autoCheckpointPending &&
                this.#state === 'OPEN' &&
                this.maxWalSizeBytes > 0 &&
                this.wal.sizeBytes >= this.maxWalSizeBytes
            ) {
                this._autoCheckpointPending = false;
                return this.triggerBackgroundCheckpoint();
            }
            this._autoCheckpointPending = false;
        })();

        return this._autoCheckpointPromise;
    }

    /**
     * Await any currently running background checkpoint triggered by size or timer thresholds.
     * @returns {Promise<void>}
     */
    async waitForBackgroundCheckpoint() {
        if (this._autoCheckpointPromise) {
            await this._autoCheckpointPromise;
        }
    }

    /**
     * Migrate a pre-existing legacy `memtable.log` in `dataDir` from before WAL isolation.
     * Skips migration when a registered LSM already opened and replayed that exact path.
     * @private
     */
    async _migrateLegacyMemtableLog(replayOptions = {}) {
        const legacyPath = path.join(this.dataDir, 'memtable.log');
        const resolvedLegacyPath = path.resolve(legacyPath);

        for (const lsm of this.lsmRegistry.values()) {
            if (lsm.replayedLocalWalPath === resolvedLegacyPath) {
                return;
            }
        }

        let stat;
        try {
            stat = await this.env.fs.stat(legacyPath);
        } catch (err) {
            if (err.code === 'ENOENT') {
                return;
            }
            throw err;
        }

        if (stat.size === 0) {
            return;
        }

        const legacyWal = new Wal(this.dataDir, 'memtable.log', { env: this.env });
        const replayed = await this._replayWalInstance(legacyWal, replayOptions);
        if (replayed > 0) {
            // Flush migrated entries to SSTables before removing legacy memtable.log so
            // subsequent unified.log replay applies strictly newer mutations on top.
            const targets = [...this.lsmRegistry.entries()];
            await this._flushAllTargets(targets);
            await this.env.fs.unlink(legacyPath).catch((err) => {
                if (err.code !== 'ENOENT') {
                    throw err;
                }
            });
        }
    }

    /**
     * Return the highest archived WAL sequence number recorded by this database, or `0` if none.
     * @returns {number}
     */
    getLastArchivedSeq() {
        return this.walArchive?.lastArchivedSeq ?? 0;
    }

    /**
     * Archive the flushed WAL prefix `[0 .. maxBytes)` before truncation when a `WalArchive` is attached.
     * Invoked outside `_writeMutex` (inside `_checkpointMutex`) so slow `WAL_ARCHIVE_COMMAND`
     * execution never blocks concurrent commits.
     * @param {number} maxBytes - Exact flushed WAL prefix byte length to archive
     * @param {Map<number, number>} txCommitTimesMap - Snapshot of commit timestamps for the prefix
     * @param {Buffer|null} catalogManifestBytes - Snapshot of catalog MANIFEST bytes
     * @returns {Promise<Object|null>}
     * @private
     */
    async _archiveWalPrefix(maxBytes, txCommitTimesMap, catalogManifestBytes) {
        if (!this.walArchive || maxBytes <= 0) {
            return null;
        }

        const txCommitTimes = [...txCommitTimesMap.entries()].sort((a, b) => a[0] - b[0]);
        let minTxId = null;
        let maxTxId = null;
        let minCommitTimeMs = null;
        let maxCommitTimeMs = null;
        if (txCommitTimes.length > 0) {
            minTxId = txCommitTimes[0][0];
            maxTxId = txCommitTimes[txCommitTimes.length - 1][0];
            minCommitTimeMs = Infinity;
            maxCommitTimeMs = -Infinity;
            for (const [, commitMs] of txCommitTimes) {
                if (commitMs < minCommitTimeMs) minCommitTimeMs = commitMs;
                if (commitMs > maxCommitTimeMs) maxCommitTimeMs = commitMs;
            }
        }

        return this.walArchive.archiveWalFile(this.wal.path, {
            maxBytes,
            minTxId,
            maxTxId,
            minCommitTimeMs,
            maxCommitTimeMs,
            txCommitTimes,
            catalogManifestBytes
        });
    }

    /**
     * Flush all registered LSM trees to SSTables, archive the flushed WAL prefix outside
     * `_writeMutex`, and atomically trim only the archived prefix so concurrent writers
     * never stall behind slow `WAL_ARCHIVE_COMMAND` executions.
     */
    async checkpointAll() {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot checkpoint: UnifiedWal state is ${this.#state}`);
        }

        return this._checkpointMutex.runExclusive(async () => {
            if (this.#state !== 'OPEN') {
                return;
            }

            const abortedBeforeCheckpoint = this.getAbortedCommitTs ? this.getAbortedCommitTs() : [];

            // Phase 1: Snapshot write sequence and freeze active memtables under _writeMutex
            // so heavy SSTable disk I/O runs without stalling concurrent readers or writers.
            let seqAtFreeze;
            let targets;
            await this._writeMutex.runExclusive(async () => {
                seqAtFreeze = this._writeSeq;
                targets = [...this.lsmRegistry.entries()];
                for (const [, lsm] of targets) {
                    if (typeof lsm.freezeActiveMemtable === 'function') {
                        lsm.freezeActiveMemtable();
                    }
                }
            });

            // Phase 2: Flush all registered LSMs; any rejection aborts before WAL archiving/trimming.
            await this._flushAllTargets(targets);

            // Phase 3A: Flush delta writes and capture the exact flushed WAL prefix under _writeMutex.
            let archiveBytesLen = 0;
            let txCommitTimesSnapshot = new Map();
            let catalogManifestBytes = null;
            let aborted = false;
            await this._writeMutex.runExclusive(async () => {
                if (this.#state !== 'OPEN') {
                    aborted = true;
                    return;
                }

                if (this._writeSeq !== seqAtFreeze) {
                    const currentTargets = [...this.lsmRegistry.entries()];
                    await this._flushAllTargets(currentTargets);
                }

                await this.wal.flushPending();
                archiveBytesLen = this.wal.sizeBytes;
                txCommitTimesSnapshot = new Map(this._txCommitTimes);
                if (this.walArchive && archiveBytesLen > 0 && this.getCatalogManifestBytes) {
                    catalogManifestBytes = await this.getCatalogManifestBytes();
                }
            });

            if (aborted || this.#state !== 'OPEN') {
                return;
            }

            // Phase 3B: Archive the flushed prefix WITHOUT holding _writeMutex so slow shell commands
            // (e.g. S3 uploads) do not freeze concurrent database writes.
            if (this.walArchive && archiveBytesLen > 0) {
                await this._archiveWalPrefix(archiveBytesLen, txCommitTimesSnapshot, catalogManifestBytes);
            }

            // Phase 3C: Trim only the archived prefix under _writeMutex, keeping any concurrent delta intact.
            let checkpointCompleted = false;
            let walFullyTruncated = false;
            await this._writeMutex.runExclusive(async () => {
                if (this.#state !== 'OPEN') {
                    return;
                }

                await this.wal.trimPrefix(archiveBytesLen);
                walFullyTruncated = this.wal.sizeBytes === 0;
                for (const txId of txCommitTimesSnapshot.keys()) {
                    this._txCommitTimes.delete(txId);
                }
                this.checkpointCount += 1;
                const nowMs = this.env.clock.now();
                this.lastCheckpointAt = nowMs;
                this.lastArchiveAt = nowMs;
                this._resetBgCheckpointBackoff();
                checkpointCompleted = true;
            });

            if (checkpointCompleted && this.onAfterCheckpoint) {
                try {
                    await this.onAfterCheckpoint(abortedBeforeCheckpoint, walFullyTruncated);
                } catch (err) {
                    console.error('[UnifiedWal] Post-checkpoint callback error:', err);
                }
            }
        });
    }

    /**
     * Flush every target LSM and fail if any flush rejects.
     * @param {Array<[string, import('./LSMTree.js').LSMTree]>} targets
     * @private
     */
    async _flushAllTargets(targets) {
        const flushPromises = targets.map(([name, lsm]) =>
            Promise.resolve()
                .then(() => lsm.flush())
                .catch((err) => {
                    console.error(`[UnifiedWal] Error flushing LSM '${name}':`, err);
                    throw err;
                })
        );

        const results = await Promise.allSettled(flushPromises);
        const failures = [];

        for (let i = 0; i < results.length; i++) {
            if (results[i].status === 'rejected') {
                failures.push({ name: targets[i][0], reason: results[i].reason });
            }
        }

        if (failures.length > 0) {
            const summary = failures
                .map(f => `${f.name}: ${f.reason?.message || f.reason}`)
                .join('; ');
            throw new Error(`[UnifiedWal] Refusing to truncate WAL because LSM flush failed: ${summary}`);
        }
    }

    /**
     * Graceful shutdown.
     * Flushes all registered LSM memtables and truncates `unified.log` ONLY when
     * every registered LSM flushes without error.
     */
    async close() {
        if (this.#state === 'CLOSED') {
            return;
        }

        if (this.#state === 'CLOSING') {
            throw new Error('UnifiedWal close already in progress');
        }

        this._stopCheckpointTimer();
        this._autoCheckpointPending = false;
        this.#state = 'CLOSING';
        let flushFailure = null;

        try {
            // Serialize final shutdown flush/truncate behind any in-flight background checkpoint.
            await this._checkpointMutex.runExclusive(async () => {
                const targets = [...this.lsmRegistry.entries()];
                try {
                    await this._flushAllTargets(targets);
                    if (this.walArchive && this.wal.sizeBytes > 0) {
                        await this.wal.flushPending();
                        const catalogManifestBytes = this.getCatalogManifestBytes
                            ? await this.getCatalogManifestBytes()
                            : null;
                        await this._archiveWalPrefix(this.wal.sizeBytes, new Map(this._txCommitTimes), catalogManifestBytes);
                    }
                    await this.wal.truncate();
                    this._txCommitTimes.clear();
                    this.lastArchiveAt = this.env.clock.now();
                } catch (err) {
                    // Keep unified.log intact so the next startup recovers unflushed data
                    flushFailure = err;
                    console.error(err.message);
                }

                await this.wal.close();
                for (const lsm of this.lsmRegistry.values()) {
                    if (lsm && typeof lsm.setExternalWal === 'function') {
                        lsm.setExternalWal(null);
                    }
                }
                this.lsmRegistry.clear();
            });
        } finally {
            this.#state = 'CLOSED';
        }

        if (flushFailure) {
            throw flushFailure;
        }
    }

    /**
     * Register an LSM tree for unified WAL recovery and mark it externally WAL-managed.
     * Must be called BEFORE open() for recovery replay to dispatch entries to this LSM.
     * @param {string} name - Unique name for this LSM (e.g., 'primary', 'idx:public.users_email')
     * @param {import('./LSMTree.js').LSMTree} lsm - The LSM tree instance
     */
    register(name, lsm) {
        if (this.#state === 'OPEN' || this.#state === 'CLOSED') {
            this.lsmRegistry.set(name, lsm);
            if (lsm && typeof lsm.setExternalWal === 'function') {
                lsm.setExternalWal(this);
            }
        } else {
            throw new Error(`Cannot register LSM during ${this.#state} state`);
        }
    }

    /**
     * Unregister an LSM tree and detach its external WAL reference.
     * @param {string} name - Name of the LSM to unregister
     */
    unregister(name) {
        if (this.#state === 'RECOVERING') {
            throw new Error('Cannot unregister LSM during recovery');
        }
        const lsm = this.lsmRegistry.get(name);
        this.lsmRegistry.delete(name);
        if (lsm && typeof lsm.setExternalWal === 'function') {
            lsm.setExternalWal(null);
        }
    }

    /**
     * Wait for LSM write-controller backpressure outside `commitMutex` so write stalls on one
     * LSM tree do not freeze unrelated commits or DDL operations.
     * @param {Iterable<string>|null} [lsmNames=null] - Registered LSM names to check (defaults to all registered LSMs)
     * @returns {Promise<void>}
     */
    async waitForWriteCapacity(lsmNames = null) {
        if (this.#state !== 'OPEN') {
            return;
        }
        const names = lsmNames ? lsmNames : this.lsmRegistry.keys();
        for (const lsmName of names) {
            const lsm = this.lsmRegistry.get(lsmName);
            if (lsm && typeof lsm.waitForWriteCapacity === 'function') {
                // eslint-disable-next-line no-await-in-loop
                await lsm.waitForWriteCapacity();
            }
        }
    }

    /**
     * Stages an atomic multi-LSM batch into the WAL group-commit queue and applies
     * entries to memtables under `_writeMutex` WITHOUT awaiting `fsync()`, returning a
     * `durabilityPromise` that resolves once the coalesced batch is synced to disk.
     *
     * Callers MUST keep row locks held and delay publishing commit visibility until
     * `durabilityPromise` resolves.
     *
     * @param {Map<string, Array<{type: 'put'|'del', key: string, value?: any}>>} lsmBatches
     * @param {Object} [options={}]
     * @param {boolean} [options.skipReplication=false] - Skip recording into primary replication stream (used on standby replay)
     * @param {string|null} [options.syncCommitMode=null] - Per-statement `synchronous_commit` level override
     * @param {boolean} [options.skipBackpressureWait=false] - Skip LSM backpressure wait when caller already waited outside `commitMutex`
     * @returns {Promise<{ durabilityPromise: Promise<void>, replicationLsn: bigint }>}
     */
    async stageMultiLSMBatch(lsmBatches, options = {}) {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot write: UnifiedWal state is ${this.#state}`);
        }

        if (lsmBatches.size === 0) {
            return { durabilityPromise: Promise.resolve(), replicationLsn: 0n };
        }

        // Enforce backpressure before acquiring _writeMutex so flushes can drain freely
        for (const lsmName of lsmBatches.keys()) {
            const lsm = this.lsmRegistry.get(lsmName);
            if (!lsm) {
                throw new Error(`Cannot write to unregistered LSM '${lsmName}'`);
            }
            if (!options.skipBackpressureWait && typeof lsm.waitForWriteCapacity === 'function') {
                // eslint-disable-next-line no-await-in-loop
                await lsm.waitForWriteCapacity();
            }
        }

        const lsmsToCheck = [];
        const stagedBatches = [];
        const stagedCommitTs = new Set();
        let localDurabilityPromise = null;
        let replResult = null;
        await this._writeMutex.runExclusive(async () => {
            if (this.#state !== 'OPEN') {
                throw new Error(`Cannot write: UnifiedWal state is ${this.#state}`);
            }

            for (const lsmName of lsmBatches.keys()) {
                if (!this.lsmRegistry.has(lsmName)) {
                    throw new Error(`Cannot write to unregistered LSM '${lsmName}'`);
                }
            }

            try {
                localDurabilityPromise = this.wal.appendMultiLSMBatch(lsmBatches);
                this._writeSeq += 1;
                const batchTimeMs = this.env.clock.now();
                let maxCommitTs = 0;

                for (const [lsmName, entries] of lsmBatches) {
                    const versionedEntries = [];
                    for (const entry of entries) {
                        const { txId, isVersioned } = decodeVersionedKey(entry.key);
                        if (isVersioned) {
                            versionedEntries.push(entry);
                            stagedCommitTs.add(txId);
                            if (txId > maxCommitTs) {
                                maxCommitTs = txId;
                            }
                            if (!this._txCommitTimes.has(txId)) {
                                this._txCommitTimes.set(txId, batchTimeMs);
                            }
                        }
                    }
                    const lsm = this.lsmRegistry.get(lsmName);
                    if (typeof lsm.applyExternalBatchSync === 'function') {
                        lsm.applyExternalBatchSync(entries);
                    } else {
                        // eslint-disable-next-line no-await-in-loop
                        await lsm.memtable.batchPut(entries, { skipWal: true });
                    }
                    if (versionedEntries.length > 0) {
                        stagedBatches.push([lsmName, versionedEntries]);
                    }
                    lsmsToCheck.push([lsmName, lsm]);
                }

                if (!options.skipReplication && this.onStageBatch) {
                    replResult = this.onStageBatch(lsmBatches, maxCommitTs);
                }
            } catch (err) {
                for (const [lsmName, versionedEntries] of stagedBatches) {
                    const lsm = this.lsmRegistry.get(lsmName);
                    if (lsm && typeof lsm.rollbackExternalBatchSync === 'function') {
                        lsm.rollbackExternalBatchSync(versionedEntries);
                    }
                }
                if (localDurabilityPromise) {
                    localDurabilityPromise.catch(() => {});
                }
                throw err;
            }
        });

        const replicationLsn = replResult?.lsn ?? 0n;
        const syncCommitMode = options.syncCommitMode ?? null;
        const durabilityPromise = (async () => {
            try {
                if (replResult?.flushPromise) {
                    await Promise.all([localDurabilityPromise, replResult.flushPromise]);
                } else {
                    await localDurabilityPromise;
                }
                if (!options.skipReplication && replicationLsn > 0n && this.onWaitSync) {
                    await this.onWaitSync(replicationLsn, syncCommitMode);
                }
            } catch (err) {
                if (stagedBatches.length > 0) {
                    const rollbackRes = await this._rollbackStagedMemtables(stagedBatches)
                        .catch(() => ({ allRemoved: false }));
                    if (!rollbackRes.allRemoved && this.onStagedRollbackIncomplete && stagedCommitTs.size > 0) {
                        this.onStagedRollbackIncomplete(stagedCommitTs);
                    }
                }
                throw err;
            }
        })();

        durabilityPromise.then(() => {
            if (this.#state !== 'OPEN') {
                return;
            }
            for (const [lsmName, lsm] of lsmsToCheck) {
                this.env.clock.setImmediate(() => {
                    lsm.checkFlush().catch(err => {
                        console.error(`[UnifiedWal] Background flush error for '${lsmName}':`, err);
                    });
                });
            }

            if (this.maxWalSizeBytes > 0 && this.wal.sizeBytes >= this.maxWalSizeBytes) {
                this.env.clock.setImmediate(() => {
                    this.triggerBackgroundCheckpoint();
                });
            }
        }, () => {
            // Rejection propagates cleanly through returned durabilityPromise
        });

        return { durabilityPromise, replicationLsn };
    }

    /**
     * Synchronously remove staged versioned entries from memtables when durability fails,
     * serialized under `_writeMutex` so rollbacks do not race with checkpoint freeze.
     * @param {Array<[string, Array<{ type: 'put'|'del', key: string, value?: any }>]>} stagedBatches
     * @returns {Promise<{ allRemoved: boolean }>}
     * @private
     */
    async _rollbackStagedMemtables(stagedBatches) {
        return this._writeMutex.runExclusive(async () => {
            if (this.#state !== 'OPEN') {
                return { allRemoved: false };
            }
            let allRemoved = true;
            for (const [lsmName, entries] of stagedBatches) {
                const lsm = this.lsmRegistry.get(lsmName);
                if (!lsm || typeof lsm.rollbackExternalBatchSync !== 'function') {
                    allRemoved = false;
                    continue;
                }
                const res = lsm.rollbackExternalBatchSync(entries);
                if (!res.allRemoved) {
                    allRemoved = false;
                }
            }
            return { allRemoved };
        });
    }

    /**
     * Perform an atomic multi-LSM batch write and await WAL fsync durability.
     *
     * @param {Map<string, Array<{type: 'put'|'del', key: string, value?: any}>>} lsmBatches
     * @param {Object} [options={}]
     * @returns {Promise<{ replicationLsn: bigint }>}
     */
    async multiLSMBatch(lsmBatches, options = {}) {
        const res = await this.stageMultiLSMBatch(lsmBatches, options);
        if (res?.durabilityPromise) {
            await res.durabilityPromise;
        }
        return { replicationLsn: res?.replicationLsn ?? 0n };
    }

    /**
     * Replay unified WAL for crash recovery.
     * @param {Object} [replayOptions={}]
     * @private
     */
    async replay(replayOptions = {}) {
        await this._replayWalInstance(this.wal, replayOptions);
    }

    /**
     * Replay records from a specific Wal instance into registered LSMs.
     * @param {Wal} walInstance
     * @param {Object} [replayOptions={}]
     * @returns {Promise<number>} Number of valid WAL records replayed
     * @private
     */
    async _replayWalInstance(walInstance, replayOptions = {}) {
        if (this.lsmRegistry.size === 0) {
            console.warn('[UnifiedWal] No LSMs registered during replay - legacy entries will target primary only');
        }

        const maxTxId = replayOptions.maxTxId ?? Infinity;
        const onSkipEntry = typeof replayOptions.onSkipEntry === 'function' ? replayOptions.onSkipEntry : null;
        const isDroppedLsm = typeof replayOptions.isDroppedLsm === 'function'
            ? replayOptions.isDroppedLsm
            : this.isDroppedLsm;
        let sawBeyondTarget = false;

        const applyEntryToLsm = async (lsm, entry) => {
            const { txId, isVersioned } = decodeVersionedKey(entry.key);
            if (isVersioned) {
                if (txId > maxTxId) {
                    sawBeyondTarget = true;
                    if (onSkipEntry) onSkipEntry(entry);
                    return;
                }
                if (!this._txCommitTimes.has(txId)) {
                    this._txCommitTimes.set(txId, this.env.clock.now());
                }
            } else if (sawBeyondTarget) {
                if (onSkipEntry) onSkipEntry(entry);
                return;
            }
            if (this.onReplayEntry) {
                this.onReplayEntry(entry);
            }
            if (isVersioned && this.isCommitAborted && this.isCommitAborted(txId)) {
                return;
            }
            if (typeof lsm.applyExternalBatchSync === 'function') {
                lsm.applyExternalBatchSync([entry]);
            } else {
                await lsm.memtable.batchPut([entry], { skipWal: true });
            }
        };

        const count = await walInstance.replay(
            async (entry) => {
                const primaryLsm = this.lsmRegistry.get('primary');
                if (!primaryLsm) {
                    throw new Error('[UnifiedWal] Recovery failed: WAL contains legacy entries but primary LSM is not registered');
                }
                await applyEntryToLsm(primaryLsm, entry);
            },
            async (lsmName, entry) => {
                const lsm = this.lsmRegistry.get(lsmName);
                if (lsm) {
                    await applyEntryToLsm(lsm, entry);
                    return;
                }
                if (isDroppedLsm && isDroppedLsm(lsmName)) {
                    return;
                }
                throw new Error(`[UnifiedWal] Recovery failed: WAL contains entries for unregistered LSM '${lsmName}'`);
            }
        );

        return count;
    }

    /**
     * Truncate the unified WAL directly (caller must guarantee all LSMs are flushed).
     */
    async truncate() {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot truncate: UnifiedWal state is ${this.#state}`);
        }
        await this.wal.truncate();
    }
}
