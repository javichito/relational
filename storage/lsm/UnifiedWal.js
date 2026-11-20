import fs from 'node:fs/promises';
import path from 'path';
import { Wal } from './Wal.js';
import Mutex from '../../utils/Mutex.js';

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
     */
    constructor(dataDir, options = {}) {
        this.dataDir = dataDir;
        this.wal = new Wal(dataDir, UNIFIED_WAL_FILENAME);
        /** @type {Map<string, import('./LSMTree.js').LSMTree>} */
        this.lsmRegistry = new Map();
        this._writeMutex = new Mutex();
        this._checkpointMutex = new Mutex();
        this._writeSeq = 0;
        /** @type {((entry: { type: string, key: string, value?: any }) => void)|null} */
        this.onReplayEntry = typeof options.onReplayEntry === 'function' ? options.onReplayEntry : null;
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
     */
    async open() {
        if (this.#state !== 'CLOSED') {
            throw new Error(`Cannot open UnifiedWal: current state is ${this.#state}`);
        }

        await this.wal.open();
        this.#state = 'RECOVERING';

        try {
            await this._migrateLegacyMemtableLog();
            await this.replay();
            this.#state = 'OPEN';
        } catch (err) {
            await this.wal.close().catch(() => {});
            this.#state = 'CLOSED';
            throw err;
        }
    }

    /**
     * Migrate a pre-existing legacy `memtable.log` in `dataDir` from before WAL isolation.
     * Skips migration when a registered LSM already opened and replayed that exact path.
     * @private
     */
    async _migrateLegacyMemtableLog() {
        const legacyPath = path.join(this.dataDir, 'memtable.log');
        const resolvedLegacyPath = path.resolve(legacyPath);

        for (const lsm of this.lsmRegistry.values()) {
            if (lsm.replayedLocalWalPath === resolvedLegacyPath) {
                return;
            }
        }

        let stat;
        try {
            stat = await fs.stat(legacyPath);
        } catch (err) {
            if (err.code === 'ENOENT') {
                return;
            }
            throw err;
        }

        if (stat.size === 0) {
            return;
        }

        const legacyWal = new Wal(this.dataDir, 'memtable.log');
        const replayed = await this._replayWalInstance(legacyWal);
        if (replayed > 0) {
            // Flush migrated entries to SSTables before removing legacy memtable.log so
            // subsequent unified.log replay applies strictly newer mutations on top.
            const targets = [...this.lsmRegistry.entries()];
            await this._flushAllTargets(targets);
            await fs.unlink(legacyPath).catch((err) => {
                if (err.code !== 'ENOENT') {
                    throw err;
                }
            });
        }
    }

    /**
     * Flush all registered LSM trees to SSTables and truncate `unified.log` ONLY if
     * every registered LSM flush succeeds and no concurrent writes remain unflushed.
     */
    async checkpointAll() {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot checkpoint: UnifiedWal state is ${this.#state}`);
        }

        return this._checkpointMutex.runExclusive(async () => {
            if (this.#state !== 'OPEN') {
                throw new Error(`Cannot checkpoint: UnifiedWal state is ${this.#state}`);
            }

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

            // Phase 2: Flush all registered LSMs; any rejection aborts before WAL truncation.
            await this._flushAllTargets(targets);

            // Phase 3: Truncate unified.log under _writeMutex, flushing any delta writes
            // that landed after Phase 1 so no unflushed record is ever truncated.
            await this._writeMutex.runExclusive(async () => {
                if (this.#state !== 'OPEN') {
                    return;
                }

                if (this._writeSeq !== seqAtFreeze) {
                    const currentTargets = [...this.lsmRegistry.entries()];
                    await this._flushAllTargets(currentTargets);
                }

                await this.wal.truncate();
            });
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

        this.#state = 'CLOSING';
        let flushFailure = null;

        try {
            const targets = [...this.lsmRegistry.entries()];
            try {
                await this._flushAllTargets(targets);
                await this.wal.truncate();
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
     * Perform an atomic multi-LSM batch write.
     * Writes a single Type 3 record to `unified.log`, then applies entries to each
     * registered LSM's active memtable without writing duplicate local WAL records.
     *
     * @param {Map<string, Array<{type: 'put'|'del', key: string, value?: any}>>} lsmBatches
     */
    async multiLSMBatch(lsmBatches) {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot write: UnifiedWal state is ${this.#state}`);
        }

        if (lsmBatches.size === 0) return;

        // Enforce backpressure before acquiring _writeMutex so flushes can drain freely
        for (const lsmName of lsmBatches.keys()) {
            const lsm = this.lsmRegistry.get(lsmName);
            if (!lsm) {
                throw new Error(`Cannot write to unregistered LSM '${lsmName}'`);
            }
            if (typeof lsm.waitForWriteCapacity === 'function') {
                // eslint-disable-next-line no-await-in-loop
                await lsm.waitForWriteCapacity();
            }
        }

        const lsmsToCheck = [];
        await this._writeMutex.runExclusive(async () => {
            if (this.#state !== 'OPEN') {
                throw new Error(`Cannot write: UnifiedWal state is ${this.#state}`);
            }

            for (const lsmName of lsmBatches.keys()) {
                if (!this.lsmRegistry.has(lsmName)) {
                    throw new Error(`Cannot write to unregistered LSM '${lsmName}'`);
                }
            }

            await this.wal.appendMultiLSMBatch(lsmBatches);
            this._writeSeq += 1;

            for (const [lsmName, entries] of lsmBatches) {
                const lsm = this.lsmRegistry.get(lsmName);
                if (typeof lsm.applyExternalBatchSync === 'function') {
                    lsm.applyExternalBatchSync(entries);
                } else {
                    // eslint-disable-next-line no-await-in-loop
                    await lsm.memtable.batchPut(entries, { skipWal: true });
                }
                lsmsToCheck.push([lsmName, lsm]);
            }
        });

        for (const [lsmName, lsm] of lsmsToCheck) {
            setImmediate(() => {
                lsm.checkFlush().catch(err => {
                    console.error(`[UnifiedWal] Background flush error for '${lsmName}':`, err);
                });
            });
        }
    }

    /**
     * Replay unified WAL for crash recovery.
     * @private
     */
    async replay() {
        await this._replayWalInstance(this.wal);
    }

    /**
     * Replay records from a specific Wal instance into registered LSMs.
     * @param {Wal} walInstance
     * @returns {Promise<number>} Number of valid WAL records replayed
     * @private
     */
    async _replayWalInstance(walInstance) {
        if (this.lsmRegistry.size === 0) {
            console.warn('[UnifiedWal] No LSMs registered during replay - legacy entries will target primary only');
        }

        const missingLsms = new Set();

        const applyEntryToLsm = async (lsm, entry) => {
            if (this.onReplayEntry) {
                this.onReplayEntry(entry);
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
                if (primaryLsm) {
                    await applyEntryToLsm(primaryLsm, entry);
                } else if (!missingLsms.has('primary')) {
                    missingLsms.add('primary');
                    console.warn('[UnifiedWal] Legacy WAL entries found but no primary LSM registered');
                }
            },
            async (lsmName, entry) => {
                const lsm = this.lsmRegistry.get(lsmName);
                if (lsm) {
                    await applyEntryToLsm(lsm, entry);
                } else if (!missingLsms.has(lsmName)) {
                    missingLsms.add(lsmName);
                    console.error(`[UnifiedWal] CRITICAL: WAL contains entries for unregistered LSM '${lsmName}'`);
                }
            }
        );

        if (missingLsms.size > 0) {
            const missing = [...missingLsms].join(', ');
            console.error(`[UnifiedWal] Recovery incomplete - entries for these LSMs were skipped: ${missing}`);
        }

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
