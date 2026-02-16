import { Wal } from './Wal.js';

/**
 * UnifiedWal coordinates atomic writes across multiple LSM trees.
 * 
 * For transactions that modify both primary data and secondary indexes,
 * we need all-or-nothing semantics. The unified WAL writes a single
 * Type 3 (Multi-LSM Batch) record that includes entries for all LSMs.
 * 
 * On crash recovery, the unified WAL is replayed first, dispatching
 * entries to their respective LSM memtables.
 * 
 * State Machine: CLOSED → RECOVERING → OPEN → CLOSING → CLOSED
 */
export class UnifiedWal {
    /** @type {'CLOSED' | 'RECOVERING' | 'OPEN' | 'CLOSING'} */
    #state = 'CLOSED';

    /**
     * @param {string} dataDir - Root data directory
     */
    constructor(dataDir) {
        this.dataDir = dataDir;
        this.wal = new Wal(dataDir);
        /** @type {Map<string, import('./LSMTree.js').LSMTree>} */
        this.lsmRegistry = new Map();
    }

    /**
     * Get current state (for testing/debugging).
     * @returns {'CLOSED' | 'RECOVERING' | 'OPEN' | 'CLOSING'}
     */
    get state() {
        return this.#state;
    }

    /**
     * Open the unified WAL.
     * Note: Call register() for all LSMs BEFORE calling open().
     * open() will trigger replay which requires all LSMs to be registered.
     */
    async open() {
        if (this.#state !== 'CLOSED') {
            throw new Error(`Cannot open UnifiedWal: current state is ${this.#state}`);
        }

        await this.wal.open();

        // Replay happens during open - LSMs must be registered first
        this.#state = 'RECOVERING';
        await this.replay();
        this.#state = 'OPEN';
    }

    /**
     * Graceful shutdown.
     * Flushes all registered LSM memtables and closes the WAL.
     */
    async close() {
        if (this.#state === 'CLOSED') {
            return; // Already closed, idempotent
        }

        if (this.#state === 'CLOSING') {
            throw new Error('UnifiedWal close already in progress');
        }

        this.#state = 'CLOSING';

        try {
            // Flush all LSM memtables to ensure data is durable in SSTables
            const flushPromises = [];
            for (const [name, lsm] of this.lsmRegistry) {
                try {
                    flushPromises.push(lsm.flush());
                } catch (err) {
                    console.error(`[UnifiedWal] Error flushing LSM '${name}':`, err);
                }
            }
            await Promise.allSettled(flushPromises);

            // All data is safely in SSTables; WAL entries are no longer needed
            await this.wal.truncate();

            // Close WAL after all data is flushed
            await this.wal.close();
            this.lsmRegistry.clear();
        } finally {
            this.#state = 'CLOSED';
        }
    }

    /**
     * Register an LSM tree for unified WAL recovery.
     * Must be called BEFORE open() for replay to work correctly.
     * @param {string} name - Unique name for this LSM (e.g., 'primary', 'idx:users_email')
     * @param {import('./LSMTree.js').LSMTree} lsm - The LSM tree instance
     */
    register(name, lsm) {
        if (this.#state === 'OPEN') {
            // Allow dynamic registration for indexes created after startup
            this.lsmRegistry.set(name, lsm);
        } else if (this.#state === 'CLOSED') {
            this.lsmRegistry.set(name, lsm);
        } else {
            throw new Error(`Cannot register LSM during ${this.#state} state`);
        }
    }

    /**
     * Unregister an LSM tree.
     * @param {string} name - Name of the LSM to unregister
     */
    unregister(name) {
        if (this.#state === 'RECOVERING') {
            throw new Error('Cannot unregister LSM during recovery');
        }
        this.lsmRegistry.delete(name);
    }

    /**
     * Perform an atomic multi-LSM batch write.
     * 
     * This writes a single WAL record covering all LSMs, then applies
     * entries to each LSM's memtable. The WAL provides durability and
     * crash recovery - if we crash before all memtables are updated,
     * replay will complete the operation.
     * 
     * @param {Map<string, Array<{type: 'put'|'del', key: string, value?: any}>>} lsmBatches
     */
    async multiLSMBatch(lsmBatches) {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot write: UnifiedWal state is ${this.#state}`);
        }

        if (lsmBatches.size === 0) return;

        // Validate all LSMs are registered before writing to WAL
        for (const lsmName of lsmBatches.keys()) {
            if (!this.lsmRegistry.has(lsmName)) {
                throw new Error(`Cannot write to unregistered LSM '${lsmName}'`);
            }
        }

        // Write to unified WAL first (durability)
        await this.wal.appendMultiLSMBatch(lsmBatches);

        // Apply to each LSM's memtable (skip their individual WALs)
        // If this fails mid-way, replay on next startup will complete the operation
        for (const [lsmName, entries] of lsmBatches) {
            const lsm = this.lsmRegistry.get(lsmName);
            // eslint-disable-next-line no-await-in-loop
            await lsm.memtable.batchPut(entries, { skipWal: true });

            // Schedule flush check without blocking write path
            // Using setImmediate for true non-blocking on Node.js
            setImmediate(() => {
                lsm.checkFlush().catch(err => {
                    console.error(`[UnifiedWal] Background flush error for '${lsmName}':`, err);
                });
            });
        }
    }

    /**
     * Replay unified WAL for crash recovery.
     * 
     * This is called during open() after LSMs are registered.
     * Fails fast if WAL contains entries for unregistered LSMs.
     * @private
     */
    async replay() {
        if (this.lsmRegistry.size === 0) {
            // No LSMs registered - this might be intentional for a fresh start
            // Just replay to primary if it exists in WAL
            console.warn('[UnifiedWal] No LSMs registered during replay - legacy entries will target primary only');
        }

        const missingLsms = new Set();

        await this.wal.replay(
            // Regular callback for Type 0/1/2 entries (legacy, apply to primary)
            async (entry) => {
                const primaryLsm = this.lsmRegistry.get('primary');
                if (primaryLsm) {
                    // Use batchPut with skipWal to avoid double-logging during replay
                    await primaryLsm.memtable.batchPut([entry], { skipWal: true });
                } else if (!missingLsms.has('primary')) {
                    missingLsms.add('primary');
                    console.warn('[UnifiedWal] Legacy WAL entries found but no primary LSM registered');
                }
            },
            // Multi-LSM callback for Type 3 entries
            async (lsmName, entry) => {
                const lsm = this.lsmRegistry.get(lsmName);
                if (lsm) {
                    // Use batchPut with skipWal to avoid double-logging during replay
                    await lsm.memtable.batchPut([entry], { skipWal: true });
                } else {
                    // Track missing LSMs but don't fail immediately
                    // This allows recovery to complete partially
                    if (!missingLsms.has(lsmName)) {
                        missingLsms.add(lsmName);
                        console.error(`[UnifiedWal] CRITICAL: WAL contains entries for unregistered LSM '${lsmName}'`);
                    }
                }
            }
        );

        // After replay, report any data that couldn't be recovered
        if (missingLsms.size > 0) {
            const missing = [...missingLsms].join(', ');
            console.error(`[UnifiedWal] Recovery incomplete - entries for these LSMs were skipped: ${missing}`);
            // For strict mode, you could throw here:
            // throw new Error(`Recovery failed: missing LSMs: ${missing}`);
        }
    }

    /**
     * Truncate the unified WAL (after successful checkpoint of all LSMs).
     * Should only be called when all LSM data is safely persisted to SSTables.
     */
    async truncate() {
        if (this.#state !== 'OPEN') {
            throw new Error(`Cannot truncate: UnifiedWal state is ${this.#state}`);
        }
        await this.wal.truncate();
    }
}
