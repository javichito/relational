import { SkipList } from './SkipList.js';
import { Wal } from './Wal.js';
import { encode as binaryEncode } from './BinaryCodec.js';
import { isMvccTombstone } from './mvccUtils.js';
import { defaultRealEnv } from '../../utils/env/index.js';

/**
 * In-memory sorted write buffer backed by a SkipList and optional local WAL.
 * Supports freezing into an immutable snapshot for race-free background flushing.
 */
export class MemTable {
    /**
     * @param {string} directory - Directory for standalone WAL (ignored when `disableWal` is true)
     * @param {Object} [options]
     * @param {boolean} [options.disableWal=false] - Disable standalone WAL when managed by UnifiedWal
     * @param {Wal|null} [options.wal=null] - Shared standalone WAL instance owned by LSMTree
     * @param {string} [options.walFilename='memtable.log'] - Standalone WAL filename
     * @param {boolean} [options.stampTombstoneTimestamp=false] - Attach `deletedAt` timestamps to new tombstones
     * @param {(() => number)|null} [options.nowFn=null] - Optional clock function for tombstone timestamps
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(directory, options = {}) {
        const {
            disableWal = false,
            wal = null,
            walFilename = 'memtable.log',
            stampTombstoneTimestamp = false,
            nowFn = null,
            env = defaultRealEnv
        } = options;
        this.env = env || defaultRealEnv;
        this.directory = directory;
        this.skiplist = new SkipList(16, 0.5, this.env);
        this.walDisabled = Boolean(disableWal);
        this.wal = this.walDisabled ? null : (wal || new Wal(directory, walFilename, { env: this.env }));
        this._ownsWal = !this.walDisabled && !wal;
        this.stampTombstoneTimestamp = Boolean(stampTombstoneTimestamp);
        this._now = typeof nowFn === 'function' ? nowFn : () => this.env.clock.now();
        // Holds a pre-existing local WAL detached when transitioning an open LSM onto UnifiedWal
        // so its entries remain durable until this MemTable is flushed to an SSTable.
        /** @type {Wal|null} */
        this.pendingLocalWal = null;
        this.size = 0;
        this.frozen = false;
    }

    /**
     * Mark this MemTable read-only so no concurrent mutations can occur during SSTable building.
     */
    freeze() {
        this.frozen = true;
    }

    /**
     * Detach and disable local WAL writes when this MemTable transitions to external WAL management.
     * Any already-open local WAL is retained in `pendingLocalWal` until this MemTable is flushed.
     * @param {Wal|null} [detachedWal=null] - External handle to retain until flush if LSMTree owned it
     */
    disableLocalWal(detachedWal = null) {
        this.walDisabled = true;
        if (detachedWal) {
            this.pendingLocalWal = detachedWal;
        } else if (this._ownsWal && this.wal) {
            this.pendingLocalWal = this.wal;
        }
        this.wal = null;
        this._ownsWal = false;
    }

    /**
     * Truncate and close any detached legacy local WAL once this MemTable's data is in an SSTable.
     */
    async truncateAndClosePendingLocalWal() {
        if (!this.pendingLocalWal) {
            return;
        }
        const wal = this.pendingLocalWal;
        this.pendingLocalWal = null;
        await wal.truncate();
        await wal.close();
    }

    _assertMutable() {
        if (this.frozen) {
            throw new Error('Cannot modify a frozen MemTable');
        }
    }

    /**
     * Open and replay the standalone WAL into this MemTable (no-op when WAL is disabled).
     * @returns {Promise<number>} Number of WAL records replayed
     */
    async init() {
        this._assertMutable();
        if (this.walDisabled || !this.wal) {
            return 0;
        }
        if (this._ownsWal && !this.wal.fd) {
            await this.wal.open();
        }
        return await this.wal.replay((entry) => {
            if (entry.type === 'del') {
                this.applyDelete(entry.key);
            } else {
                this.applyPut(entry.key, entry.value);
            }
        });
    }

    /**
     * Synchronously apply a put directly into memory without touching any WAL.
     * @param {string} key
     * @param {any} value
     */
    applyPut(key, value) {
        this._assertMutable();
        let stored = value;
        if (
            this.stampTombstoneTimestamp &&
            isMvccTombstone(value) &&
            typeof value.deletedAt !== 'number'
        ) {
            stored = { ...value, deletedAt: this._now() };
        }
        this.skiplist.put(key, stored);
        this.size += (Buffer.byteLength(key) + (stored !== undefined ? binaryEncode(stored).length : 0));
    }

    /**
     * Synchronously apply a delete tombstone directly into memory without touching any WAL.
     * @param {string} key
     * @param {number|null} [deletedAt=null] - Optional deletion timestamp in ms when retention tracking is active
     */
    applyDelete(key, deletedAt = null) {
        this._assertMutable();
        if (deletedAt !== null || this.stampTombstoneTimestamp) {
            const ts = deletedAt !== null ? deletedAt : this._now();
            this.skiplist.put(key, { _type: 'DEL', deletedAt: ts });
            this.size += Buffer.byteLength(key) + 16;
            return;
        }
        this.skiplist.put(key, { _type: 'DEL' });
        this.size += Buffer.byteLength(key);
    }

    /**
     * Synchronously apply a batch of put/del entries directly into memory without touching any WAL.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     */
    applyBatch(entries) {
        this._assertMutable();
        for (const entry of entries) {
            if (entry.type === 'put') {
                this.applyPut(entry.key, entry.value);
            } else if (entry.type === 'del') {
                this.applyDelete(entry.key);
            }
        }
    }

    /**
     * Synchronously remove exact staged entries from this MemTable when external durability fails.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     * @param {Object} [options={}]
     * @param {boolean} [options.allowFrozen=false] - Allow rolling back a non-flushing frozen MemTable
     * @returns {number} Number of distinct keys removed from this MemTable
     */
    rollbackBatch(entries, options = {}) {
        if (!options.allowFrozen) {
            this._assertMutable();
        }
        if (!entries || entries.length === 0) {
            return 0;
        }
        let removedCount = 0;
        for (const entry of entries) {
            const { deleted, value } = this.skiplist.delete(entry.key);
            if (deleted) {
                removedCount += 1;
                const valBytes = value !== undefined ? binaryEncode(value).length : 0;
                this.size = Math.max(0, this.size - Buffer.byteLength(entry.key) - valBytes);
            }
        }
        return removedCount;
    }

    /**
     * Put a key/value pair into the MemTable (logging to local WAL when enabled).
     * @param {string} key
     * @param {any} value
     */
    async put(key, value) {
        this._assertMutable();
        if (!this.walDisabled && this.wal) {
            await this.wal.append({ type: 'put', key, value });
        }
        this.applyPut(key, value);
    }

    /**
     * Record a tombstone deletion in the MemTable (logging to local WAL when enabled).
     * @param {string} key
     */
    async delete(key) {
        this._assertMutable();
        if (!this.walDisabled && this.wal) {
            await this.wal.append({ type: 'del', key, value: null });
        }
        this.applyDelete(key);
    }

    /**
     * Lookup a key in memory. Returns `undefined` if absent, `{ _type: 'DEL' }` if tombstoned.
     * @param {string} key
     * @returns {any}
     */
    get(key) {
        return this.skiplist.get(key);
    }

    /**
     * Create a sorted generator over `[startKey, endKey)`.
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     */
    iterator(startKey, endKey) {
        return this.skiplist.iterator(startKey, endKey);
    }

    /**
     * Create a reverse-sorted generator over `[startKey, endKey)`.
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     */
    reverseIterator(startKey, endKey) {
        return this.skiplist.reverseIterator(startKey, endKey);
    }

    /**
     * Check whether the MemTable contains zero entries.
     * @returns {boolean}
     */
    isEmpty() {
        return this.skiplist.size === 0;
    }

    /**
     * Batch put entries into the MemTable.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     * @param {Object} [options]
     * @param {boolean} [options.skipWal=false] - Skip local WAL (when caller handles WAL externally)
     * @returns {Promise<boolean>}
     */
    async batchPut(entries, options = {}) {
        this._assertMutable();
        if (!options.skipWal && !this.walDisabled && this.wal) {
            await this.wal.appendBatch(entries);
        }
        this.applyBatch(entries);
        return true;
    }

    /**
     * Clear in-memory entries and truncate standalone WAL (when enabled).
     */
    async clear() {
        this._assertMutable();
        if (!this.walDisabled && this.wal) {
            await this.wal.truncate();
        }
        this.skiplist = new SkipList();
        this.size = 0;
    }

    /**
     * Close any WAL handle owned by this MemTable without truncating unflushed entries.
     */
    async close() {
        if (this.pendingLocalWal) {
            const wal = this.pendingLocalWal;
            this.pendingLocalWal = null;
            await wal.close();
        }
        if (this._ownsWal && this.wal) {
            await this.wal.close();
        }
    }
}
