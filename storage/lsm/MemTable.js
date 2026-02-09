import { SkipList } from './SkipList.js';
import { Wal } from './Wal.js';
import { encode as binaryEncode } from './BinaryCodec.js';

export class MemTable {
    constructor(directory) {
        this.directory = directory;
        this.skiplist = new SkipList();
        this.wal = new Wal(directory);
        this.size = 0; // Approximate size in bytes
    }

    async init() {
        await this.wal.open();
        // Replay WAL to restore state
        await this.wal.replay((entry) => {
            this.skiplist.put(entry.key, entry.value === null ? { _type: 'DEL' } : entry.value);
            // Re-estimate size
            this.size += (Buffer.byteLength(entry.key) + (entry.value ? binaryEncode(entry.value).length : 0));
        });
    }

    async put(key, value) {
        // Log to WAL first
        await this.wal.append({ type: 'put', key, value });

        // Update Memory
        this.skiplist.put(key, value);

        // Update size (rough)
        this.size += (Buffer.byteLength(key) + binaryEncode(value).length);
    }

    async delete(key) {
        // Tombstone
        await this.wal.append({ type: 'del', key, value: null });
        this.skiplist.put(key, { _type: 'DEL' }); // Tombstone marker
        this.size += Buffer.byteLength(key);
    }

    get(key) {
        return this.skiplist.get(key);
    }

    iterator(startKey, endKey) {
        return this.skiplist.iterator(startKey, endKey);
    }

    isEmpty() {
        return this.skiplist.size === 0;
    }

    // Called after flushing to SSTable
    /**
     * Batch put entries into memtable.
     * @param {Array} entries - Array of {type: 'put'|'del', key, value}
     * @param {Object} options - Optional settings
     * @param {boolean} options.skipWal - Skip local WAL (when using unified WAL)
     */
    async batchPut(entries, options = {}) {
        // Log to WAL first (Atomic Batch) unless using unified WAL
        if (!options.skipWal) {
            await this.wal.appendBatch(entries);
        }

        // Apply to MemTable
        for (const entry of entries) {
            if (entry.type === 'put') {
                this.skiplist.put(entry.key, entry.value);
                this.size += (Buffer.byteLength(entry.key) + (entry.value ? binaryEncode(entry.value).length : 0));
            } else if (entry.type === 'del') {
                this.skiplist.put(entry.key, { _type: 'DEL' }); // Tombstone
                this.size += Buffer.byteLength(entry.key);
            }
        }
        return true;
    }

    async clear() {
        await this.wal.truncate();
        this.skiplist = new SkipList();
        this.size = 0;
    }

    async close() {
        await this.wal.close();
    }
}
