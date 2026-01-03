import { SkipList } from './SkipList.js';
import { Wal } from './Wal.js';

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
            this.size += (entry.key.length + (entry.value ? JSON.stringify(entry.value).length : 0));
        });
    }

    async put(key, value) {
        // Log to WAL first
        await this.wal.append({ type: 'put', key, value });

        // Update Memory
        this.skiplist.put(key, value);

        // Update size (rough)
        this.size += (key.length + JSON.stringify(value).length);
    }

    async delete(key) {
        // Tombstone
        await this.wal.append({ type: 'del', key, value: null });
        this.skiplist.put(key, { _type: 'DEL' }); // Tombstone marker
        this.size += key.length;
    }

    get(key) {
        const val = this.skiplist.get(key);
        if (val !== undefined && val !== null && val._type === 'DEL') return null;
        return val;
    }

    iterator(startKey, endKey) {
        return this.skiplist.iterator(startKey, endKey);
    }

    isEmpty() {
        return this.skiplist.size === 0;
    }

    // Called after flushing to SSTable
    async batchPut(entries) {
        // Log to WAL first (Atomic Batch)
        await this.wal.appendBatch(entries);

        // Apply to MemTable
        for (const entry of entries) {
            if (entry.type === 'put') {
                this.skiplist.put(entry.key, entry.value);
                this.size += (entry.key.length + (entry.value ? JSON.stringify(entry.value).length : 0));
            } else if (entry.type === 'del') {
                this.skiplist.put(entry.key, { _type: 'DEL' }); // Tombstone
                this.size += entry.key.length;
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
