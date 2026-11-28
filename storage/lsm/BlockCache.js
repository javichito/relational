export const DEFAULT_BLOCK_CACHE_BYTES = 64 * 1024 * 1024; // 64 MB

/**
 * Process-local LRU block cache for decoded SSTable data blocks.
 * Uses JavaScript `Map` insertion order for O(1) recency promotion and LRU eviction,
 * paired with a per-file key index for O(blocks_in_file) invalidation on close/delete.
 */
export class BlockCache {
    /**
     * @param {number} [capacityBytes=DEFAULT_BLOCK_CACHE_BYTES] - Maximum cached bytes (0 disables caching)
     * @param {Object} [options={}]
     * @param {import('./Metrics.js').LSMMetrics|null} [options.metrics=null] - Optional standalone metrics collector (omit when shared across LSMTrees instrumented via SSTable)
     */
    constructor(capacityBytes = DEFAULT_BLOCK_CACHE_BYTES, options = {}) {
        if (typeof capacityBytes !== 'number' || !Number.isFinite(capacityBytes) || capacityBytes < 0) {
            throw new Error(`Invalid BlockCache capacityBytes "${capacityBytes}": expected a non-negative finite number`);
        }
        this.capacityBytes = Math.floor(capacityBytes);
        this.metrics = options?.metrics ?? null;
        /** @type {Map<string, { filePath: string, block: any, sizeBytes: number }>} */
        this._map = new Map();
        /** @type {Map<string, Set<string>>} */
        this._fileKeys = new Map();
        this._currentSize = 0;
        this.hits = 0;
        this.misses = 0;
        this.evictions = 0;
    }

    /**
     * Estimate memory footprint in bytes of a decoded SSTable block array plus JS object overhead.
     * @param {Array<{ key: string, value: any }>} entries - Decoded block entries
     * @param {number} [rawBytes=0] - On-disk byte length of the serialized block
     * @returns {number}
     */
    static estimateBlockSize(entries, rawBytes = 0) {
        const entryCount = Array.isArray(entries) ? entries.length : 0;
        const payloadBytes = Number.isFinite(rawBytes) && rawBytes > 0 ? Math.ceil(rawBytes) : 0;
        return 64 + (entryCount * 64) + payloadBytes;
    }

    /**
     * Retrieve a cached block and promote it to most-recently-used position.
     * @param {string} filePath - SSTable file path
     * @param {number} offset - Block file offset
     * @returns {any|null} Cached block or null on miss
     */
    get(filePath, offset) {
        const cacheKey = `${filePath}:${offset}`;
        const entry = this._map.get(cacheKey);
        if (entry === undefined) {
            this.misses += 1;
            if (this.metrics) this.metrics.incrementCounter('lsm_cache_miss');
            return null;
        }
        // Re-inserting into Map moves the key to tail (MRU) in O(1) time.
        this._map.delete(cacheKey);
        this._map.set(cacheKey, entry);
        this.hits += 1;
        if (this.metrics) this.metrics.incrementCounter('lsm_cache_hit');
        return entry.block;
    }

    /**
     * Insert or update a block in the cache, evicting least-recently-used entries as needed.
     * Oversized blocks larger than total capacity are skipped so a single block cannot thrash the cache.
     * @param {string} filePath - SSTable file path
     * @param {number} offset - Block file offset
     * @param {any} block - Decoded block entries
     * @param {number} [sizeBytes] - Estimated memory footprint in bytes
     * @returns {boolean} True if stored in cache, false if skipped
     */
    put(filePath, offset, block, sizeBytes) {
        if (this.capacityBytes <= 0) {
            return false;
        }

        const entrySize = Number.isFinite(sizeBytes) && sizeBytes > 0
            ? Math.ceil(sizeBytes)
            : BlockCache.estimateBlockSize(block);

        if (entrySize > this.capacityBytes) {
            return false;
        }

        const cacheKey = `${filePath}:${offset}`;
        const existing = this._map.get(cacheKey);
        if (existing !== undefined) {
            this._currentSize -= existing.sizeBytes;
            this._map.delete(cacheKey);
        }

        while (this._currentSize + entrySize > this.capacityBytes && this._map.size > 0) {
            const oldest = this._map.entries().next().value;
            if (!oldest) break;
            const [lruKey, lruEntry] = oldest;
            this._map.delete(lruKey);
            this._currentSize -= lruEntry.sizeBytes;
            this.evictions += 1;

            const keysForFile = this._fileKeys.get(lruEntry.filePath);
            if (keysForFile) {
                keysForFile.delete(lruKey);
                if (keysForFile.size === 0) {
                    this._fileKeys.delete(lruEntry.filePath);
                }
            }
        }

        this._map.set(cacheKey, { filePath, block, sizeBytes: entrySize });
        let fileSet = this._fileKeys.get(filePath);
        if (!fileSet) {
            fileSet = new Set();
            this._fileKeys.set(filePath, fileSet);
        }
        fileSet.add(cacheKey);
        this._currentSize += entrySize;
        return true;
    }

    /**
     * Evict all cached blocks belonging to an SSTable file (called on close/deletion).
     * @param {string} filePath - SSTable file path
     * @returns {number} Number of blocks removed
     */
    evict(filePath) {
        const keys = this._fileKeys.get(filePath);
        if (!keys || keys.size === 0) {
            return 0;
        }
        let removed = 0;
        for (const cacheKey of keys) {
            const entry = this._map.get(cacheKey);
            if (entry !== undefined) {
                this._map.delete(cacheKey);
                this._currentSize -= entry.sizeBytes;
                this.evictions += 1;
                removed += 1;
            }
        }
        this._fileKeys.delete(filePath);
        return removed;
    }

    /**
     * Remove all entries from the cache.
     */
    clear() {
        this._map.clear();
        this._fileKeys.clear();
        this._currentSize = 0;
    }

    /**
     * Reset hit, miss, and eviction counters.
     */
    resetStats() {
        this.hits = 0;
        this.misses = 0;
        this.evictions = 0;
    }

    /**
     * Current total cached byte footprint.
     * @returns {number}
     */
    get size() {
        return this._currentSize;
    }

    /**
     * Current number of cached blocks.
     * @returns {number}
     */
    get count() {
        return this._map.size;
    }

    /**
     * Configured maximum capacity in bytes.
     * @returns {number}
     */
    get capacity() {
        return this.capacityBytes;
    }

    /**
     * Cache hit ratio in `[0, 1]`.
     * @returns {number}
     */
    get hitRate() {
        const total = this.hits + this.misses;
        return total === 0 ? 0 : this.hits / total;
    }

    /**
     * Return a snapshot of cache counters and utilization.
     * @returns {{ hits: number, misses: number, evictions: number, hitRate: number, sizeBytes: number, capacityBytes: number, blockCount: number }}
     */
    getStats() {
        return {
            hits: this.hits,
            misses: this.misses,
            evictions: this.evictions,
            hitRate: this.hitRate,
            sizeBytes: this._currentSize,
            capacityBytes: this.capacityBytes,
            blockCount: this._map.size
        };
    }
}
