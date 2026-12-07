import { defaultRealEnv } from '../../utils/env/index.js';

export const DEFAULT_MAX_OPEN_FILES = 256;

/**
 * Bounded LRU file-descriptor cache shared across LSM SSTables and BlobFiles.
 * Active reads pin handles via reference counting so LRU eviction never closes
 * an in-use descriptor (`EBADF`), while idle handles are evicted and closed cleanly
 * to keep process open file descriptors bounded under `maxOpenFiles`.
 */
export class FdCache {
    /**
     * @param {number} [maxOpenFiles=DEFAULT_MAX_OPEN_FILES] - Maximum idle+active cached descriptors (>= 1)
     * @param {Object} [options={}]
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(maxOpenFiles = DEFAULT_MAX_OPEN_FILES, options = {}) {
        if (typeof maxOpenFiles !== 'number' || !Number.isSafeInteger(maxOpenFiles) || maxOpenFiles < 1) {
            throw new RangeError(
                `Invalid maxOpenFiles value "${maxOpenFiles}": expected a positive integer >= 1`
            );
        }
        this.maxOpenFiles = maxOpenFiles;
        this.env = options.env || defaultRealEnv;
        /** @type {Map<string, Object>} Insertion-ordered map acting as LRU (oldest first, MRU last) */
        this._entries = new Map();
        /** @type {Set<Promise<void>>} In-flight descriptor close operations */
        this._closing = new Set();

        this.hits = 0;
        this.misses = 0;
        this.evictions = 0;
        this.opens = 0;
        this.closes = 0;
    }

    /**
     * Current number of entries tracked in the LRU cache.
     * @returns {number}
     */
    get size() {
        return this._entries.size;
    }

    /**
     * Acquire a pinned read-only `FileHandle` for `(key, filePath)`.
     * Callers MUST invoke the returned `release()` function in a `finally` block.
     * @param {string} key - Stable cache key identifying the immutable file
     * @param {string} filePath - Filesystem path to open on cache miss
     * @returns {Promise<{ handle: import('node:fs/promises').FileHandle, release: () => void }>}
     */
    async acquire(key, filePath) {
        let entry = this._entries.get(key);
        if (entry && !entry.pendingClose) {
            this._touch(key, entry);
            entry.pins += 1;
            this.hits += 1;
            return this._awaitOpenAndWrap(entry);
        }

        this.misses += 1;
        if (this._entries.size >= this.maxOpenFiles) {
            await this._evictIdleToFit(this.maxOpenFiles - 1);
            // Re-check after awaiting async eviction in case another reader opened the same key concurrently.
            entry = this._entries.get(key);
            if (entry && !entry.pendingClose) {
                this._touch(key, entry);
                entry.pins += 1;
                return this._awaitOpenAndWrap(entry);
            }
        }

        entry = {
            key,
            filePath,
            handle: null,
            openPromise: null,
            pins: 1,
            pendingClose: false,
            closingStarted: false,
            closePromise: null,
            _resolveClose: null
        };
        this._entries.set(key, entry);

        entry.openPromise = this.env.fs.open(filePath, 'r').then(
            (handle) => {
                entry.handle = handle;
                entry.openPromise = null;
                this.opens += 1;
                return handle;
            },
            (err) => {
                entry.openPromise = null;
                if (this._entries.get(key) === entry) {
                    this._entries.delete(key);
                }
                throw err;
            }
        );

        return this._awaitOpenAndWrap(entry);
    }

    /**
     * Acquire a pinned file descriptor, run `fn(handle)`, and guarantee unpinning in `finally`.
     * @template T
     * @param {string} key - Stable cache key
     * @param {string} filePath - Filesystem path to open on miss
     * @param {(handle: import('node:fs/promises').FileHandle) => Promise<T>} fn - Read callback
     * @returns {Promise<T>}
     */
    async withHandle(key, filePath, fn) {
        const { handle, release } = await this.acquire(key, filePath);
        try {
            return await fn(handle);
        } finally {
            release();
        }
    }

    /**
     * Evict a specific file key from the cache and close its underlying descriptor once all active pins release.
     * Must be awaited before unlinking retired SSTable or BlobFile paths.
     * @param {string} key - Cache key to evict
     * @returns {Promise<void>}
     */
    async evict(key) {
        const entry = this._entries.get(key);
        if (!entry) {
            return;
        }
        this._entries.delete(key);
        entry.pendingClose = true;

        if (entry.openPromise) {
            await entry.openPromise.catch(() => null);
        }

        if (entry.pins === 0) {
            await this._closeEntryHandle(entry);
            return;
        }

        if (!entry.closePromise) {
            entry.closePromise = new Promise((resolve) => {
                entry._resolveClose = resolve;
            });
        }
        await entry.closePromise;
    }

    /**
     * Evict and close every cached file descriptor and wait for all pending closes to settle.
     * @returns {Promise<void>}
     */
    async closeAll() {
        const keys = [...this._entries.keys()];
        if (keys.length > 0) {
            await Promise.allSettled(keys.map((k) => this.evict(k)));
        }
        if (this._closing.size > 0) {
            await Promise.allSettled([...this._closing]);
        }
    }

    /**
     * Return snapshot cache metrics for diagnostics and testing.
     * @returns {{ maxOpenFiles: number, openCount: number, pinnedCount: number, hits: number, misses: number, evictions: number, opens: number, closes: number }}
     */
    getStats() {
        let openCount = 0;
        let pinnedCount = 0;
        for (const entry of this._entries.values()) {
            if (entry.handle) openCount += 1;
            if (entry.pins > 0) pinnedCount += 1;
        }
        return {
            maxOpenFiles: this.maxOpenFiles,
            openCount,
            pinnedCount,
            hits: this.hits,
            misses: this.misses,
            evictions: this.evictions,
            opens: this.opens,
            closes: this.closes
        };
    }

    /**
     * @private
     */
    _touch(key, entry) {
        this._entries.delete(key);
        this._entries.set(key, entry);
    }

    /**
     * @private
     */
    async _awaitOpenAndWrap(entry) {
        let handle = entry.handle;
        if (!handle && entry.openPromise) {
            try {
                handle = await entry.openPromise;
            } catch (err) {
                this._unpin(entry);
                throw err;
            }
        }
        if (!handle) {
            this._unpin(entry);
            throw new Error(`Failed to open cached file descriptor: ${entry.filePath}`);
        }

        let released = false;
        const release = () => {
            if (released) return;
            released = true;
            this._unpin(entry);
        };
        return { handle, release };
    }

    /**
     * @private
     */
    _unpin(entry) {
        if (entry.pins > 0) {
            entry.pins -= 1;
        }
        if (entry.pins === 0) {
            if (entry.pendingClose) {
                this._closeEntryHandle(entry);
            } else if (this._entries.size > this.maxOpenFiles) {
                this._evictIdleToFit(this.maxOpenFiles);
            }
        }
    }

    /**
     * @private
     */
    _evictIdleToFit(targetMax) {
        const closePromises = [];
        for (const [k, entry] of this._entries) {
            if (this._entries.size <= targetMax) {
                break;
            }
            if (entry.pins === 0 && !entry.openPromise) {
                this._entries.delete(k);
                entry.pendingClose = true;
                this.evictions += 1;
                closePromises.push(this._closeEntryHandle(entry));
            }
        }
        return closePromises.length > 0 ? Promise.allSettled(closePromises) : Promise.resolve();
    }

    /**
     * @private
     */
    _closeEntryHandle(entry) {
        if (entry.closingStarted) {
            return entry.closePromise || Promise.resolve();
        }
        entry.closingStarted = true;
        const handle = entry.handle;
        entry.handle = null;
        if (!handle) {
            if (entry._resolveClose) {
                const resolve = entry._resolveClose;
                entry._resolveClose = null;
                resolve();
            }
            return Promise.resolve();
        }

        const closeOp = handle.close()
            .catch(() => {})
            .finally(() => {
                this.closes += 1;
                this._closing.delete(closeOp);
                if (entry._resolveClose) {
                    const resolve = entry._resolveClose;
                    entry._resolveClose = null;
                    resolve();
                }
            });
        this._closing.add(closeOp);
        if (!entry.closePromise) {
            entry.closePromise = closeOp;
        }
        return closeOp;
    }
}
