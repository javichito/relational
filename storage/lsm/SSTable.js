import path from 'path';
import { BloomFilter, BLOOM_VERSION_V1, BLOOM_VERSION_V2 } from './BloomFilter.js';
import { decode as binaryDecode, isBlobRef } from './BinaryCodec.js';
import { parseSstId } from './VersionSet.js';
import { BlockCache } from './BlockCache.js';
import { defaultRealEnv } from '../../utils/env/index.js';
import {
    crc32,
    CorruptionError,
    SSTABLE_LEGACY_FOOTER_SIZE,
    SSTABLE_VERSIONED_FOOTER_SIZE,
    SSTABLE_FORMAT_V1,
    SSTABLE_FORMAT_V2,
    SSTABLE_FORMAT_V3,
    SSTABLE_MIN_SUPPORTED_VERSION,
    SSTABLE_MAX_SUPPORTED_VERSION,
    SSTABLE_FLAG_BLOOM_V2,
    SSTABLE_DATA_BLOCK_TRAILER_SIZE,
    decodeSstableFooter,
    verifySectionChecksum,
    UnsupportedFormatVersionError
} from './FormatVersion.js';
import { decompressBlock } from './BlockCompression.js';

const UNCOMPRESSED_BYTES_SYM = Symbol('uncompressedBytes');

export { CorruptionError };

/**
 * Immutable sorted string table on disk with reference-counted reader safety
 * so background compaction never closes or unlinks a file while scans/gets read it.
 */
export class SSTable {
    /**
     * @param {string} filePath - Absolute or relative path to the `.sst` file
     * @param {number|null} [id=null] - Numeric SSTable ID (inferred from filename if omitted)
     * @param {import('./BlobFile.js').BlobStore|null} [blobStore=null] - Optional blob store for dereferencing out-of-line values
     * @param {BlockCache|null} [blockCache=null] - Optional shared LRU block cache
     * @param {Object|null} [meta=null] - Optional persisted level/key-range metadata from VersionSet
     * @param {import('./Metrics.js').LSMMetrics|null} [metrics=null] - Optional metrics collector
     * @param {import('./FdCache.js').FdCache|null} [fdCache=null] - Optional shared LRU file-descriptor cache
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv|null} [env=null] - Runtime environment
     */
    constructor(filePath, id = null, blobStore = null, blockCache = null, meta = null, metrics = null, fdCache = null, env = null) {
        this.filePath = filePath;
        this.id = id ?? parseSstId(path.basename(filePath));
        this.blobStore = blobStore;
        this.blockCache = blockCache;
        this.metrics = metrics;
        this.fdCache = fdCache;
        this.env = env || fdCache?.env || blobStore?.env || defaultRealEnv;
        this._fdCacheKey = `sst:${path.resolve(filePath)}`;
        this.level = Number.isInteger(meta?.level) && meta.level >= 0 ? meta.level : 0;
        this.minKey = typeof meta?.minKey === 'string' ? meta.minKey : null;
        this.maxKey = typeof meta?.maxKey === 'string' ? meta.maxKey : null;
        this.fileSize = Number.isFinite(meta?.fileSize) && meta.fileSize >= 0 ? meta.fileSize : 0;
        this.blobBytes = (meta?.blobBytes && typeof meta.blobBytes === 'object' && !Array.isArray(meta.blobBytes))
            ? { ...meta.blobBytes }
            : null;
        this.mtimeMs = null;
        /** @type {import('node:fs/promises').FileHandle|null} */
        this.fd = null;
        this._isOpen = false;
        this._closed = false;
        this.index = [];
        this.bloom = null;
        /** @type {number|null} */
        this.formatVersion = null;
        this.formatFlags = 0;
        this.refCount = 0;
        this.markedForDeletion = false;
        this._deletionPromise = null;
        this._resolveDeletion = null;
        this._rejectDeletion = null;
        this._cleanupStarted = false;
        this._deleted = false;
        this._closePromise = null;
    }

    /**
     * Open the SSTable file and load its footer, sparse block index, and bloom filter.
     */
    async open() {
        const loadMetadata = async (handle) => {
            const stats = await handle.stat();
            const fileSize = stats.size;
            this.mtimeMs = stats.mtimeMs;
            if (fileSize < SSTABLE_LEGACY_FOOTER_SIZE) {
                throw new Error(`SSTable too small/corrupt: ${this.filePath}`);
            }

            // Read enough trailing bytes to cover either legacy v1 (24B) or versioned v2 (32B) footers.
            const tailLen = Math.min(fileSize, SSTABLE_VERSIONED_FOOTER_SIZE);
            const tailBuf = await this._readExactWithHandle(handle, tailLen, fileSize - tailLen);
            const {
                version,
                flags,
                indexOffset,
                bloomOffset,
                footerSize
            } = decodeSstableFooter(tailBuf, fileSize, this.filePath);

            this.formatVersion = version;
            this.formatFlags = flags;

            if (
                indexOffset < 0 ||
                bloomOffset < indexOffset ||
                bloomOffset > fileSize - footerSize
            ) {
                throw new Error(`Corrupt SSTable footer offsets in ${this.filePath}`);
            }

            const indexLen = bloomOffset - indexOffset;
            const rawIndexBuf = await this._readExactWithHandle(handle, indexLen, indexOffset);
            const indexBuf = version >= SSTABLE_FORMAT_V3
                ? verifySectionChecksum(rawIndexBuf, this.filePath, indexOffset, 'index block')
                : rawIndexBuf;
            this.index = SSTable._decodeIndexForVersion(version, indexBuf, this.filePath);

            const bloomLen = fileSize - footerSize - bloomOffset;
            const rawBloomBuf = await this._readExactWithHandle(handle, bloomLen, bloomOffset);
            const bloomBuf = version >= SSTABLE_FORMAT_V3
                ? verifySectionChecksum(rawBloomBuf, this.filePath, bloomOffset, 'bloom filter')
                : rawBloomBuf;
            const bloomVersion = (flags & SSTABLE_FLAG_BLOOM_V2) ? BLOOM_VERSION_V2 : BLOOM_VERSION_V1;
            this.bloom = BloomFilter.deserialize(bloomBuf, { version: bloomVersion });

            this.fileSize = fileSize;
            if (this.index.length > 0) {
                if (this.maxKey === null) {
                    this.maxKey = this.index[this.index.length - 1].key;
                }
                if (this.minKey === null) {
                    try {
                        const firstBlock = await this._readBlockFromDisk(
                            this.index[0].offset,
                            this.index[0].length,
                            handle
                        );
                        this.minKey = firstBlock.length > 0 ? firstBlock[0].key : null;
                    } catch {
                        // Defer data-block corruption reporting to explicit readBlock()/verifyChecksums() calls.
                    }
                }
            }
        };

        if (this.fdCache) {
            try {
                await this.fdCache.withHandle(this._fdCacheKey, this.filePath, loadMetadata);
                this._isOpen = true;
                this._closed = false;
            } catch (err) {
                this._isOpen = false;
                await this.fdCache.evict(this._fdCacheKey).catch(() => {});
                throw err;
            }
            return;
        }

        this.fd = await this.env.fs.open(this.filePath, 'r');
        try {
            await loadMetadata(this.fd);
            this._isOpen = true;
            this._closed = false;
        } catch (err) {
            this._isOpen = false;
            if (this.fd) {
                await this.fd.close().catch(() => {});
                this.fd = null;
            }
            throw err;
        }
    }

    /**
     * Read exactly `length` bytes from an already-open file handle, looping across POSIX short reads.
     * @param {import('node:fs/promises').FileHandle} handle
     * @param {number} length
     * @param {number} position
     * @returns {Promise<Buffer>}
     * @private
     */
    async _readExactWithHandle(handle, length, position) {
        const buffer = Buffer.alloc(length);
        let totalRead = 0;
        while (totalRead < length) {
            // eslint-disable-next-line no-await-in-loop
            const { bytesRead } = await handle.read(
                buffer,
                totalRead,
                length - totalRead,
                position + totalRead
            );
            if (bytesRead === 0) {
                throw new Error(
                    `Unexpected EOF reading SSTable ${this.filePath} at offset ${position + totalRead} (expected ${length} bytes, got ${totalRead})`
                );
            }
            totalRead += bytesRead;
        }
        return buffer;
    }

    /**
     * Read exactly `length` bytes starting at `position`, looping across POSIX short reads
     * and transparently acquiring/re-opening a pinned descriptor when backed by `FdCache`.
     * @param {number} length
     * @param {number} position
     * @param {import('node:fs/promises').FileHandle|null} [handleOverride=null]
     * @returns {Promise<Buffer>}
     */
    async _readExact(length, position, handleOverride = null) {
        if (handleOverride) {
            return this._readExactWithHandle(handleOverride, length, position);
        }
        if (this.fdCache) {
            if (this._closed || !this._isOpen) {
                throw new Error(`SSTable is closed: ${this.filePath}`);
            }
            return this.fdCache.withHandle(
                this._fdCacheKey,
                this.filePath,
                (handle) => this._readExactWithHandle(handle, length, position)
            );
        }
        if (!this.fd) {
            throw new Error(`SSTable is closed: ${this.filePath}`);
        }
        return this._readExactWithHandle(this.fd, length, position);
    }

    /**
     * Deserialize the sparse block index buffer into block metadata entries.
     * @param {Buffer} buffer
     * @returns {Array<{ key: string, offset: number, length: number }>}
     */
    static deserializeIndex(buffer) {
        if (buffer.length < 4) {
            throw new Error('Corrupt SSTable index block: truncated count');
        }
        const index = [];
        let offset = 0;
        const count = buffer.readUInt32BE(offset);
        offset += 4;

        for (let i = 0; i < count; i++) {
            if (offset + 16 > buffer.length) {
                throw new Error('Corrupt SSTable index block: truncated entry metadata');
            }
            const keyLen = buffer.readUInt32BE(offset);
            const blockOffset = Number(buffer.readBigUInt64BE(offset + 4));
            const blockLen = buffer.readUInt32BE(offset + 12);
            offset += 16;

            if (offset + keyLen > buffer.length) {
                throw new Error('Corrupt SSTable index block: truncated key');
            }
            const key = buffer.subarray(offset, offset + keyLen).toString();
            offset += keyLen;

            index.push({ key, offset: blockOffset, length: blockLen });
        }
        return index;
    }

    /**
     * Increment reader reference count so compaction defers closing/unlinking this file.
     */
    acquire() {
        if (this.markedForDeletion || this._deleted) {
            throw new Error(`Cannot acquire SSTable marked for deletion: ${this.filePath}`);
        }
        this.refCount += 1;
    }

    /**
     * Decrement reader reference count and execute deferred close+unlink once zero.
     */
    release() {
        if (this.refCount <= 0) {
            return;
        }
        this.refCount -= 1;
        if (this.refCount === 0 && this.markedForDeletion) {
            this._cleanupPendingDeletion();
        }
    }

    /**
     * Schedule this SSTable for close and unlink as soon as all active readers release it.
     * @returns {Promise<void>} Resolves once the file has been closed and unlinked
     */
    markForDeletion() {
        this.markedForDeletion = true;
        if (!this._deletionPromise) {
            this._deletionPromise = new Promise((resolve, reject) => {
                this._resolveDeletion = resolve;
                this._rejectDeletion = reject;
            });
            // Prevent unhandled rejections if the caller tracks deletion asynchronously
            this._deletionPromise.catch(() => {});
        }
        if (this.refCount === 0) {
            this._cleanupPendingDeletion();
        }
        return this._deletionPromise;
    }

    _cleanupPendingDeletion() {
        if (this._cleanupStarted) {
            return this._deletionPromise;
        }
        this._cleanupStarted = true;
        (async () => {
            try {
                await this.close();
                if (!this._deleted) {
                    this._deleted = true;
                    try {
                        await this.env.fs.unlink(this.filePath);
                    } catch (err) {
                        if (err.code !== 'ENOENT') {
                            throw err;
                        }
                    }
                }
                if (this._resolveDeletion) {
                    this._resolveDeletion();
                }
            } catch (err) {
                console.error(`Failed to delete retired SSTable ${this.filePath}:`, err);
                if (this._rejectDeletion) {
                    this._rejectDeletion(err);
                }
            }
        })();
        return this._deletionPromise;
    }

    /**
     * Point-lookup a key in this SSTable.
     * Returns `undefined` when absent so callers can distinguish a stored `null` value from a miss.
     * @param {string} key
     * @param {Object} [options]
     * @param {boolean} [options.resolveBlobs=true] - Dereference out-of-line BlobRefs into values
     * @param {Map<number, import('./BlobFile.js').BlobFile>|null} [options.blobSnapshot=null] - Pre-acquired BlobFile handles
     * @returns {Promise<any>}
     */
    async get(key, options = {}) {
        const { resolveBlobs = true, blobSnapshot = null } = options;
        if (this.index.length === 0) {
            return undefined;
        }
        if (!this.bloom.mightContain(key)) {
            if (this.metrics) this.metrics.incrementCounter('lsm_bloom_negative');
            return undefined;
        }
        if (this.metrics) this.metrics.incrementCounter('lsm_bloom_positive');

        // Index entry `key` is the last key in each block; locate the first block with entry.key >= key.
        let low = 0;
        let high = this.index.length - 1;
        let blockIndex = -1;

        while (low <= high) {
            const mid = (low + high) >>> 1;
            if (this.index[mid].key >= key) {
                blockIndex = mid;
                high = mid - 1;
            } else {
                low = mid + 1;
            }
        }

        if (blockIndex === -1) {
            return undefined;
        }

        const block = await this.readBlock(this.index[blockIndex].offset, this.index[blockIndex].length);
        const match = block.find(entry => entry.key === key);
        if (!match) {
            return undefined;
        }

        if (resolveBlobs && isBlobRef(match.value)) {
            if (!this.blobStore) {
                throw new Error(`Cannot resolve BlobRef in ${this.filePath} without a BlobStore`);
            }
            return await this.blobStore.readValue(match.value, blobSnapshot);
        }
        return match.value;
    }

    static _decodeIndexForVersion(version, buffer, filePath = '<sstable>') {
        if (version === SSTABLE_FORMAT_V1 || version === SSTABLE_FORMAT_V2 || version === SSTABLE_FORMAT_V3) {
            return SSTable.deserializeIndex(buffer);
        }
        throw new UnsupportedFormatVersionError(
            'SSTable',
            filePath,
            version,
            SSTABLE_MIN_SUPPORTED_VERSION,
            SSTABLE_MAX_SUPPORTED_VERSION
        );
    }

    static _decodeBlockForVersion(version, buffer, filePath, blockOffset = 0) {
        if (version !== SSTABLE_FORMAT_V1 && version !== SSTABLE_FORMAT_V2 && version !== SSTABLE_FORMAT_V3) {
            throw new UnsupportedFormatVersionError(
                'SSTable',
                filePath,
                version,
                SSTABLE_MIN_SUPPORTED_VERSION,
                SSTABLE_MAX_SUPPORTED_VERSION
            );
        }

        let payload = buffer;
        if (version >= SSTABLE_FORMAT_V3) {
            if (buffer.length < 4 + SSTABLE_DATA_BLOCK_TRAILER_SIZE) {
                const err = new CorruptionError(
                    filePath,
                    blockOffset,
                    null,
                    null,
                    'data block',
                    `truncated v3 block (${buffer.length} bytes)`
                );
                console.error(err.message);
                throw err;
            }

            const expectedCrc = buffer.readUInt32BE(buffer.length - 4);
            const actualCrc = crc32(buffer.subarray(0, buffer.length - 4));
            if (expectedCrc !== actualCrc) {
                const err = new CorruptionError(filePath, blockOffset, expectedCrc, actualCrc, 'data block');
                console.error(err.message);
                throw err;
            }

            const blockType = buffer.readUInt8(buffer.length - SSTABLE_DATA_BLOCK_TRAILER_SIZE);
            const rawPayload = buffer.subarray(0, buffer.length - SSTABLE_DATA_BLOCK_TRAILER_SIZE);
            payload = decompressBlock(rawPayload, blockType, filePath, blockOffset);
        }

        const entries = [];
        let pos = 0;
        const count = payload.readUInt32BE(pos);
        pos += 4;

        for (let i = 0; i < count; i++) {
            if (pos + 8 > payload.length) {
                throw new Error(`Corrupt SSTable block in ${filePath}: truncated entry header at pos ${pos}`);
            }
            const keyLen = payload.readUInt32BE(pos);
            const valLen = payload.readUInt32BE(pos + 4);
            pos += 8;

            if (pos + keyLen + valLen > payload.length) {
                throw new Error(`Corrupt SSTable block in ${filePath}: entry exceeds block bounds at pos ${pos}`);
            }

            const key = payload.subarray(pos, pos + keyLen).toString();
            pos += keyLen;
            const valBuf = payload.subarray(pos, pos + valLen);
            pos += valLen;

            let value = null;
            try {
                value = binaryDecode(valBuf);
            } catch (e) {
                throw new Error(`CRITICAL: Failed to decode value in SSTable ${filePath} at pos ${pos}. Data corruption possible. Error: ${e.message}`);
            }

            entries.push({ key, value });
        }
        entries[UNCOMPRESSED_BYTES_SYM] = payload.length;
        return entries;
    }

    /**
     * Read and decode a full data block at the given file offset and byte length.
     * Serves hits from `this.blockCache` unless `options.skipCache` is set.
     * @param {number} offset
     * @param {number} length
     * @param {Object} [options]
     * @param {boolean} [options.skipCache=false] - Bypass block cache and read directly from disk
     * @returns {Promise<Array<{ key: string, value: any }>>}
     */
    async readBlock(offset, length, options = {}) {
        const skipCache = Boolean(options?.skipCache);
        if (this.blockCache && !skipCache) {
            const cached = this.blockCache.get(this.filePath, offset);
            if (cached !== null) {
                if (this.metrics) this.metrics.incrementCounter('lsm_cache_hit');
                return cached;
            }
            if (this.metrics) this.metrics.incrementCounter('lsm_cache_miss');
        }

        const entries = await this._readBlockFromDisk(offset, length);

        // Guard against populating the cache after close() or retirement began during disk I/O.
        if (this.blockCache && !skipCache && this._isOpen && !this._closed && !this.markedForDeletion) {
            const uncompressedBytes = entries[UNCOMPRESSED_BYTES_SYM] ?? length;
            const sizeBytes = BlockCache.estimateBlockSize(entries, uncompressedBytes);
            this.blockCache.put(this.filePath, offset, entries, sizeBytes);
        }

        return entries;
    }

    /**
     * Read, verify (for v3+), and decode a data block directly from disk.
     * @param {number} offset
     * @param {number} length
     * @param {import('node:fs/promises').FileHandle|null} [handleOverride=null]
     * @returns {Promise<ReadonlyArray<{ key: string, value: any }>>}
     */
    async _readBlockFromDisk(offset, length, handleOverride = null) {
        if (length < 4) {
            throw new Error(`Corrupt SSTable block length ${length} in ${this.filePath}`);
        }
        const buffer = await this._readExact(length, offset, handleOverride);
        const version = this.formatVersion ?? SSTABLE_FORMAT_V1;
        const entries = SSTable._decodeBlockForVersion(version, buffer, this.filePath, offset);
        return Object.freeze(entries);
    }

    /**
     * Read and verify checksums of every data block in this SSTable directly from disk.
     * Throws `CorruptionError` on the first corrupted block encountered.
     * @returns {Promise<number>} Number of verified data blocks
     */
    async verifyChecksums() {
        for (const entry of this.index) {
            // eslint-disable-next-line no-await-in-loop
            await this.readBlock(entry.offset, entry.length, { skipCache: true });
        }
        return this.index.length;
    }

    /**
     * Async range iterator over `[startKey, endKey)`.
     * Immediately exits without reading any blocks when `startKey` exceeds the final block's max key.
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     * @param {Object} [options]
     * @param {boolean} [options.resolveBlobs=true] - Dereference out-of-line BlobRefs into values
     * @param {Map<number, import('./BlobFile.js').BlobFile>|null} [options.blobSnapshot=null] - Pre-acquired BlobFile handles
     * @yields {{ key: string, value: any }}
     */
    async *iterator(startKey, endKey, options = {}) {
        const { resolveBlobs = true, blobSnapshot = null } = options;
        if (this.index.length === 0) {
            return;
        }

        let startIndexIdx = 0;
        if (startKey) {
            // Fast-exit when startKey falls past the final block so we avoid scanning from block 0
            if (startKey > this.index[this.index.length - 1].key) {
                return;
            }

            let low = 0;
            let high = this.index.length - 1;
            startIndexIdx = this.index.length;
            while (low <= high) {
                const mid = (low + high) >>> 1;
                if (this.index[mid].key >= startKey) {
                    startIndexIdx = mid;
                    high = mid - 1;
                } else {
                    low = mid + 1;
                }
            }
            if (startIndexIdx >= this.index.length) {
                return;
            }
        }

        for (let i = startIndexIdx; i < this.index.length; i++) {
            // eslint-disable-next-line no-await-in-loop
            const block = await this.readBlock(this.index[i].offset, this.index[i].length);
            for (const entry of block) {
                if (startKey && entry.key < startKey) continue;
                if (endKey && entry.key >= endKey) return;
                if (resolveBlobs && isBlobRef(entry.value)) {
                    if (!this.blobStore) {
                        throw new Error(`Cannot resolve BlobRef in ${this.filePath} without a BlobStore`);
                    }
                    // eslint-disable-next-line no-await-in-loop
                    yield { key: entry.key, value: await this.blobStore.readValue(entry.value, blobSnapshot) };
                } else {
                    yield entry;
                }
            }
        }
    }

    /**
     * Reverse async range iterator over `[startKey, endKey)` yielding entries from highest key to lowest.
     * Binary-searches the block index to start directly at the last block that can overlap `endKey`.
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     * @param {Object} [options]
     * @param {boolean} [options.resolveBlobs=true] - Dereference out-of-line BlobRefs into values
     * @param {Map<number, import('./BlobFile.js').BlobFile>|null} [options.blobSnapshot=null] - Pre-acquired BlobFile handles
     * @yields {{ key: string, value: any }}
     */
    async *reverseIterator(startKey, endKey, options = {}) {
        const { resolveBlobs = true, blobSnapshot = null } = options;
        if (this.index.length === 0) {
            return;
        }
        if (startKey && startKey > this.index[this.index.length - 1].key) {
            return;
        }

        let endIndexIdx = this.index.length - 1;
        if (endKey) {
            let low = 0;
            let high = this.index.length - 1;
            let firstGe = this.index.length;
            while (low <= high) {
                const mid = (low + high) >>> 1;
                if (this.index[mid].key >= endKey) {
                    firstGe = mid;
                    high = mid - 1;
                } else {
                    low = mid + 1;
                }
            }
            endIndexIdx = firstGe < this.index.length ? firstGe : this.index.length - 1;
        }

        for (let i = endIndexIdx; i >= 0; i--) {
            // eslint-disable-next-line no-await-in-loop
            const block = await this.readBlock(this.index[i].offset, this.index[i].length);
            for (let j = block.length - 1; j >= 0; j--) {
                const entry = block[j];
                if (endKey && entry.key >= endKey) continue;
                if (startKey && entry.key < startKey) return;
                if (resolveBlobs && isBlobRef(entry.value)) {
                    if (!this.blobStore) {
                        throw new Error(`Cannot resolve BlobRef in ${this.filePath} without a BlobStore`);
                    }
                    // eslint-disable-next-line no-await-in-loop
                    yield { key: entry.key, value: await this.blobStore.readValue(entry.value, blobSnapshot) };
                } else {
                    yield entry;
                }
            }
        }
    }

    /**
     * Evict cached blocks and close the underlying file descriptor (idempotent across concurrent callers).
     */
    async close() {
        this._closed = true;
        this._isOpen = false;
        if (this.blockCache) {
            this.blockCache.evict(this.filePath);
        }
        if (this._closePromise) {
            return this._closePromise;
        }
        if (this.fdCache) {
            this._closePromise = this.fdCache.evict(this._fdCacheKey).finally(() => {
                this._closePromise = null;
            });
            return this._closePromise;
        }
        if (!this.fd) {
            return;
        }
        const handle = this.fd;
        this.fd = null;
        this._closePromise = handle.close().finally(() => {
            this._closePromise = null;
        });
        return this._closePromise;
    }
}
