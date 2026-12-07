import path from 'path';
import zlib from 'node:zlib';
import { decode as binaryDecode, BlobRef, isBlobRef } from './BinaryCodec.js';
import { fsyncDirectory } from './VersionSet.js';
import { defaultRealEnv } from '../../utils/env/index.js';

export { BlobRef, isBlobRef };

export const BLOB_MAGIC = 0x424C4F42564C4F47n; // "BLOBVLOG"
export const BLOB_VERSION = 1;
export const BLOB_HEADER_SIZE = 16;
export const BLOB_RECORD_HEADER_SIZE = 13;
export const BLOB_FLAG_COMPRESSED = 0x01;

// Skip compression when deflate does not achieve at least 10% savings to avoid CPU overhead on pre-compressed data.
const COMPRESSION_SAVINGS_RATIO = 0.9;

/**
 * Format a numeric blob file ID into its canonical filename (zero-padded to at least 6 digits).
 * Numeric comparison must still be used for ordering so IDs >= 1,000,000 sort correctly.
 * @param {number} id - Positive integer blob file ID
 * @returns {string}
 */
export function formatBlobFilename(id) {
    return `${String(id).padStart(6, '0')}.blob`;
}

/**
 * Extract the numeric blob ID from a filename like `000042.blob` or `1000000.blob`.
 * Returns null if the filename does not match the numeric `.blob` naming format.
 * @param {string} filename - Basename of a file in the LSM directory
 * @returns {number|null}
 */
export function parseBlobId(filename) {
    const match = /^(\d+)\.blob$/.exec(filename);
    if (!match) {
        return null;
    }
    const parsed = Number(match[1]);
    return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : null;
}

async function writeAll(fd, buf) {
    let written = 0;
    while (written < buf.length) {
        // eslint-disable-next-line no-await-in-loop
        const { bytesWritten } = await fd.write(buf, written, buf.length - written, null);
        if (bytesWritten === 0) {
            throw new Error('Short write (0 bytes) while writing BlobFile');
        }
        written += bytesWritten;
    }
}

/**
 * Builds an immutable, CRC32-protected `.blob` file using write-to-temp, fsync,
 * atomic rename, and directory fsync so partial `.blob` files never become visible.
 */
export class BlobFileBuilder {
    /**
     * @param {string} filePath - Target `.blob` file path
     * @param {number} id - Monotonic numeric blob file ID
     * @param {Object} [options]
     * @param {boolean} [options.enableCompression=true] - Compress large values with fast deflate when beneficial
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(filePath, id, options = {}) {
        this.filePath = filePath;
        this.tmpPath = `${filePath}.tmp`;
        this.id = id;
        this.enableCompression = options.enableCompression !== false;
        this.env = options.env || defaultRealEnv;
        /** @type {import('node:fs/promises').FileHandle|null} */
        this.fd = null;
        this.offset = 0;
        this.recordCount = 0;
        this._finished = false;
    }

    /**
     * Open the temporary `.blob.tmp` file and write the 16-byte format header.
     */
    async open() {
        this.fd = await this.env.fs.open(this.tmpPath, 'w');
        try {
            const header = Buffer.alloc(BLOB_HEADER_SIZE);
            header.writeBigUInt64BE(BLOB_MAGIC, 0);
            header.writeUInt32BE(BLOB_VERSION, 8);
            header.writeUInt32BE(0, 12);
            await writeAll(this.fd, header);
            this.offset = BLOB_HEADER_SIZE;
        } catch (err) {
            await this.abort();
            throw err;
        }
    }

    /**
     * Append an already BinaryCodec-encoded value buffer to this `.blob` file,
     * applying adaptive TOAST compression and computing per-record CRC32.
     * @param {Buffer} rawBuf - BinaryCodec-encoded value buffer
     * @returns {Promise<BlobRef>} Pointer referencing the stored record
     */
    async append(rawBuf) {
        if (!this.fd || this._finished) {
            throw new Error(`BlobFileBuilder is not open: ${this.filePath}`);
        }

        const rawLen = rawBuf.length;
        let flags = 0;
        let payload = rawBuf;

        if (this.enableCompression && rawLen > 0) {
            const compressed = zlib.deflateRawSync(rawBuf, { level: 1 });
            if (compressed.length < Math.floor(rawLen * COMPRESSION_SAVINGS_RATIO)) {
                payload = compressed;
                flags = BLOB_FLAG_COMPRESSED;
            }
        }

        const header = Buffer.alloc(BLOB_RECORD_HEADER_SIZE);
        header.writeUInt8(flags, 0);
        header.writeUInt32BE(rawLen, 1);
        header.writeUInt32BE(payload.length, 5);
        const crc = zlib.crc32(payload, zlib.crc32(header.subarray(0, 9))) >>> 0;
        header.writeUInt32BE(crc, 9);

        await writeAll(this.fd, header);
        await writeAll(this.fd, payload);

        const recordOffset = this.offset;
        const recordLen = BLOB_RECORD_HEADER_SIZE + payload.length;
        this.offset += recordLen;
        this.recordCount += 1;

        return new BlobRef(this.id, recordOffset, recordLen, rawLen);
    }

    /**
     * Flush data to disk, atomically rename `.blob.tmp` to `.blob`, and fsync the parent directory.
     * @returns {Promise<{ id: number, filePath: string, fileSize: number, recordCount: number }>}
     */
    async finish() {
        if (!this.fd || this._finished) {
            throw new Error(`Cannot finish unopened BlobFileBuilder: ${this.filePath}`);
        }

        const handle = this.fd;
        this.fd = null;
        await handle.sync();
        await handle.close();

        await this.env.fs.rename(this.tmpPath, this.filePath);
        await fsyncDirectory(path.dirname(this.filePath), this.env);
        this._finished = true;

        return {
            id: this.id,
            filePath: this.filePath,
            fileSize: this.offset,
            recordCount: this.recordCount
        };
    }

    /**
     * Close and discard the incomplete `.blob.tmp` artifact on failure.
     */
    async abort() {
        if (this.fd) {
            const handle = this.fd;
            this.fd = null;
            await handle.close().catch(() => {});
        }
        if (!this._finished) {
            await this.env.fs.unlink(this.tmpPath).catch(() => {});
        }
    }
}

/**
 * Immutable out-of-line blob storage file with reference-counted reader safety
 * so background compaction GC never closes or unlinks a file while scans/gets read it.
 */
export class BlobFile {
    /**
     * @param {string} filePath - Path to the `.blob` file
     * @param {number|null} [id=null] - Numeric blob ID (inferred from filename if omitted)
     * @param {import('./FdCache.js').FdCache|null} [fdCache=null] - Optional shared LRU file-descriptor cache
     * @param {Object} [options={}]
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(filePath, id = null, fdCache = null, options = {}) {
        this.filePath = filePath;
        this.id = id ?? parseBlobId(path.basename(filePath));
        this.fdCache = fdCache;
        this.env = options.env || fdCache?.env || defaultRealEnv;
        this._fdCacheKey = `blob:${path.resolve(filePath)}`;
        /** @type {import('node:fs/promises').FileHandle|null} */
        this.fd = null;
        this._isOpen = false;
        this._closed = false;
        this.fileSize = 0;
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
     * Open the `.blob` file and validate its header magic and format version.
     */
    async open() {
        const validateHeader = async (handle) => {
            const stats = await handle.stat();
            if (stats.size < BLOB_HEADER_SIZE) {
                throw new Error(`BlobFile too small/corrupt: ${this.filePath}`);
            }

            const headerBuf = await this._readExactWithHandle(handle, BLOB_HEADER_SIZE, 0);
            const magic = headerBuf.readBigUInt64BE(0);
            const version = headerBuf.readUInt32BE(8);

            if (magic !== BLOB_MAGIC) {
                throw new Error(`Invalid BlobFile magic number in ${this.filePath}`);
            }
            if (version !== BLOB_VERSION) {
                throw new Error(`Unsupported BlobFile version ${version} in ${this.filePath}`);
            }

            this.fileSize = stats.size;
        };

        if (this.fdCache) {
            try {
                await this.fdCache.withHandle(this._fdCacheKey, this.filePath, validateHeader);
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
            await validateHeader(this.fd);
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
     * Read exactly `length` bytes from an already-open handle, looping across POSIX short reads.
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
                    `Unexpected EOF reading BlobFile ${this.filePath} at offset ${position + totalRead} (expected ${length} bytes, got ${totalRead})`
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
     * @returns {Promise<Buffer>}
     */
    async _readExact(length, position) {
        if (this.fdCache) {
            if (this._closed || !this._isOpen) {
                throw new Error(`BlobFile is closed: ${this.filePath}`);
            }
            return this.fdCache.withHandle(
                this._fdCacheKey,
                this.filePath,
                (handle) => this._readExactWithHandle(handle, length, position)
            );
        }
        if (!this.fd) {
            throw new Error(`BlobFile is closed: ${this.filePath}`);
        }
        return this._readExactWithHandle(this.fd, length, position);
    }

    /**
     * Increment reader reference count so compaction GC defers closing/unlinking this file.
     */
    acquire() {
        if (this.markedForDeletion || this._deleted) {
            throw new Error(`Cannot acquire BlobFile marked for deletion: ${this.filePath}`);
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
     * Schedule this `.blob` file for close and unlink as soon as all active readers release it.
     * @returns {Promise<void>} Resolves once the file has been closed and unlinked
     */
    markForDeletion() {
        this.markedForDeletion = true;
        if (!this._deletionPromise) {
            this._deletionPromise = new Promise((resolve, reject) => {
                this._resolveDeletion = resolve;
                this._rejectDeletion = reject;
            });
            // Prevent unhandled rejections if the caller tracks deferred cleanup asynchronously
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
                console.error(`Failed to delete retired BlobFile ${this.filePath}:`, err);
                if (this._rejectDeletion) {
                    this._rejectDeletion(err);
                }
            }
        })();
        return this._deletionPromise;
    }

    /**
     * Read, verify CRC32, and decompress (if flagged) the raw BinaryCodec-encoded value buffer at `offset`.
     * @param {number} offset - Record byte offset within the file
     * @param {number} recordLen - Total physical record length in bytes
     * @returns {Promise<Buffer>} Raw BinaryCodec-encoded value buffer
     */
    async readRaw(offset, recordLen) {
        if (
            !Number.isSafeInteger(offset) ||
            offset < BLOB_HEADER_SIZE ||
            !Number.isSafeInteger(recordLen) ||
            recordLen < BLOB_RECORD_HEADER_SIZE ||
            offset + recordLen > this.fileSize
        ) {
            throw new Error(
                `Corrupt BlobRef bounds in ${this.filePath}: offset=${offset}, recordLen=${recordLen}, fileSize=${this.fileSize}`
            );
        }

        const buf = await this._readExact(recordLen, offset);
        const flags = buf.readUInt8(0);
        const rawLen = buf.readUInt32BE(1);
        const storedLen = buf.readUInt32BE(5);
        const expectedCrc = buf.readUInt32BE(9);

        if ((flags & ~BLOB_FLAG_COMPRESSED) !== 0) {
            throw new Error(`Corrupt BlobFile record flags 0x${flags.toString(16)} in ${this.filePath} at offset ${offset}`);
        }
        if (BLOB_RECORD_HEADER_SIZE + storedLen !== recordLen) {
            throw new Error(
                `Corrupt BlobFile record length in ${this.filePath} at offset ${offset}: header storedLen=${storedLen} != ${recordLen - BLOB_RECORD_HEADER_SIZE}`
            );
        }

        const payload = buf.subarray(BLOB_RECORD_HEADER_SIZE, BLOB_RECORD_HEADER_SIZE + storedLen);
        const actualCrc = zlib.crc32(payload, zlib.crc32(buf.subarray(0, 9))) >>> 0;
        if (actualCrc !== expectedCrc) {
            throw new Error(
                `CRITICAL: CRC32 mismatch reading BlobFile ${this.filePath} at offset ${offset} (expected 0x${expectedCrc.toString(16)}, got 0x${actualCrc.toString(16)})`
            );
        }

        if ((flags & BLOB_FLAG_COMPRESSED) !== 0) {
            const inflated = zlib.inflateRawSync(payload, { maxOutputLength: rawLen });
            if (inflated.length !== rawLen) {
                throw new Error(
                    `Corrupt compressed BlobFile payload in ${this.filePath} at offset ${offset}: inflated=${inflated.length} != rawLen=${rawLen}`
                );
            }
            return inflated;
        }

        if (payload.length !== rawLen) {
            throw new Error(
                `Corrupt BlobFile payload length in ${this.filePath} at offset ${offset}: stored=${payload.length} != rawLen=${rawLen}`
            );
        }
        return payload;
    }

    /**
     * Read and decode the JavaScript value stored at `offset`.
     * @param {number} offset - Record byte offset within the file
     * @param {number} recordLen - Total physical record length in bytes
     * @returns {Promise<any>}
     */
    async readValue(offset, recordLen) {
        const rawBuf = await this.readRaw(offset, recordLen);
        return binaryDecode(rawBuf);
    }

    /**
     * Close the underlying file descriptor (idempotent across concurrent callers).
     */
    async close() {
        this._closed = true;
        this._isOpen = false;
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

/**
 * Coordinates open `.blob` handles and ref-counted retirement for a single LSM tree.
 */
export class BlobStore {
    /**
     * @param {Object} [options={}]
     * @param {import('./FdCache.js').FdCache|null} [options.fdCache=null] - Optional shared LRU file-descriptor cache
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(options = {}) {
        /** @type {import('./FdCache.js').FdCache|null} */
        this.fdCache = options.fdCache ?? null;
        this.env = options.env || this.fdCache?.env || defaultRealEnv;
        /** @type {Map<number, BlobFile>} */
        this._blobs = new Map();
        /** @type {Map<number, { blob: BlobFile, promise: Promise<void> }>} */
        this._retiring = new Map();
    }

    /**
     * Register an already-opened `BlobFile` in this store.
     * @param {BlobFile} blobFile
     */
    register(blobFile) {
        this._blobs.set(blobFile.id, blobFile);
    }

    /**
     * Open a `.blob` file and register it in this store.
     * @param {string} filePath - Path to `.blob` file
     * @param {number} id - Numeric blob ID
     * @returns {Promise<BlobFile>}
     */
    async openBlob(filePath, id) {
        const blob = new BlobFile(filePath, id, this.fdCache, { env: this.env });
        await blob.open();
        this.register(blob);
        return blob;
    }

    /**
     * Retrieve a live `BlobFile` by ID, or null if absent.
     * @param {number} id
     * @returns {BlobFile|null}
     */
    get(id) {
        return this._blobs.get(id) ?? null;
    }

    /**
     * Check whether a live `BlobFile` exists for `id`.
     * @param {number} id
     * @returns {boolean}
     */
    has(id) {
        return this._blobs.has(id);
    }

    /**
     * List all live blob IDs currently registered.
     * @returns {number[]}
     */
    listIds() {
        return [...this._blobs.keys()];
    }

    /**
     * Return all live `BlobFile` instances currently registered.
     * @returns {BlobFile[]}
     */
    getAll() {
        return [...this._blobs.values()];
    }

    /**
     * Synchronously acquire a reference on every live `BlobFile` before an async scan/get begins.
     * @returns {Map<number, BlobFile>} Snapshot map of `blobId -> BlobFile` to pass to `readValue` and `releaseAll`
     */
    acquireAll() {
        const snapshot = new Map();
        for (const [id, blob] of this._blobs) {
            blob.acquire();
            snapshot.set(id, blob);
        }
        return snapshot;
    }

    /**
     * Release all references acquired by `acquireAll()`.
     * @param {Map<number, BlobFile>|null|undefined} snapshot
     */
    releaseAll(snapshot) {
        if (!snapshot) {
            return;
        }
        for (const blob of snapshot.values()) {
            blob.release();
        }
    }

    /**
     * Dereference a `BlobRef` pointer using either a caller-held snapshot or a short-lived ref acquisition.
     * @param {BlobRef} blobRef
     * @param {Map<number, BlobFile>|null} [acquiredSnapshot=null]
     * @returns {Promise<any>}
     */
    async readValue(blobRef, acquiredSnapshot = null) {
        const snapshotBlob = acquiredSnapshot?.get(blobRef.blobId);
        if (snapshotBlob) {
            return await snapshotBlob.readValue(blobRef.offset, blobRef.recordLen);
        }

        const blob = this._blobs.get(blobRef.blobId);
        if (!blob) {
            throw new Error(`Blob file ${blobRef.blobId} not found in BlobStore`);
        }

        blob.acquire();
        try {
            return await blob.readValue(blobRef.offset, blobRef.recordLen);
        } finally {
            blob.release();
        }
    }

    /**
     * Retire unreferenced `.blob` files so they are closed and unlinked once all active readers release them.
     * @param {number[]} blobIds
     */
    async retireBlobs(blobIds) {
        if (!blobIds || blobIds.length === 0) {
            return;
        }

        const immediateCleanups = [];
        for (const id of blobIds) {
            const blob = this._blobs.get(id);
            if (!blob) {
                continue;
            }
            this._blobs.delete(id);
            const deletionPromise = blob.markForDeletion();
            if (blob.refCount === 0) {
                immediateCleanups.push(deletionPromise);
            } else {
                const entry = { blob, promise: deletionPromise };
                this._retiring.set(id, entry);
                deletionPromise.finally(() => {
                    if (this._retiring.get(id) === entry) {
                        this._retiring.delete(id);
                    }
                });
            }
        }

        if (immediateCleanups.length > 0) {
            await Promise.all(immediateCleanups);
        }
    }

    /**
     * Close all open and retiring `.blob` file handles.
     */
    async close() {
        const readyRetirements = [];
        for (const entry of this._retiring.values()) {
            if (entry.blob.refCount === 0) {
                readyRetirements.push(entry.promise);
            }
        }
        if (readyRetirements.length > 0) {
            await Promise.allSettled(readyRetirements);
        }

        for (const blob of this._blobs.values()) {
            // eslint-disable-next-line no-await-in-loop
            await blob.close().catch(() => {});
        }
        this._blobs.clear();

        for (const entry of this._retiring.values()) {
            // eslint-disable-next-line no-await-in-loop
            await entry.blob.close().catch(() => {});
        }
        this._retiring.clear();
    }
}
