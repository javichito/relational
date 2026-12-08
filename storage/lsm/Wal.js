import path from 'path';
import { encode as binaryEncode, decode as binaryDecode } from './BinaryCodec.js';
import Mutex from '../../utils/Mutex.js';
import { fsyncDirectory, writeAll } from './VersionSet.js';
import { defaultRealEnv } from '../../utils/env/index.js';
import {
    crc32,
    CorruptionError,
    WAL_FORMAT_V1,
    WAL_FORMAT_V2,
    WAL_CURRENT_FORMAT_VERSION,
    WAL_MIN_SUPPORTED_VERSION,
    WAL_MAX_SUPPORTED_VERSION,
    WAL_HEADER_SIZE,
    encodeWalHeader,
    inspectWalHeader,
    UnsupportedFormatVersionError
} from './FormatVersion.js';

// Hard caps prevent corrupt length prefixes from triggering unbounded buffering or OOM during replay.
export const MAX_WAL_RECORD_SIZE = 64 * 1024 * 1024; // 64 MB
export const DEFAULT_WAL_CHUNK_BYTES = 4 * 1024 * 1024; // 4 MB
export const WAL_RECORD_TX_BEGIN = 4;
export const WAL_RECORD_TX_DATA = 5;
export const WAL_RECORD_TX_COMMIT = 6;
const MAX_KEY_LENGTH = 16 * 1024 * 1024; // 16 MB
const MAX_VALUE_LENGTH = 64 * 1024 * 1024; // 64 MB
const MAX_BATCH_ENTRIES = 1_000_000;
const MAX_LSM_GROUPS = 4096;
const MAX_LSM_NAME_LENGTH = 65535;
const TX_BEGIN_RECORD_SIZE = 1 + 8 + 1 + 4;
const TX_COMMIT_RECORD_SIZE = 1 + 8 + 4 + 4;
const TX_DATA_HEADER_SIZE = 1 + 8 + 4 + 2;
const TX_DATA_OVERHEAD = TX_DATA_HEADER_SIZE + 4;

/**
 * Append-only, CRC32-protected Write-Ahead Log supporting single entries,
 * single-LSM batches, and atomic multi-LSM batches.
 */
export class Wal {
    /**
     * @param {string} directory - Directory containing the WAL file
     * @param {string} [filename='memtable.log'] - WAL file name within directory
     * @param {Object} [options={}] - Group commit and format configuration options
     * @param {number} [options.groupCommitDelayMs=0] - Coalescing wait window in ms (0 = microtask batching only)
     * @param {number} [options.groupCommitMaxBatchSize=64] - Maximum WAL records coalesced into one fsync batch
     * @param {number} [options.groupCommitMaxBatchBytes=4194304] - Maximum buffered bytes per fsync batch
     * @param {number} [options.formatVersion] - WAL format version for newly written files
     * @param {boolean} [options.syncWrites=true] - Whether each WAL batch flush invokes `fsync` for durability
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(directory, filename = 'memtable.log', options = {}) {
        this.directory = directory;
        this.filename = filename;
        this.env = options.env || defaultRealEnv;
        this.path = path.join(directory, filename);
        if (options.syncWrites !== undefined && typeof options.syncWrites !== 'boolean') {
            throw new TypeError(`Invalid syncWrites "${options.syncWrites}": expected a boolean`);
        }
        this.syncWrites = options.syncWrites ?? true;
        const requestedVersion = options.formatVersion ?? WAL_CURRENT_FORMAT_VERSION;
        if (
            !Number.isInteger(requestedVersion) ||
            requestedVersion < WAL_MIN_SUPPORTED_VERSION ||
            requestedVersion > WAL_MAX_SUPPORTED_VERSION
        ) {
            throw new UnsupportedFormatVersionError(
                'WAL',
                this.path,
                requestedVersion,
                WAL_MIN_SUPPORTED_VERSION,
                WAL_MAX_SUPPORTED_VERSION
            );
        }
        this._targetFormatVersion = requestedVersion;
        this.formatVersion = requestedVersion;
        this._headerWritten = (requestedVersion === WAL_FORMAT_V1);

        /** @type {import('node:fs/promises').FileHandle|null} */
        this.fd = null;
        this.bytesWritten = 0;
        // Serialize file handle operations so truncate/reopen never races with appends.
        this._ioMutex = new Mutex();

        this.groupCommitDelayMs = options.groupCommitDelayMs ?? 0;
        this.groupCommitMaxBatchSize = options.groupCommitMaxBatchSize ?? 64;
        this.groupCommitMaxBatchBytes = options.groupCommitMaxBatchBytes ?? (4 * 1024 * 1024);
        if (options.maxChunkBytes !== undefined) {
            if (
                !Number.isSafeInteger(options.maxChunkBytes) ||
                options.maxChunkBytes < 1024 ||
                options.maxChunkBytes > MAX_WAL_RECORD_SIZE
            ) {
                throw new RangeError(
                    `Invalid maxChunkBytes "${options.maxChunkBytes}": expected integer in [1024, ${MAX_WAL_RECORD_SIZE}]`
                );
            }
            this.maxChunkBytes = options.maxChunkBytes;
        } else {
            this.maxChunkBytes = DEFAULT_WAL_CHUNK_BYTES;
        }
        this._nextTxToken = 1n;

        this._pendingQueue = [];
        this._pendingBytes = 0;
        this._flushPromise = null;
        this._delayTimer = null;
        this._wakeDelay = null;
        this._forceFlushImmediate = false;
        this._dirtyTailOffset = null;

        this.totalWrites = 0;
        this.syncCount = 0;
        this.batchedSyncCount = 0;
    }

    /**
     * Returns WAL group-commit durability and batching telemetry.
     * @returns {{ totalWrites: number, syncCount: number, batchedSyncCount: number, avgBatchSize: number }}
     */
    getStats() {
        return {
            totalWrites: this.totalWrites,
            syncCount: this.syncCount,
            batchedSyncCount: this.batchedSyncCount,
            avgBatchSize: this.syncCount > 0 ? this.totalWrites / this.syncCount : 0
        };
    }

    /**
     * Approximate current size of the WAL file in bytes.
     * @returns {number}
     */
    get sizeBytes() {
        return this.bytesWritten;
    }

    /**
     * Open (or create) the WAL file in append+read mode and inspect any existing format header.
     */
    async open() {
        await this.env.fs.mkdir(this.directory, { recursive: true });
        await this.env.fs.unlink(`${this.path}.trim.tmp`).catch(() => {});
        let existed = false;
        try {
            await this.env.fs.stat(this.path);
            existed = true;
        } catch (err) {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        }
        this.fd = await this.env.fs.open(this.path, 'a+');
        this._dirtyTailOffset = null;
        if (!existed) {
            await fsyncDirectory(this.directory, this.env);
        }
        try {
            const stats = await this.fd.stat();
            this.bytesWritten = stats.size;
            if (stats.size === 0) {
                this.formatVersion = this._targetFormatVersion;
                this._headerWritten = (this.formatVersion === WAL_FORMAT_V1);
                return;
            }

            const probeLen = Math.min(stats.size, WAL_HEADER_SIZE);
            const probeBuf = Buffer.alloc(probeLen);
            let readTotal = 0;
            while (readTotal < probeLen) {
                // eslint-disable-next-line no-await-in-loop
                const { bytesRead } = await this.fd.read(probeBuf, readTotal, probeLen - readTotal, readTotal);
                if (bytesRead === 0) break;
                readTotal += bytesRead;
            }

            const headerInfo = inspectWalHeader(probeBuf.subarray(0, readTotal), this.path);
            if (headerInfo.hasHeader) {
                this.formatVersion = headerInfo.version;
                this._headerWritten = true;
            } else {
                // Preserve non-empty legacy or unheadered files in v1 mode so appends never split the file.
                this.formatVersion = WAL_FORMAT_V1;
                this._headerWritten = true;
            }
        } catch (err) {
            await this.fd.close().catch(() => {});
            this.fd = null;
            throw err;
        }
    }

    /**
     * Append a single put or delete record to the WAL and fsync it.
     * @param {{ type: 'put'|'del', key: string, value?: any }} entry
     */
    async append(entry) {
        const buf = this._serializeEntry(entry);
        return this._write(buf);
    }

    /**
     * Append an atomic single-LSM batch record (Type 2), or a chunked transaction
     * (`TX_BEGIN` / `TX_DATA` / `TX_COMMIT`) when the batch exceeds `maxChunkBytes` or `MAX_BATCH_ENTRIES`.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     */
    async appendBatch(entries) {
        if (entries.length === 0) {
            const buf = Buffer.alloc(9);
            buf.writeUInt8(2, 0);
            buf.writeUInt32BE(0, 1);
            buf.writeUInt32BE(crc32(buf.subarray(0, 5)), 5);
            return this._write(buf);
        }

        const serialized = new Array(entries.length);
        let monolithicLen = 5 + 4;
        for (let i = 0; i < entries.length; i++) {
            const entry = entries[i];
            const entryType = entry.type === 'put' ? 0 : 1;
            const body = this._serializeEntryBody(entry);
            serialized[i] = { entryType, body };
            monolithicLen += 1 + body.length;
        }

        const chunkLimit = Math.min(this.maxChunkBytes, MAX_WAL_RECORD_SIZE);
        if (entries.length <= MAX_BATCH_ENTRIES && monolithicLen <= chunkLimit) {
            const parts = [];
            const header = Buffer.alloc(5);
            header.writeUInt8(2, 0);
            header.writeUInt32BE(entries.length, 1);
            parts.push(header);
            for (const item of serialized) {
                const entryHeader = Buffer.alloc(1);
                entryHeader.writeUInt8(item.entryType, 0);
                parts.push(entryHeader, item.body);
            }
            parts.push(Buffer.alloc(4));
            const buf = Buffer.concat(parts, monolithicLen);
            buf.writeUInt32BE(crc32(buf.subarray(0, monolithicLen - 4)), monolithicLen - 4);
            return this._write(buf);
        }

        const emptyName = Buffer.alloc(0);
        const frames = this._buildChunkedTxFrames(0, [[emptyName, serialized]], chunkLimit);
        return this._write(frames);
    }

    /**
     * Append an atomic cross-LSM batch record (Type 3), or a chunked transaction
     * (`TX_BEGIN` / `TX_DATA` / `TX_COMMIT`) when the batch exceeds `maxChunkBytes`,
     * `MAX_BATCH_ENTRIES`, or `MAX_LSM_GROUPS`.
     * @param {Map<string, Array<{ type: 'put'|'del', key: string, value?: any }>>} lsmBatches
     */
    async appendMultiLSMBatch(lsmBatches) {
        if (lsmBatches.size === 0) return;

        const serializedGroups = [];
        let monolithicLen = 3 + 4;
        let exceedsMonolithicCounts = lsmBatches.size > MAX_LSM_GROUPS;

        for (const [lsmName, entries] of lsmBatches) {
            const nameBuf = Buffer.from(lsmName, 'utf8');
            if (nameBuf.length > MAX_LSM_NAME_LENGTH) {
                throw new RangeError(`WAL LSM name length ${nameBuf.length} exceeds limit ${MAX_LSM_NAME_LENGTH}`);
            }
            if (entries.length > MAX_BATCH_ENTRIES) {
                exceedsMonolithicCounts = true;
            }
            const serializedEntries = new Array(entries.length);
            monolithicLen += 2 + nameBuf.length + 4;
            for (let i = 0; i < entries.length; i++) {
                const entry = entries[i];
                const entryType = entry.type === 'put' ? 0 : 1;
                const body = this._serializeEntryBody(entry, nameBuf.length);
                serializedEntries[i] = { entryType, body };
                monolithicLen += 1 + body.length;
            }
            serializedGroups.push([nameBuf, serializedEntries]);
        }

        const chunkLimit = Math.min(this.maxChunkBytes, MAX_WAL_RECORD_SIZE);
        if (!exceedsMonolithicCounts && monolithicLen <= chunkLimit) {
            const parts = [];
            const header = Buffer.alloc(3);
            header.writeUInt8(3, 0);
            header.writeUInt16BE(serializedGroups.length, 1);
            parts.push(header);

            for (const [nameBuf, serializedEntries] of serializedGroups) {
                const lsmHeader = Buffer.alloc(2 + nameBuf.length + 4);
                lsmHeader.writeUInt16BE(nameBuf.length, 0);
                nameBuf.copy(lsmHeader, 2);
                lsmHeader.writeUInt32BE(serializedEntries.length, 2 + nameBuf.length);
                parts.push(lsmHeader);

                for (const item of serializedEntries) {
                    const entryHeader = Buffer.alloc(1);
                    entryHeader.writeUInt8(item.entryType, 0);
                    parts.push(entryHeader, item.body);
                }
            }
            parts.push(Buffer.alloc(4));
            const buf = Buffer.concat(parts, monolithicLen);
            buf.writeUInt32BE(crc32(buf.subarray(0, monolithicLen - 4)), monolithicLen - 4);
            return this._write(buf);
        }

        const frames = this._buildChunkedTxFrames(1, serializedGroups, chunkLimit);
        return this._write(frames);
    }

    _buildChunkedTxFrames(scope, serializedGroups, chunkLimit) {
        const txToken = this._nextTxToken++;
        const beginBuf = Buffer.allocUnsafe(TX_BEGIN_RECORD_SIZE);
        beginBuf.writeUInt8(WAL_RECORD_TX_BEGIN, 0);
        beginBuf.writeBigUInt64BE(txToken, 1);
        beginBuf.writeUInt8(scope, 9);
        beginBuf.writeUInt32BE(crc32(beginBuf.subarray(0, TX_BEGIN_RECORD_SIZE - 4)), TX_BEGIN_RECORD_SIZE - 4);

        const dataBufs = [];
        let chunkSeq = 0;
        let currentGroups = [];
        let currentEntriesInChunk = 0;
        let currentBytes = TX_DATA_OVERHEAD;

        const flushChunk = () => {
            if (currentGroups.length === 0) return;
            const totalLen = currentBytes;
            const buf = Buffer.allocUnsafe(totalLen);
            buf.writeUInt8(WAL_RECORD_TX_DATA, 0);
            buf.writeBigUInt64BE(txToken, 1);
            buf.writeUInt32BE(chunkSeq, 9);
            buf.writeUInt16BE(currentGroups.length, 13);

            let pos = TX_DATA_HEADER_SIZE;
            for (const grp of currentGroups) {
                buf.writeUInt16BE(grp.nameBuf.length, pos);
                pos += 2;
                if (grp.nameBuf.length > 0) {
                    grp.nameBuf.copy(buf, pos);
                    pos += grp.nameBuf.length;
                }
                buf.writeUInt32BE(grp.items.length, pos);
                pos += 4;
                for (const item of grp.items) {
                    buf.writeUInt8(item.entryType, pos);
                    pos += 1;
                    item.body.copy(buf, pos);
                    pos += item.body.length;
                }
            }
            buf.writeUInt32BE(crc32(buf.subarray(0, totalLen - 4)), totalLen - 4);
            dataBufs.push(buf);
            chunkSeq += 1;
            currentGroups = [];
            currentEntriesInChunk = 0;
            currentBytes = TX_DATA_OVERHEAD;
        };

        for (const [nameBuf, serializedEntries] of serializedGroups) {
            const groupHdrLen = 2 + nameBuf.length + 4;
            if (serializedEntries.length === 0) {
                if (
                    currentGroups.length >= MAX_LSM_GROUPS ||
                    (currentGroups.length > 0 && currentBytes + groupHdrLen > chunkLimit)
                ) {
                    flushChunk();
                }
                currentGroups.push({ nameBuf, items: [] });
                currentBytes += groupHdrLen;
                continue;
            }

            let activeGroup = null;
            for (const item of serializedEntries) {
                const entryBytes = 1 + item.body.length;
                const needGroupHeader = activeGroup === null;
                const addedBytes = (needGroupHeader ? groupHdrLen : 0) + entryBytes;
                const wouldExceedGroups = needGroupHeader && currentGroups.length >= MAX_LSM_GROUPS;
                const wouldExceedEntries = currentEntriesInChunk + 1 > MAX_BATCH_ENTRIES;
                const wouldExceedSize = currentGroups.length > 0 && (currentBytes + addedBytes > chunkLimit);

                if (wouldExceedGroups || wouldExceedEntries || wouldExceedSize) {
                    flushChunk();
                    activeGroup = null;
                }

                if (activeGroup === null) {
                    activeGroup = { nameBuf, items: [] };
                    currentGroups.push(activeGroup);
                    currentBytes += groupHdrLen;
                }
                activeGroup.items.push(item);
                currentEntriesInChunk += 1;
                currentBytes += entryBytes;
            }
        }
        flushChunk();

        const commitBuf = Buffer.allocUnsafe(TX_COMMIT_RECORD_SIZE);
        commitBuf.writeUInt8(WAL_RECORD_TX_COMMIT, 0);
        commitBuf.writeBigUInt64BE(txToken, 1);
        commitBuf.writeUInt32BE(chunkSeq, 9);
        commitBuf.writeUInt32BE(crc32(commitBuf.subarray(0, TX_COMMIT_RECORD_SIZE - 4)), TX_COMMIT_RECORD_SIZE - 4);

        return [beginBuf, ...dataBufs, commitBuf];
    }

    _serializeEntry(entry) {
        const body = this._serializeEntryBody(entry);
        const totalLen = 1 + body.length + 4;
        if (totalLen > MAX_WAL_RECORD_SIZE) {
            throw new RangeError(`WAL entry length ${totalLen} exceeds MAX_WAL_RECORD_SIZE (${MAX_WAL_RECORD_SIZE})`);
        }
        const buf = Buffer.alloc(totalLen);

        buf.writeUInt8(entry.type === 'put' ? 0 : 1, 0);
        body.copy(buf, 1);

        const dataToCrc = buf.subarray(0, totalLen - 4);
        const checksum = crc32(dataToCrc);
        buf.writeUInt32BE(checksum, totalLen - 4);

        return buf;
    }

    _serializeEntryBody(entry, lsmNameLen = 0) {
        const keyBuf = Buffer.from(entry.key);
        const valBuf = entry.type === 'put' ? binaryEncode(entry.value) : Buffer.alloc(0);

        if (keyBuf.length > MAX_KEY_LENGTH) {
            throw new RangeError(`WAL key length ${keyBuf.length} exceeds MAX_KEY_LENGTH (${MAX_KEY_LENGTH})`);
        }
        if (valBuf.length > MAX_VALUE_LENGTH) {
            throw new RangeError(`WAL value length ${valBuf.length} exceeds MAX_VALUE_LENGTH (${MAX_VALUE_LENGTH})`);
        }

        const len = 4 + 4 + keyBuf.length + valBuf.length;
        const singleRecordLen = 1 + len + 4;
        const minChunkRecordLen = TX_DATA_OVERHEAD + 2 + lsmNameLen + 4 + 1 + len;
        if (singleRecordLen > MAX_WAL_RECORD_SIZE || minChunkRecordLen > MAX_WAL_RECORD_SIZE) {
            throw new RangeError(
                `WAL record length (${Math.max(singleRecordLen, minChunkRecordLen)}) exceeds MAX_WAL_RECORD_SIZE (${MAX_WAL_RECORD_SIZE})`
            );
        }

        const buf = Buffer.alloc(len);

        buf.writeUInt32BE(keyBuf.length, 0);
        buf.writeUInt32BE(valBuf.length, 4);

        keyBuf.copy(buf, 8);
        if (entry.type === 'put') {
            valBuf.copy(buf, 8 + keyBuf.length);
        }
        return buf;
    }

    _write(bufOrBuffers) {
        if (!this.fd) {
            return Promise.reject(new Error(`Cannot write to closed WAL: ${this.path}`));
        }
        const bufs = Array.isArray(bufOrBuffers) ? bufOrBuffers : [bufOrBuffers];
        let byteLen = 0;
        for (let i = 0; i < bufs.length; i++) {
            byteLen += bufs[i].length;
        }
        return new Promise((resolve, reject) => {
            this._pendingQueue.push({ bufs, byteLen, resolve, reject });
            this._pendingBytes += byteLen;

            if (
                this._wakeDelay &&
                (this._pendingQueue.length >= this.groupCommitMaxBatchSize ||
                    this._pendingBytes >= this.groupCommitMaxBatchBytes)
            ) {
                this._wakeDelay();
            }

            if (!this._flushPromise) {
                this._flushPromise = this._runFlushLoop();
            }
        });
    }

    async _runFlushLoop() {
        try {
            // Yield one microtask so concurrent appends scheduled in the same tick coalesce at 0ms delay
            await Promise.resolve();
            await this._ioMutex.runExclusive(async () => {
                while (this._pendingQueue.length > 0) {
                    if (
                        this.groupCommitDelayMs > 0 &&
                        !this._forceFlushImmediate &&
                        this._pendingQueue.length < this.groupCommitMaxBatchSize &&
                        this._pendingBytes < this.groupCommitMaxBatchBytes
                    ) {
                        // eslint-disable-next-line no-await-in-loop -- coalescing delay before batch fsync
                        await new Promise((resolve) => {
                            let done = false;
                            const finish = () => {
                                if (done) return;
                                done = true;
                                if (this._delayTimer) {
                                    this.env.clock.clearTimeout(this._delayTimer);
                                    this._delayTimer = null;
                                }
                                this._wakeDelay = null;
                                resolve();
                            };
                            this._wakeDelay = finish;
                            this._delayTimer = this.env.clock.setTimeout(finish, this.groupCommitDelayMs);
                            this._delayTimer.unref?.();
                        });
                    }

                    if (this._pendingQueue.length === 0) {
                        break;
                    }

                    const batch = [];
                    let batchBytes = 0;
                    while (
                        this._pendingQueue.length > 0 &&
                        batch.length < this.groupCommitMaxBatchSize &&
                        (batch.length === 0 || (batchBytes + this._pendingQueue[0].byteLen) <= this.groupCommitMaxBatchBytes)
                    ) {
                        const item = this._pendingQueue.shift();
                        this._pendingBytes -= item.byteLen;
                        batchBytes += item.byteLen;
                        batch.push(item);
                    }

                    try {
                        if (!this.fd) {
                            throw new Error(`Cannot write to closed WAL: ${this.path}`);
                        }
                        if (this._dirtyTailOffset !== null) {
                            // eslint-disable-next-line no-await-in-loop
                            await this._rewindDirtyTailUnlocked();
                        }
                        // Defer writing the v2 header until the first append so empty/truncated WALs stay 0 bytes.
                        const prependHeader = !this._headerWritten && this.bytesWritten === 0 && this.formatVersion >= WAL_FORMAT_V2;
                        const headerBuf = prependHeader ? encodeWalHeader(this.formatVersion) : null;
                        const allBuffers = [];
                        if (headerBuf) {
                            allBuffers.push(headerBuf);
                        }
                        for (const item of batch) {
                            for (const b of item.bufs) {
                                allBuffers.push(b);
                            }
                        }

                        const totalWriteLen = batchBytes + (headerBuf ? headerBuf.length : 0);
                        // Coalesce moderate batches into one write syscall; stream large chunked batches in slices to avoid giant allocations.
                        if (allBuffers.length === 1) {
                            // eslint-disable-next-line no-await-in-loop
                            await writeAll(this.fd, allBuffers[0], this.path);
                        } else if (totalWriteLen <= 16 * 1024 * 1024) {
                            const combined = Buffer.concat(allBuffers, totalWriteLen);
                            // eslint-disable-next-line no-await-in-loop
                            await writeAll(this.fd, combined, this.path);
                        } else {
                            let acc = [];
                            let accBytes = 0;
                            for (const b of allBuffers) {
                                if (accBytes > 0 && accBytes + b.length > 8 * 1024 * 1024) {
                                    // eslint-disable-next-line no-await-in-loop
                                    await writeAll(this.fd, Buffer.concat(acc, accBytes), this.path);
                                    acc = [];
                                    accBytes = 0;
                                }
                                acc.push(b);
                                accBytes += b.length;
                            }
                            if (accBytes > 0) {
                                // eslint-disable-next-line no-await-in-loop
                                await writeAll(this.fd, acc.length === 1 ? acc[0] : Buffer.concat(acc, accBytes), this.path);
                            }
                        }

                        if (this.syncWrites) {
                            // Force durability to disk once for all waiters in the coalesced batch
                            // eslint-disable-next-line no-await-in-loop
                            await this.fd.sync();
                        }

                        if (prependHeader) {
                            this._headerWritten = true;
                        }
                        this.bytesWritten += totalWriteLen;
                        this.totalWrites += batch.length;
                        if (this.syncWrites) {
                            this.syncCount += 1;
                            if (batch.length > 1) {
                                this.batchedSyncCount += 1;
                            }
                        }
                        for (const item of batch) {
                            item.resolve();
                        }
                    } catch (err) {
                        if (this._dirtyTailOffset === null) {
                            this._dirtyTailOffset = this.bytesWritten;
                        }
                        // eslint-disable-next-line no-await-in-loop
                        await this._rewindDirtyTailUnlocked().catch(() => {});
                        for (const item of batch) {
                            item.reject(err);
                        }
                    }
                }
            });
        } finally {
            if (this._delayTimer) {
                this.env.clock.clearTimeout(this._delayTimer);
                this._delayTimer = null;
            }
            this._wakeDelay = null;
            this._forceFlushImmediate = false;
            this._flushPromise = null;

            if (this._pendingQueue.length > 0) {
                this._flushPromise = this._runFlushLoop();
            }
        }
    }

    /**
     * Immediately flushes and fsyncs all queued group-commit WAL buffers before
     * truncation or closing.
     */
    async flushPending() {
        this._forceFlushImmediate = true;
        if (this._wakeDelay) {
            this._wakeDelay();
        }
        while (this._flushPromise) {
            // eslint-disable-next-line no-await-in-loop
            await this._flushPromise;
        }
    }

    /**
     * Replay WAL entries for crash recovery, truncating any corrupt or partial tail
     * unless `options.readOnly` is set (e.g., during immutable archive replay).
     * @param {Function} callback - Called for single/batch entries: callback(entry)
     * @param {Function|null} [multiLsmCallback=null] - Called for multi-LSM entries: multiLsmCallback(lsmName, entry)
     * @param {Object} [options]
     * @param {boolean} [options.readOnly=false] - Open read-only and throw instead of truncating on corruption/partial tail
     * @returns {Promise<number>} Number of valid WAL records replayed
     */
    async replay(callback, multiLsmCallback = null, options = {}) {
        const readOnly = Boolean(options?.readOnly);
        let handle = null;
        try {
            handle = await this.env.fs.open(this.path, readOnly ? 'r' : 'r+');
        } catch (e) {
            if (e.code === 'ENOENT') return 0;
            throw e;
        }

        let recordCount = 0;
        let offset = 0;
        let versionRejected = false;

        try {
            const fileStats = await handle.stat();
            const fileSize = fileStats.size;
            const CHUNK_SIZE = 64 * 1024;
            let buf = Buffer.allocUnsafe(128 * 1024);
            let bufStart = 0;
            let bufEnd = 0;
            let readFilePos = 0;
            let activeChunkedTx = null;

            const truncateTail = async (reason) => {
                const truncateOffset = activeChunkedTx ? activeChunkedTx.startOffset : offset;
                if (readOnly) {
                    throw new Error(`WAL corruption in ${this.path} at offset ${truncateOffset}: ${reason}`);
                }
                console.error(`WAL Corruption (${reason}) detected at offset ${truncateOffset}. Truncating remainder.`);
                await handle.truncate(truncateOffset);
                await handle.sync();
                offset = truncateOffset;
                activeChunkedTx = null;
            };

            const isMidLogCorruption = async (knownRecordLen = null) => {
                const checkOffset = knownRecordLen !== null ? (offset + knownRecordLen) : (offset + 1);
                const remainingBytes = fileSize - checkOffset;
                if (remainingBytes <= 0) {
                    return false;
                }
                if (remainingBytes > MAX_WAL_RECORD_SIZE) {
                    return true;
                }
                const scanLen = Math.min(remainingBytes, 8 * 1024 * 1024);
                const scanBuf = Buffer.allocUnsafe(scanLen);
                let totalRead = 0;
                while (totalRead < scanLen) {
                    // eslint-disable-next-line no-await-in-loop
                    const { bytesRead: n } = await handle.read(scanBuf, totalRead, scanLen - totalRead, checkOffset + totalRead);
                    if (n === 0) break;
                    totalRead += n;
                }
                return this._hasValidRecordInBuffer(scanBuf.subarray(0, totalRead));
            };

            const handleCorruption = async (reason, knownRecordLen = null, expectedCrc = null, actualCrc = null) => {
                if (await isMidLogCorruption(knownRecordLen)) {
                    throw new CorruptionError(this.path, offset, expectedCrc, actualCrc, 'wal', reason);
                }
                await truncateTail(reason);
            };

            let headerParsed = false;
            let detectedVersion = WAL_FORMAT_V1;

            while (true) {
                if (buf.length - bufEnd < CHUNK_SIZE) {
                    if (bufStart > 0) {
                        if (bufEnd > bufStart) {
                            buf.copy(buf, 0, bufStart, bufEnd);
                        }
                        bufEnd -= bufStart;
                        bufStart = 0;
                    }
                    if (buf.length - bufEnd < CHUNK_SIZE) {
                        const targetCap = Math.min(MAX_WAL_RECORD_SIZE + CHUNK_SIZE, Math.max(buf.length * 2, bufEnd + CHUNK_SIZE));
                        if (buf.length < targetCap) {
                            const nextBuf = Buffer.allocUnsafe(targetCap);
                            if (bufEnd > bufStart) {
                                buf.copy(nextBuf, 0, bufStart, bufEnd);
                            }
                            bufEnd -= bufStart;
                            bufStart = 0;
                            buf = nextBuf;
                        }
                    }
                }

                const maxRead = Math.min(CHUNK_SIZE, buf.length - bufEnd);
                if (maxRead <= 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await handleCorruption(`Buffered tail exceeds ${MAX_WAL_RECORD_SIZE} bytes`);
                    return recordCount;
                }

                // eslint-disable-next-line no-await-in-loop
                const { bytesRead } = await handle.read(buf, bufEnd, maxRead, readFilePos);
                if (bytesRead === 0) break;
                readFilePos += bytesRead;
                bufEnd += bytesRead;

                if (!headerParsed && bufEnd > bufStart) {
                    let headerInfo;
                    try {
                        headerInfo = inspectWalHeader(buf.subarray(bufStart, bufEnd), this.path);
                    } catch (err) {
                        if (err instanceof UnsupportedFormatVersionError) {
                            versionRejected = true;
                        }
                        throw err;
                    }
                    if (headerInfo.incomplete) {
                        continue;
                    }
                    headerParsed = true;
                    detectedVersion = headerInfo.version;
                    this.formatVersion = detectedVersion;
                    this._headerWritten = true;
                    if (headerInfo.hasHeader) {
                        bufStart += headerInfo.headerSize;
                        offset += headerInfo.headerSize;
                    }
                }

                if (detectedVersion !== WAL_FORMAT_V1 && detectedVersion !== WAL_FORMAT_V2) {
                    versionRejected = true;
                    throw new UnsupportedFormatVersionError(
                        'WAL',
                        this.path,
                        detectedVersion,
                        WAL_MIN_SUPPORTED_VERSION,
                        WAL_MAX_SUPPORTED_VERSION
                    );
                }

                while (bufEnd > bufStart) {
                    const buffer = buf.subarray(bufStart, bufEnd);
                    const type = buffer.readUInt8(0);
                    let consumed = 0;

                    if (
                        activeChunkedTx !== null &&
                        type !== WAL_RECORD_TX_BEGIN &&
                        type !== WAL_RECORD_TX_DATA &&
                        type !== WAL_RECORD_TX_COMMIT
                    ) {
                        // eslint-disable-next-line no-await-in-loop
                        await handleCorruption('Incomplete chunked WAL transaction before subsequent record');
                        return recordCount;
                    }

                    if (type === WAL_RECORD_TX_BEGIN) {
                        if (buffer.length < TX_BEGIN_RECORD_SIZE) break;
                        const dataBuf = buffer.subarray(0, TX_BEGIN_RECORD_SIZE - 4);
                        const storedCrc = buffer.readUInt32BE(TX_BEGIN_RECORD_SIZE - 4);
                        const actualCrc = crc32(dataBuf);
                        if (actualCrc !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('TX_BEGIN CRC mismatch', TX_BEGIN_RECORD_SIZE, storedCrc, actualCrc);
                            return recordCount;
                        }
                        const scope = buffer.readUInt8(9);
                        if (scope !== 0 && scope !== 1) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption(`Invalid TX_BEGIN scope ${scope}`, TX_BEGIN_RECORD_SIZE);
                            return recordCount;
                        }
                        if (activeChunkedTx !== null) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Uncommitted chunked WAL transaction before new TX_BEGIN', TX_BEGIN_RECORD_SIZE);
                            return recordCount;
                        }
                        activeChunkedTx = {
                            txToken: buffer.readBigUInt64BE(1),
                            scope,
                            startOffset: offset,
                            nextChunkSeq: 0,
                            chunks: []
                        };
                        consumed = TX_BEGIN_RECORD_SIZE;
                    } else if (type === WAL_RECORD_TX_DATA) {
                        if (buffer.length < TX_DATA_HEADER_SIZE) break;
                        const txToken = buffer.readBigUInt64BE(1);
                        const chunkSeq = buffer.readUInt32BE(9);
                        const lsmCount = buffer.readUInt16BE(13);
                        if (lsmCount > MAX_LSM_GROUPS) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption(`TX_DATA group count ${lsmCount} exceeds limit`);
                            return recordCount;
                        }

                        const parsed = this._inspectMultiLsmGroups(buffer, TX_DATA_HEADER_SIZE, lsmCount);
                        if (parsed.corrupt) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Invalid TX_DATA entry header or length');
                            return recordCount;
                        }
                        if (parsed.needMore) break;

                        const totalChunkLen = parsed.endOffset + 4;
                        if (buffer.length < totalChunkLen) break;

                        const dataBuf = buffer.subarray(0, totalChunkLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalChunkLen - 4);
                        const actualCrc = crc32(dataBuf);
                        if (actualCrc !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('TX_DATA CRC mismatch', totalChunkLen, storedCrc, actualCrc);
                            return recordCount;
                        }

                        if (
                            !activeChunkedTx ||
                            txToken !== activeChunkedTx.txToken ||
                            chunkSeq !== activeChunkedTx.nextChunkSeq
                        ) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Unexpected TX_DATA outside matching TX_BEGIN sequence', totalChunkLen);
                            return recordCount;
                        }

                        activeChunkedTx.chunks.push({ fileOffset: offset, length: totalChunkLen });
                        activeChunkedTx.nextChunkSeq += 1;
                        consumed = totalChunkLen;
                    } else if (type === WAL_RECORD_TX_COMMIT) {
                        if (buffer.length < TX_COMMIT_RECORD_SIZE) break;
                        const dataBuf = buffer.subarray(0, TX_COMMIT_RECORD_SIZE - 4);
                        const storedCrc = buffer.readUInt32BE(TX_COMMIT_RECORD_SIZE - 4);
                        const actualCrc = crc32(dataBuf);
                        if (actualCrc !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('TX_COMMIT CRC mismatch', TX_COMMIT_RECORD_SIZE, storedCrc, actualCrc);
                            return recordCount;
                        }

                        const txToken = buffer.readBigUInt64BE(1);
                        const expectedChunks = buffer.readUInt32BE(9);
                        if (
                            !activeChunkedTx ||
                            txToken !== activeChunkedTx.txToken ||
                            expectedChunks !== activeChunkedTx.nextChunkSeq
                        ) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Unexpected TX_COMMIT without matching chunked transaction', TX_COMMIT_RECORD_SIZE);
                            return recordCount;
                        }

                        for (const chunkInfo of activeChunkedTx.chunks) {
                            const chunkBuf = Buffer.allocUnsafe(chunkInfo.length);
                            let readTotal = 0;
                            while (readTotal < chunkInfo.length) {
                                // eslint-disable-next-line no-await-in-loop
                                const { bytesRead: n } = await handle.read(
                                    chunkBuf,
                                    readTotal,
                                    chunkInfo.length - readTotal,
                                    chunkInfo.fileOffset + readTotal
                                );
                                if (n === 0) break;
                                readTotal += n;
                            }
                            if (readTotal !== chunkInfo.length) {
                                throw new CorruptionError(this.path, chunkInfo.fileOffset, null, null, 'wal', 'Truncated TX_DATA chunk during TX_COMMIT replay');
                            }
                            const chunkStoredCrc = chunkBuf.readUInt32BE(chunkInfo.length - 4);
                            const chunkActualCrc = crc32(chunkBuf.subarray(0, chunkInfo.length - 4));
                            if (chunkStoredCrc !== chunkActualCrc) {
                                throw new CorruptionError(this.path, chunkInfo.fileOffset, chunkStoredCrc, chunkActualCrc, 'wal', 'TX_DATA CRC mismatch on commit replay');
                            }

                            const chunkLsmCount = chunkBuf.readUInt16BE(13);
                            // eslint-disable-next-line no-await-in-loop
                            await this._dispatchMultiLsmGroups(
                                chunkBuf,
                                TX_DATA_HEADER_SIZE,
                                chunkLsmCount,
                                activeChunkedTx.scope === 0 ? null : multiLsmCallback,
                                callback,
                                chunkInfo.fileOffset,
                                activeChunkedTx.scope === 0
                            );
                        }

                        activeChunkedTx = null;
                        consumed = TX_COMMIT_RECORD_SIZE;
                        recordCount += 1;
                    } else if (type === 2) {
                        if (buffer.length < 5) break;
                        const count = buffer.readUInt32BE(1);

                        if (count > MAX_BATCH_ENTRIES) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption(`Batch count ${count} exceeds limit`);
                            return recordCount;
                        }

                        let tempOffset = 5;
                        let needMore = false;
                        let corrupt = false;

                        for (let i = 0; i < count; i++) {
                            if (buffer.length < tempOffset + 9) {
                                if (tempOffset + 9 + 4 > MAX_WAL_RECORD_SIZE) {
                                    corrupt = true;
                                } else {
                                    needMore = true;
                                }
                                break;
                            }
                            const entryType = buffer.readUInt8(tempOffset);
                            if (entryType !== 0 && entryType !== 1) {
                                corrupt = true;
                                break;
                            }
                            const keyLen = buffer.readUInt32BE(tempOffset + 1);
                            const valLen = buffer.readUInt32BE(tempOffset + 5);
                            const entryLen = 1 + 8 + keyLen + valLen;

                            if (
                                keyLen > MAX_KEY_LENGTH ||
                                valLen > MAX_VALUE_LENGTH ||
                                tempOffset + entryLen + 4 > MAX_WAL_RECORD_SIZE
                            ) {
                                corrupt = true;
                                break;
                            }

                            if (buffer.length < tempOffset + entryLen) {
                                needMore = true;
                                break;
                            }
                            tempOffset += entryLen;
                        }

                        if (corrupt) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Invalid batch entry header or length');
                            return recordCount;
                        }
                        if (needMore) break;

                        const totalBatchLen = tempOffset + 4;
                        if (buffer.length < totalBatchLen) break;

                        const dataBuf = buffer.subarray(0, totalBatchLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalBatchLen - 4);
                        const actualCrc = crc32(dataBuf);

                        if (actualCrc !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Batch CRC mismatch', totalBatchLen, storedCrc, actualCrc);
                            return recordCount;
                        }

                        let entryOffset = 5;
                        for (let i = 0; i < count; i++) {
                            const entryType = buffer.readUInt8(entryOffset);
                            const keyLen = buffer.readUInt32BE(entryOffset + 1);
                            const valLen = buffer.readUInt32BE(entryOffset + 5);
                            const key = buffer.subarray(entryOffset + 9, entryOffset + 9 + keyLen).toString();

                            let value = null;
                            if (entryType === 0) {
                                try {
                                    const valBuf = buffer.subarray(entryOffset + 9 + keyLen, entryOffset + 9 + keyLen + valLen);
                                    value = binaryDecode(valBuf);
                                } catch (parseError) {
                                    throw new Error(`CRITICAL WAL INTEGRITY FAILURE: Binary decode error in valid-CRC batch at ${offset}. Error: ${parseError.message}`);
                                }
                            }
                            // eslint-disable-next-line no-await-in-loop
                            await callback({ type: entryType === 0 ? 'put' : 'del', key, value });
                            entryOffset += 1 + 8 + keyLen + valLen;
                        }

                        consumed = totalBatchLen;
                        recordCount += 1;

                    } else if (type === 3) {
                        if (buffer.length < 3) break;
                        const lsmCount = buffer.readUInt16BE(1);

                        if (lsmCount > MAX_LSM_GROUPS) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption(`Multi-LSM group count ${lsmCount} exceeds limit`);
                            return recordCount;
                        }

                        let tempOffset = 3;
                        let needMore = false;
                        let corrupt = false;

                        for (let lsmIdx = 0; lsmIdx < lsmCount; lsmIdx++) {
                            if (buffer.length < tempOffset + 2) {
                                needMore = true;
                                break;
                            }
                            const nameLen = buffer.readUInt16BE(tempOffset);
                            if (tempOffset + 2 + nameLen + 4 + 4 > MAX_WAL_RECORD_SIZE) {
                                corrupt = true;
                                break;
                            }
                            if (buffer.length < tempOffset + 2 + nameLen + 4) {
                                needMore = true;
                                break;
                            }
                            const entryCount = buffer.readUInt32BE(tempOffset + 2 + nameLen);
                            if (entryCount > MAX_BATCH_ENTRIES) {
                                corrupt = true;
                                break;
                            }
                            tempOffset += 2 + nameLen + 4;

                            for (let i = 0; i < entryCount; i++) {
                                if (buffer.length < tempOffset + 9) {
                                    if (tempOffset + 9 + 4 > MAX_WAL_RECORD_SIZE) {
                                        corrupt = true;
                                    } else {
                                        needMore = true;
                                    }
                                    break;
                                }
                                const entryType = buffer.readUInt8(tempOffset);
                                if (entryType !== 0 && entryType !== 1) {
                                    corrupt = true;
                                    break;
                                }
                                const keyLen = buffer.readUInt32BE(tempOffset + 1);
                                const valLen = buffer.readUInt32BE(tempOffset + 5);
                                const entryLen = 1 + 8 + keyLen + valLen;
                                if (
                                    keyLen > MAX_KEY_LENGTH ||
                                    valLen > MAX_VALUE_LENGTH ||
                                    tempOffset + entryLen + 4 > MAX_WAL_RECORD_SIZE
                                ) {
                                    corrupt = true;
                                    break;
                                }
                                if (buffer.length < tempOffset + entryLen) {
                                    needMore = true;
                                    break;
                                }
                                tempOffset += entryLen;
                            }
                            if (corrupt || needMore) break;
                        }

                        if (corrupt) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Invalid Multi-LSM entry header or length');
                            return recordCount;
                        }
                        if (needMore) break;

                        const totalBatchLen = tempOffset + 4;
                        if (buffer.length < totalBatchLen) break;

                        const dataBuf = buffer.subarray(0, totalBatchLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalBatchLen - 4);
                        const actualCrc = crc32(dataBuf);

                        if (actualCrc !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Multi-LSM CRC mismatch', totalBatchLen, storedCrc, actualCrc);
                            return recordCount;
                        }

                        let entryOffset = 3;
                        for (let lsmIdx = 0; lsmIdx < lsmCount; lsmIdx++) {
                            const nameLen = buffer.readUInt16BE(entryOffset);
                            const lsmName = buffer.subarray(entryOffset + 2, entryOffset + 2 + nameLen).toString('utf8');
                            const entryCount = buffer.readUInt32BE(entryOffset + 2 + nameLen);
                            entryOffset += 2 + nameLen + 4;

                            for (let i = 0; i < entryCount; i++) {
                                const entryType = buffer.readUInt8(entryOffset);
                                const keyLen = buffer.readUInt32BE(entryOffset + 1);
                                const valLen = buffer.readUInt32BE(entryOffset + 5);
                                const key = buffer.subarray(entryOffset + 9, entryOffset + 9 + keyLen).toString();

                                let value = null;
                                if (entryType === 0) {
                                    try {
                                        const valBuf = buffer.subarray(entryOffset + 9 + keyLen, entryOffset + 9 + keyLen + valLen);
                                        value = binaryDecode(valBuf);
                                    } catch (parseError) {
                                        throw new Error(`CRITICAL WAL INTEGRITY FAILURE: Binary decode error in Multi-LSM batch at ${offset}. Error: ${parseError.message}`);
                                    }
                                }

                                if (multiLsmCallback) {
                                    // eslint-disable-next-line no-await-in-loop
                                    await multiLsmCallback(lsmName, { type: entryType === 0 ? 'put' : 'del', key, value });
                                } else if (lsmName === 'primary') {
                                    // eslint-disable-next-line no-await-in-loop
                                    await callback({ type: entryType === 0 ? 'put' : 'del', key, value });
                                }
                                entryOffset += 1 + 8 + keyLen + valLen;
                            }
                        }

                        consumed = totalBatchLen;
                        recordCount += 1;

                    } else if (type === 0 || type === 1) {
                        if (buffer.length < 9) break;
                        const keyLen = buffer.readUInt32BE(1);
                        const valLen = buffer.readUInt32BE(5);
                        const totalRecordLen = 9 + keyLen + valLen + 4;

                        if (
                            keyLen > MAX_KEY_LENGTH ||
                            valLen > MAX_VALUE_LENGTH ||
                            totalRecordLen > MAX_WAL_RECORD_SIZE
                        ) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Single entry length exceeds limit');
                            return recordCount;
                        }

                        if (buffer.length < totalRecordLen) break;

                        const dataBuf = buffer.subarray(0, totalRecordLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalRecordLen - 4);
                        const actualCrc = crc32(dataBuf);

                        if (actualCrc !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await handleCorruption('Single entry CRC mismatch', totalRecordLen, storedCrc, actualCrc);
                            return recordCount;
                        }

                        const key = buffer.subarray(9, 9 + keyLen).toString();
                        let value = null;
                        if (type === 0) {
                            const valBuf = buffer.subarray(9 + keyLen, 9 + keyLen + valLen);
                            try {
                                value = binaryDecode(valBuf);
                            } catch (parseError) {
                                throw new Error(`CRITICAL WAL INTEGRITY FAILURE: Binary decode error in valid-CRC record at ${offset}. Error: ${parseError.message}`);
                            }
                        }

                        // eslint-disable-next-line no-await-in-loop
                        await callback({ type: type === 0 ? 'put' : 'del', key, value });
                        consumed = totalRecordLen;
                        recordCount += 1;

                    } else {
                        // Reject unknown record type bytes immediately so corrupt bytes never misparse lengths
                        // eslint-disable-next-line no-await-in-loop
                        await handleCorruption(`Invalid record type ${type}`);
                        return recordCount;
                    }

                    bufStart += consumed;
                    offset += consumed;
                }

                // Guard against an incomplete/malformed tail exceeding the maximum allowed record size
                if ((bufEnd - bufStart) > MAX_WAL_RECORD_SIZE) {
                    // eslint-disable-next-line no-await-in-loop
                    await handleCorruption(`Buffered tail exceeds ${MAX_WAL_RECORD_SIZE} bytes`);
                    return recordCount;
                }
            }

            const trailingBytes = bufEnd - bufStart;
            if (activeChunkedTx !== null) {
                if (readOnly) {
                    throw new Error(`Truncated chunked WAL transaction in ${this.path} at offset ${activeChunkedTx.startOffset}`);
                }
                console.warn(`WAL Warning: Uncommitted chunked transaction at offset ${activeChunkedTx.startOffset}. Truncating.`);
                await handle.truncate(activeChunkedTx.startOffset);
                await handle.sync();
                offset = activeChunkedTx.startOffset;
            } else if (trailingBytes > 0) {
                if (readOnly) {
                    throw new Error(`Truncated WAL record in ${this.path}: ${trailingBytes} trailing bytes`);
                }
                console.warn(`WAL Warning: ${trailingBytes} bytes of incomplete data at end of file. Truncating.`);
                await handle.truncate(offset);
                await handle.sync();
            }

            return recordCount;
        } finally {
            if (!versionRejected) {
                this.bytesWritten = offset;
                if (offset === 0) {
                    this.formatVersion = this._targetFormatVersion;
                    this._headerWritten = (this.formatVersion === WAL_FORMAT_V1);
                }
            }
            if (handle) await handle.close();
        }
    }

    _inspectMultiLsmGroups(buffer, startOffset, lsmCount) {
        let tempOffset = startOffset;
        for (let lsmIdx = 0; lsmIdx < lsmCount; lsmIdx++) {
            if (buffer.length < tempOffset + 2) {
                return { needMore: true, corrupt: false, endOffset: tempOffset };
            }
            const nameLen = buffer.readUInt16BE(tempOffset);
            if (tempOffset + 2 + nameLen + 4 + 4 > MAX_WAL_RECORD_SIZE) {
                return { needMore: false, corrupt: true, endOffset: tempOffset };
            }
            if (buffer.length < tempOffset + 2 + nameLen + 4) {
                return { needMore: true, corrupt: false, endOffset: tempOffset };
            }
            const entryCount = buffer.readUInt32BE(tempOffset + 2 + nameLen);
            if (entryCount > MAX_BATCH_ENTRIES) {
                return { needMore: false, corrupt: true, endOffset: tempOffset };
            }
            tempOffset += 2 + nameLen + 4;

            for (let i = 0; i < entryCount; i++) {
                if (buffer.length < tempOffset + 9) {
                    if (tempOffset + 9 + 4 > MAX_WAL_RECORD_SIZE) {
                        return { needMore: false, corrupt: true, endOffset: tempOffset };
                    }
                    return { needMore: true, corrupt: false, endOffset: tempOffset };
                }
                const entryType = buffer.readUInt8(tempOffset);
                if (entryType !== 0 && entryType !== 1) {
                    return { needMore: false, corrupt: true, endOffset: tempOffset };
                }
                const keyLen = buffer.readUInt32BE(tempOffset + 1);
                const valLen = buffer.readUInt32BE(tempOffset + 5);
                const entryLen = 1 + 8 + keyLen + valLen;
                if (
                    keyLen > MAX_KEY_LENGTH ||
                    valLen > MAX_VALUE_LENGTH ||
                    tempOffset + entryLen + 4 > MAX_WAL_RECORD_SIZE
                ) {
                    return { needMore: false, corrupt: true, endOffset: tempOffset };
                }
                if (buffer.length < tempOffset + entryLen) {
                    return { needMore: true, corrupt: false, endOffset: tempOffset };
                }
                tempOffset += entryLen;
            }
        }
        return { needMore: false, corrupt: false, endOffset: tempOffset };
    }

    async _dispatchMultiLsmGroups(buffer, startOffset, lsmCount, multiLsmCallback, callback, recordOffset, forceSingleCallback = false) {
        let entryOffset = startOffset;
        for (let lsmIdx = 0; lsmIdx < lsmCount; lsmIdx++) {
            const nameLen = buffer.readUInt16BE(entryOffset);
            const lsmName = nameLen > 0
                ? buffer.subarray(entryOffset + 2, entryOffset + 2 + nameLen).toString('utf8')
                : 'primary';
            const entryCount = buffer.readUInt32BE(entryOffset + 2 + nameLen);
            entryOffset += 2 + nameLen + 4;

            for (let i = 0; i < entryCount; i++) {
                const entryType = buffer.readUInt8(entryOffset);
                const keyLen = buffer.readUInt32BE(entryOffset + 1);
                const valLen = buffer.readUInt32BE(entryOffset + 5);
                const key = buffer.subarray(entryOffset + 9, entryOffset + 9 + keyLen).toString();

                let value = null;
                if (entryType === 0) {
                    try {
                        const valBuf = buffer.subarray(entryOffset + 9 + keyLen, entryOffset + 9 + keyLen + valLen);
                        value = binaryDecode(valBuf);
                    } catch (parseError) {
                        throw new Error(`CRITICAL WAL INTEGRITY FAILURE: Binary decode error in Multi-LSM batch at ${recordOffset}. Error: ${parseError.message}`);
                    }
                }

                const entryObj = { type: entryType === 0 ? 'put' : 'del', key, value };
                if (!forceSingleCallback && multiLsmCallback) {
                    // eslint-disable-next-line no-await-in-loop
                    await multiLsmCallback(lsmName, entryObj);
                } else if (forceSingleCallback || lsmName === 'primary') {
                    // eslint-disable-next-line no-await-in-loop
                    await callback(entryObj);
                }
                entryOffset += 1 + 8 + keyLen + valLen;
            }
        }
    }

    /**
     * Atomically trim the already-archived prefix `[0 .. prefixBytes)` from the WAL while
     * preserving any concurrent appends at `[prefixBytes .. end)` with an intact WAL header.
     * @param {number} prefixBytes - Byte offset boundary to discard
     * @returns {Promise<void>}
     */
    async trimPrefix(prefixBytes) {
        await this.flushPending();
        await this._ioMutex.runExclusive(async () => {
            if (!this.fd || !Number.isSafeInteger(prefixBytes) || prefixBytes <= 0) {
                return;
            }
            const stat = await this.fd.stat();
            const currentSize = stat.size;
            if (prefixBytes >= currentSize) {
                await this._truncateUnlocked();
                return;
            }

            const tmpPath = `${this.path}.trim.tmp`;
            const CHUNK_SIZE = 64 * 1024;
            const copyBuf = Buffer.allocUnsafe(CHUNK_SIZE);
            let tmpHandle = null;
            let newSize = 0;

            try {
                tmpHandle = await this.env.fs.open(tmpPath, 'w');
                if (this._targetFormatVersion >= WAL_FORMAT_V2) {
                    const hdr = encodeWalHeader(this._targetFormatVersion);
                    await writeAll(tmpHandle, hdr, tmpPath);
                    newSize += hdr.length;
                }

                let readPos = prefixBytes;
                while (readPos < currentSize) {
                    const toRead = Math.min(CHUNK_SIZE, currentSize - readPos);
                    // eslint-disable-next-line no-await-in-loop
                    const { bytesRead } = await this.fd.read(copyBuf, 0, toRead, readPos);
                    if (bytesRead === 0) break;
                    // eslint-disable-next-line no-await-in-loop
                    await writeAll(tmpHandle, copyBuf.subarray(0, bytesRead), tmpPath);
                    readPos += bytesRead;
                    newSize += bytesRead;
                }

                await tmpHandle.sync();
                await tmpHandle.close();
                tmpHandle = null;

                await this.env.fs.rename(tmpPath, this.path);
                await fsyncDirectory(this.directory, this.env);

                await this.fd.close();
                this.fd = await this.env.fs.open(this.path, 'a+');
                this.bytesWritten = newSize;
                this._dirtyTailOffset = null;
                this.formatVersion = this._targetFormatVersion;
                this._headerWritten = (this._targetFormatVersion >= WAL_FORMAT_V2);
            } catch (err) {
                if (tmpHandle) {
                    await tmpHandle.close().catch(() => {});
                }
                await this.env.fs.unlink(tmpPath).catch(() => {});
                throw err;
            }
        });
    }

    /**
     * Truncate the WAL file to zero bytes and fsync it.
     */
    async truncate() {
        await this.flushPending();
        await this._ioMutex.runExclusive(async () => {
            await this._truncateUnlocked();
        });
    }

    /**
     * Conditionally truncate the WAL under the internal I/O mutex so concurrent
     * appends cannot slip between the emptiness check and the truncation.
     * @param {() => boolean} predicate - Must return true while holding the I/O lock to proceed
     * @returns {Promise<boolean>} True if truncation was performed
     */
    async truncateIf(predicate) {
        await this.flushPending();
        return this._ioMutex.runExclusive(async () => {
            if (!predicate()) {
                return false;
            }
            await this._truncateUnlocked();
            return true;
        });
    }

    async _rewindDirtyTailUnlocked() {
        if (this._dirtyTailOffset === null) {
            return;
        }
        const targetOffset = this._dirtyTailOffset;
        if (!this.fd) {
            this.fd = await this.env.fs.open(this.path, 'a+');
        }
        await this.fd.truncate(targetOffset);
        await this.fd.sync();
        if (targetOffset === 0) {
            this._headerWritten = (this.formatVersion === WAL_FORMAT_V1);
        }
        this._dirtyTailOffset = null;
    }

    async _truncateUnlocked() {
        if (this.fd) {
            await this.fd.truncate(0);
            await this.fd.sync();
            // Reopen in append mode so the file offset resets cleanly on all platforms
            await this.fd.close();
            this.fd = await this.env.fs.open(this.path, 'a+');
            this.bytesWritten = 0;
            this._dirtyTailOffset = null;
            // Allow empty/upgraded WAL to adopt the target format version on its next write.
            this.formatVersion = this._targetFormatVersion;
            this._headerWritten = (this.formatVersion === WAL_FORMAT_V1);
        }
    }

    _hasValidRecordInBuffer(scanBuf) {
        for (let p = 0; p + 13 <= scanBuf.length; p++) {
            const type = scanBuf.readUInt8(p);
            if (type === 0 || type === 1) {
                const keyLen = scanBuf.readUInt32BE(p + 1);
                const valLen = scanBuf.readUInt32BE(p + 5);
                const totalLen = 9 + keyLen + valLen + 4;
                if (
                    keyLen > 0 &&
                    keyLen <= MAX_KEY_LENGTH &&
                    valLen <= MAX_VALUE_LENGTH &&
                    totalLen <= MAX_WAL_RECORD_SIZE &&
                    p + totalLen <= scanBuf.length
                ) {
                    const storedCrc = scanBuf.readUInt32BE(p + totalLen - 4);
                    if (crc32(scanBuf.subarray(p, p + totalLen - 4)) === storedCrc) {
                        return true;
                    }
                }
            } else if (type === 2) {
                const count = scanBuf.readUInt32BE(p + 1);
                if (count > 0 && count <= MAX_BATCH_ENTRIES) {
                    let temp = p + 5;
                    let ok = true;
                    for (let i = 0; i < count; i++) {
                        if (temp + 9 > scanBuf.length) {
                            ok = false;
                            break;
                        }
                        const entryType = scanBuf.readUInt8(temp);
                        if (entryType !== 0 && entryType !== 1) {
                            ok = false;
                            break;
                        }
                        const keyLen = scanBuf.readUInt32BE(temp + 1);
                        const valLen = scanBuf.readUInt32BE(temp + 5);
                        const entryLen = 1 + 8 + keyLen + valLen;
                        if (
                            keyLen === 0 ||
                            keyLen > MAX_KEY_LENGTH ||
                            valLen > MAX_VALUE_LENGTH ||
                            (temp - p) + entryLen + 4 > MAX_WAL_RECORD_SIZE ||
                            temp + entryLen + 4 > scanBuf.length
                        ) {
                            ok = false;
                            break;
                        }
                        temp += entryLen;
                    }
                    if (ok && temp + 4 <= scanBuf.length) {
                        const storedCrc = scanBuf.readUInt32BE(temp);
                        if (crc32(scanBuf.subarray(p, temp)) === storedCrc) {
                            return true;
                        }
                    }
                }
            } else if (type === 3) {
                const lsmCount = scanBuf.readUInt16BE(p + 1);
                if (lsmCount > 0 && lsmCount <= MAX_LSM_GROUPS) {
                    let temp = p + 3;
                    let ok = true;
                    for (let g = 0; g < lsmCount; g++) {
                        if (temp + 2 > scanBuf.length) {
                            ok = false;
                            break;
                        }
                        const nameLen = scanBuf.readUInt16BE(temp);
                        if (
                            nameLen === 0 ||
                            (temp - p) + 2 + nameLen + 4 + 4 > MAX_WAL_RECORD_SIZE ||
                            temp + 2 + nameLen + 4 > scanBuf.length
                        ) {
                            ok = false;
                            break;
                        }
                        const entryCount = scanBuf.readUInt32BE(temp + 2 + nameLen);
                        if (entryCount > MAX_BATCH_ENTRIES) {
                            ok = false;
                            break;
                        }
                        temp += 2 + nameLen + 4;
                        for (let i = 0; i < entryCount; i++) {
                            if (temp + 9 > scanBuf.length) {
                                ok = false;
                                break;
                            }
                            const entryType = scanBuf.readUInt8(temp);
                            if (entryType !== 0 && entryType !== 1) {
                                ok = false;
                                break;
                            }
                            const keyLen = scanBuf.readUInt32BE(temp + 1);
                            const valLen = scanBuf.readUInt32BE(temp + 5);
                            const entryLen = 1 + 8 + keyLen + valLen;
                            if (
                                keyLen === 0 ||
                                keyLen > MAX_KEY_LENGTH ||
                                valLen > MAX_VALUE_LENGTH ||
                                (temp - p) + entryLen + 4 > MAX_WAL_RECORD_SIZE ||
                                temp + entryLen + 4 > scanBuf.length
                            ) {
                                ok = false;
                                break;
                            }
                            temp += entryLen;
                        }
                        if (!ok) break;
                    }
                    if (ok && temp + 4 <= scanBuf.length) {
                        const storedCrc = scanBuf.readUInt32BE(temp);
                        if (crc32(scanBuf.subarray(p, temp)) === storedCrc) {
                            return true;
                        }
                    }
                }
            } else if (type === WAL_RECORD_TX_BEGIN) {
                if (p + TX_BEGIN_RECORD_SIZE <= scanBuf.length) {
                    const scope = scanBuf.readUInt8(p + 9);
                    const storedCrc = scanBuf.readUInt32BE(p + TX_BEGIN_RECORD_SIZE - 4);
                    if ((scope === 0 || scope === 1) && crc32(scanBuf.subarray(p, p + TX_BEGIN_RECORD_SIZE - 4)) === storedCrc) {
                        return true;
                    }
                }
            } else if (type === WAL_RECORD_TX_COMMIT) {
                if (p + TX_COMMIT_RECORD_SIZE <= scanBuf.length) {
                    const storedCrc = scanBuf.readUInt32BE(p + TX_COMMIT_RECORD_SIZE - 4);
                    if (crc32(scanBuf.subarray(p, p + TX_COMMIT_RECORD_SIZE - 4)) === storedCrc) {
                        return true;
                    }
                }
            } else if (type === WAL_RECORD_TX_DATA) {
                if (p + TX_DATA_HEADER_SIZE <= scanBuf.length) {
                    const lsmCount = scanBuf.readUInt16BE(p + 13);
                    if (lsmCount > 0 && lsmCount <= MAX_LSM_GROUPS) {
                        const res = this._inspectMultiLsmGroups(scanBuf.subarray(p), TX_DATA_HEADER_SIZE, lsmCount);
                        if (!res.corrupt && !res.needMore && p + res.endOffset + 4 <= scanBuf.length) {
                            const storedCrc = scanBuf.readUInt32BE(p + res.endOffset);
                            if (crc32(scanBuf.subarray(p, p + res.endOffset)) === storedCrc) {
                                return true;
                            }
                        }
                    }
                }
            }
        }
        return false;
    }

    /**
     * Close the WAL file descriptor.
     */
    async close() {
        await this.flushPending();
        await this._ioMutex.runExclusive(async () => {
            if (this.fd) {
                await this.fd.close();
                this.fd = null;
            }
        });
    }
}
