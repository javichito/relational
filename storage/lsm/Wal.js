import fs from 'node:fs/promises';
import path from 'path';
import { encode as binaryEncode, decode as binaryDecode } from './BinaryCodec.js';
import Mutex from '../../utils/Mutex.js';

// Hard caps prevent corrupt length prefixes from triggering unbounded buffering or OOM during replay.
export const MAX_WAL_RECORD_SIZE = 64 * 1024 * 1024; // 64 MB
const MAX_KEY_LENGTH = 16 * 1024 * 1024; // 16 MB
const MAX_VALUE_LENGTH = 64 * 1024 * 1024; // 64 MB
const MAX_BATCH_ENTRIES = 1_000_000;
const MAX_LSM_GROUPS = 4096;

const crcTable = new Int32Array(256);
for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) {
        c = (c & 1) ? (0xEDB88320 ^ (c >>> 1)) : (c >>> 1);
    }
    crcTable[i] = c;
}

function crc32(buffer) {
    let crc = -1;
    for (let i = 0; i < buffer.length; i++) {
        crc = (crc >>> 8) ^ crcTable[(crc ^ buffer[i]) & 0xFF];
    }
    return (crc ^ -1) >>> 0;
}

/**
 * Append-only, CRC32-protected Write-Ahead Log supporting single entries,
 * single-LSM batches, and atomic multi-LSM batches.
 */
export class Wal {
    /**
     * @param {string} directory - Directory containing the WAL file
     * @param {string} [filename='memtable.log'] - WAL file name within directory
     */
    constructor(directory, filename = 'memtable.log') {
        this.directory = directory;
        this.filename = filename;
        this.path = path.join(directory, filename);
        /** @type {fs.FileHandle|null} */
        this.fd = null;
        this.bytesWritten = 0;
        // Serialize file handle operations so truncate/reopen never races with appends.
        this._ioMutex = new Mutex();
    }

    /**
     * Approximate current size of the WAL file in bytes.
     * @returns {number}
     */
    get sizeBytes() {
        return this.bytesWritten;
    }

    /**
     * Open (or create) the WAL file in append+read mode.
     */
    async open() {
        await fs.mkdir(this.directory, { recursive: true });
        this.fd = await fs.open(this.path, 'a+');
        const stats = await this.fd.stat();
        this.bytesWritten = stats.size;
    }

    /**
     * Append a single put or delete record to the WAL and fsync it.
     * @param {{ type: 'put'|'del', key: string, value?: any }} entry
     */
    async append(entry) {
        const buf = this._serializeEntry(entry);
        await this._write(buf);
    }

    /**
     * Append an atomic single-LSM batch record (Type 2) and fsync it.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     */
    async appendBatch(entries) {
        const parts = [];
        let totalLen = 1 + 4;

        const header = Buffer.alloc(5);
        header.writeUInt8(2, 0);
        header.writeUInt32BE(entries.length, 1);
        parts.push(header);

        for (const entry of entries) {
            const entryHeader = Buffer.alloc(1);
            entryHeader.writeUInt8(entry.type === 'put' ? 0 : 1, 0);

            const body = this._serializeEntryBody(entry);

            parts.push(entryHeader);
            parts.push(body);
            totalLen += 1 + body.length;
        }

        totalLen += 4;

        const buf = Buffer.concat(parts, totalLen);
        const dataToCrc = buf.subarray(0, totalLen - 4);
        const checksum = crc32(dataToCrc);
        buf.writeUInt32BE(checksum, totalLen - 4);

        await this._write(buf);
    }

    /**
     * Append an atomic cross-LSM batch record (Type 3) and fsync it.
     * Format: [Type: 1] [LSMCount: 2] [LSM Groups...] [CRC: 4]
     * LSM Group: [NameLen: 2] [Name] [EntryCount: 4] [Entries...]
     * Entry: [Type: 1] [KeyLen: 4] [ValLen: 4] [Key] [Val]
     *
     * @param {Map<string, Array<{ type: 'put'|'del', key: string, value?: any }>>} lsmBatches
     */
    async appendMultiLSMBatch(lsmBatches) {
        if (lsmBatches.size === 0) return;

        const parts = [];
        let totalLen = 1 + 2;

        const header = Buffer.alloc(3);
        header.writeUInt8(3, 0);
        header.writeUInt16BE(lsmBatches.size, 1);
        parts.push(header);

        for (const [lsmName, entries] of lsmBatches) {
            const nameBuf = Buffer.from(lsmName, 'utf8');
            const lsmHeader = Buffer.alloc(2 + nameBuf.length + 4);
            lsmHeader.writeUInt16BE(nameBuf.length, 0);
            nameBuf.copy(lsmHeader, 2);
            lsmHeader.writeUInt32BE(entries.length, 2 + nameBuf.length);
            parts.push(lsmHeader);
            totalLen += lsmHeader.length;

            for (const entry of entries) {
                const entryHeader = Buffer.alloc(1);
                entryHeader.writeUInt8(entry.type === 'put' ? 0 : 1, 0);

                const body = this._serializeEntryBody(entry);

                parts.push(entryHeader);
                parts.push(body);
                totalLen += 1 + body.length;
            }
        }

        totalLen += 4;

        const buf = Buffer.concat(parts, totalLen);
        const dataToCrc = buf.subarray(0, totalLen - 4);
        const checksum = crc32(dataToCrc);
        buf.writeUInt32BE(checksum, totalLen - 4);

        await this._write(buf);
    }

    _serializeEntry(entry) {
        const body = this._serializeEntryBody(entry);
        const totalLen = 1 + body.length + 4;
        const buf = Buffer.alloc(totalLen);

        buf.writeUInt8(entry.type === 'put' ? 0 : 1, 0);
        body.copy(buf, 1);

        const dataToCrc = buf.subarray(0, totalLen - 4);
        const checksum = crc32(dataToCrc);
        buf.writeUInt32BE(checksum, totalLen - 4);

        return buf;
    }

    _serializeEntryBody(entry) {
        const keyBuf = Buffer.from(entry.key);
        const valBuf = entry.type === 'put' ? binaryEncode(entry.value) : Buffer.alloc(0);

        const len = 4 + 4 + keyBuf.length + valBuf.length;
        const buf = Buffer.alloc(len);

        buf.writeUInt32BE(keyBuf.length, 0);
        buf.writeUInt32BE(valBuf.length, 4);

        keyBuf.copy(buf, 8);
        if (entry.type === 'put') {
            valBuf.copy(buf, 8 + keyBuf.length);
        }
        return buf;
    }

    async _write(buf) {
        await this._ioMutex.runExclusive(async () => {
            if (!this.fd) {
                throw new Error(`Cannot write to closed WAL: ${this.path}`);
            }
            let written = 0;
            while (written < buf.length) {
                // eslint-disable-next-line no-await-in-loop
                const { bytesWritten } = await this.fd.write(buf, written, buf.length - written);
                if (bytesWritten === 0) {
                    throw new Error(`WAL write made no progress for ${this.path}`);
                }
                written += bytesWritten;
            }
            // Force durability to disk before acknowledging write completion
            await this.fd.sync();
            this.bytesWritten += buf.length;
        });
    }

    /**
     * Replay WAL entries for crash recovery, truncating any corrupt or partial tail.
     * @param {Function} callback - Called for single/batch entries: callback(entry)
     * @param {Function|null} [multiLsmCallback=null] - Called for multi-LSM entries: multiLsmCallback(lsmName, entry)
     * @returns {Promise<number>} Number of valid WAL records replayed
     */
    async replay(callback, multiLsmCallback = null) {
        let handle = null;
        try {
            handle = await fs.open(this.path, 'r+');
        } catch (e) {
            if (e.code === 'ENOENT') return 0;
            throw e;
        }

        let recordCount = 0;
        let offset = 0;

        try {
            const CHUNK_SIZE = 64 * 1024;
            const readBuf = Buffer.alloc(CHUNK_SIZE);
            let buffer = Buffer.alloc(0);

            const truncateTail = async (reason) => {
                console.error(`WAL Corruption (${reason}) detected at offset ${offset}. Truncating remainder.`);
                await handle.truncate(offset);
                await handle.sync();
            };

            while (true) {
                // eslint-disable-next-line no-await-in-loop
                const { bytesRead } = await handle.read(readBuf, 0, CHUNK_SIZE, null);
                if (bytesRead === 0) break;

                buffer = Buffer.concat([buffer, readBuf.subarray(0, bytesRead)]);

                while (buffer.length > 0) {
                    const type = buffer.readUInt8(0);
                    let consumed = 0;

                    if (type === 2) {
                        if (buffer.length < 5) break;
                        const count = buffer.readUInt32BE(1);

                        if (count > MAX_BATCH_ENTRIES) {
                            // eslint-disable-next-line no-await-in-loop
                            await truncateTail(`Batch count ${count} exceeds limit`);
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
                            await truncateTail('Invalid batch entry header or length');
                            return recordCount;
                        }
                        if (needMore) break;

                        const totalBatchLen = tempOffset + 4;
                        if (buffer.length < totalBatchLen) break;

                        const dataBuf = buffer.subarray(0, totalBatchLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalBatchLen - 4);

                        if (crc32(dataBuf) !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await truncateTail('Batch CRC mismatch');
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
                            await truncateTail(`Multi-LSM group count ${lsmCount} exceeds limit`);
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
                            await truncateTail('Invalid Multi-LSM entry header or length');
                            return recordCount;
                        }
                        if (needMore) break;

                        const totalBatchLen = tempOffset + 4;
                        if (buffer.length < totalBatchLen) break;

                        const dataBuf = buffer.subarray(0, totalBatchLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalBatchLen - 4);

                        if (crc32(dataBuf) !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await truncateTail('Multi-LSM CRC mismatch');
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
                            await truncateTail('Single entry length exceeds limit');
                            return recordCount;
                        }

                        if (buffer.length < totalRecordLen) break;

                        const dataBuf = buffer.subarray(0, totalRecordLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalRecordLen - 4);

                        if (crc32(dataBuf) !== storedCrc) {
                            // eslint-disable-next-line no-await-in-loop
                            await truncateTail('Single entry CRC mismatch');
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
                        await truncateTail(`Invalid record type ${type}`);
                        return recordCount;
                    }

                    buffer = buffer.subarray(consumed);
                    offset += consumed;
                }

                // Guard against an incomplete/malformed tail exceeding the maximum allowed record size
                if (buffer.length > MAX_WAL_RECORD_SIZE) {
                    // eslint-disable-next-line no-await-in-loop
                    await truncateTail(`Buffered tail exceeds ${MAX_WAL_RECORD_SIZE} bytes`);
                    return recordCount;
                }
            }

            if (buffer.length > 0) {
                console.warn(`WAL Warning: ${buffer.length} bytes of incomplete data at end of file. Truncating.`);
                await handle.truncate(offset);
                await handle.sync();
            }

            return recordCount;
        } finally {
            this.bytesWritten = offset;
            if (handle) await handle.close();
        }
    }

    /**
     * Truncate the WAL file to zero bytes and fsync it.
     */
    async truncate() {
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
        return this._ioMutex.runExclusive(async () => {
            if (!predicate()) {
                return false;
            }
            await this._truncateUnlocked();
            return true;
        });
    }

    async _truncateUnlocked() {
        if (this.fd) {
            await this.fd.truncate(0);
            await this.fd.sync();
            // Reopen in append mode so the file offset resets cleanly on all platforms
            await this.fd.close();
            this.fd = await fs.open(this.path, 'a+');
            this.bytesWritten = 0;
        }
    }

    /**
     * Close the WAL file descriptor.
     */
    async close() {
        await this._ioMutex.runExclusive(async () => {
            if (this.fd) {
                await this.fd.close();
                this.fd = null;
            }
        });
    }
}
