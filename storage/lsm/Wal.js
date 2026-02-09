import fs from 'node:fs/promises';
import path from 'path';
import { encode as binaryEncode, decode as binaryDecode } from './BinaryCodec.js';

// Simple CRC32 implementation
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

export class Wal {
    constructor(directory) {
        this.directory = directory;
        this.path = path.join(directory, 'memtable.log');
        /** @type {fs.FileHandle|null} */
        this.fd = null;
    }

    async open() {
        await fs.mkdir(this.directory, { recursive: true });
        this.fd = await fs.open(this.path, 'a+');
    }

    // Entry: { type: 'put'|'del', key: string, value: any }
    async append(entry) {
        const buf = this._serializeEntry(entry);
        await this._write(buf);
    }

    async appendBatch(entries) {
        // Type 2 = Batch
        // [Type: 1] [Count: 4] [Entries...] [CRC: 4]
        // Entry: [Type: 1] [KeyLen: 4] [ValLen: 4] [Key] [Val]

        const parts = [];
        let totalLen = 1 + 4; // Type + Count

        // Header
        const header = Buffer.alloc(5);
        header.writeUInt8(2, 0); // Type 2 = Batch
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

        // CRC placeholder
        totalLen += 4;

        const buf = Buffer.concat(parts, totalLen);

        // payload to CRC: 0 to end-4
        const dataToCrc = buf.subarray(0, totalLen - 4);
        const checksum = crc32(dataToCrc);
        buf.writeUInt32BE(checksum, totalLen - 4);

        await this._write(buf);
    }

    /**
     * Append a multi-LSM batch for atomic cross-LSM writes.
     * Type 3 = Multi-LSM Batch
     * Format: [Type: 1] [LSMCount: 2] [LSM Groups...] [CRC: 4]
     * LSM Group: [NameLen: 2] [Name] [EntryCount: 4] [Entries...]
     * Entry: [Type: 1] [KeyLen: 4] [ValLen: 4] [Key] [Val]
     * 
     * @param {Map<string, Array>} lsmBatches - Map of LSM name to entries
     */
    async appendMultiLSMBatch(lsmBatches) {
        if (lsmBatches.size === 0) return;

        const parts = [];
        let totalLen = 1 + 2; // Type + LSMCount

        // Header: Type 3 + LSM count
        const header = Buffer.alloc(3);
        header.writeUInt8(3, 0); // Type 3 = Multi-LSM Batch
        header.writeUInt16BE(lsmBatches.size, 1);
        parts.push(header);

        for (const [lsmName, entries] of lsmBatches) {
            // LSM name header
            const nameBuf = Buffer.from(lsmName, 'utf8');
            const lsmHeader = Buffer.alloc(2 + nameBuf.length + 4);
            lsmHeader.writeUInt16BE(nameBuf.length, 0);
            nameBuf.copy(lsmHeader, 2);
            lsmHeader.writeUInt32BE(entries.length, 2 + nameBuf.length);
            parts.push(lsmHeader);
            totalLen += lsmHeader.length;

            // Entries for this LSM
            for (const entry of entries) {
                const entryHeader = Buffer.alloc(1);
                entryHeader.writeUInt8(entry.type === 'put' ? 0 : 1, 0);

                const body = this._serializeEntryBody(entry);

                parts.push(entryHeader);
                parts.push(body);
                totalLen += 1 + body.length;
            }
        }

        // CRC placeholder
        totalLen += 4;

        const buf = Buffer.concat(parts, totalLen);

        // CRC covers everything except the CRC itself
        const dataToCrc = buf.subarray(0, totalLen - 4);
        const checksum = crc32(dataToCrc);
        buf.writeUInt32BE(checksum, totalLen - 4);

        await this._write(buf);
    }

    _serializeEntry(entry) {
        // [Type: 1] [Body...] [CRC: 4]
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
        // [KeyLen: 4] [ValLen: 4] [Key] [Val]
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
        // Write to internal buffer
        await this.fd.write(buf);
        // FORCE SYNC TO DISK for ACID compliance
        await this.fd.sync();
    }

    /**
     * Replay WAL entries for recovery.
     * @param {Function} callback - Called for single/batch entries: callback(entry)
     * @param {Function} multiLsmCallback - Called for multi-LSM entries: multiLsmCallback(lsmName, entry)
     */
    async replay(callback, multiLsmCallback = null) {
        let handle = null;
        try {
            handle = await fs.open(this.path, 'r+');
        } catch (e) {
            if (e.code === 'ENOENT') return; // File doesn't exist, nothing to replay
            throw e;
        }

        try {
            const CHUNK_SIZE = 64 * 1024; // 64KB chunks
            const readBuf = Buffer.alloc(CHUNK_SIZE);
            let buffer = Buffer.alloc(0);
            let offset = 0; // Logical offset in file for error reporting

            while (true) {
                // eslint-disable-next-line no-await-in-loop
                const { bytesRead } = await handle.read(readBuf, 0, CHUNK_SIZE, null); // null position -> current
                if (bytesRead === 0) break;

                // Append new data to holding buffer
                buffer = Buffer.concat([buffer, readBuf.subarray(0, bytesRead)]);

                // Try to parse as many records as possible
                while (buffer.length > 0) {
                    const type = buffer.readUInt8(0);
                    let consumed = 0;

                    if (type === 2) { // BATCH
                        if (buffer.length < 5) break; // Need more data for header
                        const count = buffer.readUInt32BE(1);

                        // To validate batch, we must parse it fully. 
                        // Scan ahead to find total length
                        let tempOffset = 5;
                        let valid = true;

                        // We need to calculate expected length to see if we have full batch in buffer
                        // This requires "dry run" parsing of entries
                        for (let i = 0; i < count; i++) {
                            if (buffer.length < tempOffset + 9) { valid = false; break; }
                            const keyLen = buffer.readUInt32BE(tempOffset + 1);
                            const valLen = buffer.readUInt32BE(tempOffset + 5);
                            const entryLen = 1 + 8 + keyLen + valLen;

                            if (buffer.length < tempOffset + entryLen) { valid = false; break; }
                            tempOffset += entryLen;
                        }

                        if (!valid) break; // Need more data

                        // Check CRC
                        const totalBatchLen = tempOffset + 4; // Payload + CRC
                        if (buffer.length < totalBatchLen) break;

                        const dataBuf = buffer.subarray(0, totalBatchLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalBatchLen - 4);

                        if (crc32(dataBuf) !== storedCrc) {
                            console.error(`WAL Corruption (Batch) detected at offset ${offset}. Truncating remainder.`);
                            // eslint-disable-next-line no-await-in-loop
                            await handle.truncate(offset);
                            // eslint-disable-next-line no-await-in-loop
                            await handle.sync();
                            return;
                        }

                        // Apply batch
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

                    } else if (type === 3) { // MULTI-LSM BATCH
                        if (buffer.length < 3) break; // Need header
                        const lsmCount = buffer.readUInt16BE(1);

                        // Dry run to calculate total length
                        let tempOffset = 3;
                        let valid = true;

                        for (let lsmIdx = 0; lsmIdx < lsmCount; lsmIdx++) {
                            if (buffer.length < tempOffset + 2) { valid = false; break; }
                            const nameLen = buffer.readUInt16BE(tempOffset);
                            if (buffer.length < tempOffset + 2 + nameLen + 4) { valid = false; break; }
                            const entryCount = buffer.readUInt32BE(tempOffset + 2 + nameLen);
                            tempOffset += 2 + nameLen + 4;

                            for (let i = 0; i < entryCount; i++) {
                                if (buffer.length < tempOffset + 9) { valid = false; break; }
                                const keyLen = buffer.readUInt32BE(tempOffset + 1);
                                const valLen = buffer.readUInt32BE(tempOffset + 5);
                                const entryLen = 1 + 8 + keyLen + valLen;
                                if (buffer.length < tempOffset + entryLen) { valid = false; break; }
                                tempOffset += entryLen;
                            }
                            if (!valid) break;
                        }

                        if (!valid) break; // Need more data

                        // Check CRC
                        const totalBatchLen = tempOffset + 4;
                        if (buffer.length < totalBatchLen) break;

                        const dataBuf = buffer.subarray(0, totalBatchLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalBatchLen - 4);

                        if (crc32(dataBuf) !== storedCrc) {
                            console.error(`WAL Corruption (Multi-LSM) detected at offset ${offset}. Truncating remainder.`);
                            // eslint-disable-next-line no-await-in-loop
                            await handle.truncate(offset);
                            // eslint-disable-next-line no-await-in-loop
                            await handle.sync();
                            return;
                        }

                        // Apply multi-LSM batch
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

                                // Call with lsmName for multi-LSM entries
                                if (multiLsmCallback) {
                                    // eslint-disable-next-line no-await-in-loop
                                    await multiLsmCallback(lsmName, { type: entryType === 0 ? 'put' : 'del', key, value });
                                } else if (lsmName === 'primary') {
                                    // Fallback: only replay primary LSM entries
                                    // eslint-disable-next-line no-await-in-loop
                                    await callback({ type: entryType === 0 ? 'put' : 'del', key, value });
                                }
                                entryOffset += 1 + 8 + keyLen + valLen;
                            }
                        }

                        consumed = totalBatchLen;

                    } else { // SINGLE ENTRY
                        if (buffer.length < 9) break; // Need header
                        const keyLen = buffer.readUInt32BE(1);
                        const valLen = buffer.readUInt32BE(5);
                        const totalRecordLen = 9 + keyLen + valLen + 4;

                        if (buffer.length < totalRecordLen) break; // Need more data

                        const dataBuf = buffer.subarray(0, totalRecordLen - 4);
                        const storedCrc = buffer.readUInt32BE(totalRecordLen - 4);

                        if (crc32(dataBuf) !== storedCrc) {
                            console.error(`WAL Corruption (Single) detected at offset ${offset}. Truncating remainder.`);
                            // eslint-disable-next-line no-await-in-loop
                            await handle.truncate(offset);
                            // eslint-disable-next-line no-await-in-loop
                            await handle.sync();
                            return;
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
                    }

                    // Advance buffer
                    buffer = buffer.subarray(consumed);
                    offset += consumed;
                }
            }

            // If buffer is not empty here, we have incomplete data at EOF (corrupt tail or partial write)
            if (buffer.length > 0) {
                console.warn(`WAL Warning: ${buffer.length} bytes of incomplete data at end of file. Truncating.`);
                await handle.truncate(offset);
                await handle.sync();
            }

        } finally {
            if (handle) await handle.close();
        }
    }

    async truncate() {
        if (this.fd) {
            await this.fd.truncate(0);
            await this.fd.sync();
            // Reopen to reset offset
            await this.fd.close();
            this.fd = await fs.open(this.path, 'a+');
        }
    }

    async close() {
        if (this.fd) {
            await this.fd.close();
            this.fd = null;
        }
    }
}
