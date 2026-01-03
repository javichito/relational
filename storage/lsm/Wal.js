import fs from 'fs';
import path from 'path';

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
        this.fd = null;
    }

    async open() {
        if (!fs.existsSync(this.directory)) {
            fs.mkdirSync(this.directory, { recursive: true });
        }
        await new Promise((resolve, reject) => {
            fs.open(this.path, 'a+', (err, fd) => {
                if (err) reject(err);
                else {
                    this.fd = fd;
                    resolve();
                }
            });
        });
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
        const valBuf = entry.type === 'put' ? Buffer.from(JSON.stringify(entry.value)) : Buffer.alloc(0);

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
        await new Promise((resolve, reject) => {
            fs.write(this.fd, buf, 0, buf.length, null, (err) => {
                if (err) reject(err);
                else resolve();
            });
        });
        await new Promise((resolve, reject) => {
            fs.fsync(this.fd, (err) => (err ? reject(err) : resolve()));
        });
    }

    async replay(callback) {
        if (!fs.existsSync(this.path)) return;

        const buffer = fs.readFileSync(this.path);
        let offset = 0;

        while (offset < buffer.length) {
            const type = buffer.readUInt8(offset);

            if (type === 2) { // BATCH
                if (offset + 5 > buffer.length) break;
                const count = buffer.readUInt32BE(offset + 1);

                // Parse entries eagerly to calculate total size and verify CRC
                let tempOffset = offset + 5;
                const batchEntries = [];
                let valid = true;

                for (let i = 0; i < count; i++) {
                    if (tempOffset + 9 > buffer.length) { valid = false; break; }
                    const entryType = buffer.readUInt8(tempOffset);
                    const keyLen = buffer.readUInt32BE(tempOffset + 1);
                    const valLen = buffer.readUInt32BE(tempOffset + 5);

                    const entryLen = 1 + 8 + keyLen + valLen; // Type(1) + Len(8) + Data
                    if (tempOffset + entryLen > buffer.length) { valid = false; break; }

                    const key = buffer.subarray(tempOffset + 9, tempOffset + 9 + keyLen).toString();
                    let value = null;
                    if (entryType === 0) {
                        try {
                            value = JSON.parse(buffer.subarray(tempOffset + 9 + keyLen, tempOffset + 9 + keyLen + valLen).toString());
                        } catch (e) {
                            throw new Error(`CRITICAL WAL INTEGRITY FAILURE: Failed to parse value in batch for key '${key}' at offset ${tempOffset} despite valid CRC. Error: ${e.message}`);
                        }
                    }

                    batchEntries.push({ type: entryType === 0 ? 'put' : 'del', key, value });
                    tempOffset += entryLen;
                }

                if (!valid) break; // Incomplete batch

                // Verify CRC
                const totalBatchLen = tempOffset - offset + 4; // Payload + CRC
                if (offset + totalBatchLen > buffer.length) break;

                const dataBuf = buffer.subarray(offset, offset + totalBatchLen - 4);
                const storedCrc = buffer.readUInt32BE(offset + totalBatchLen - 4);

                if (crc32(dataBuf) !== storedCrc) {
                    console.error("WAL Corruption (Batch) detected at offset", offset);
                    break;
                }

                // Apply batch
                for (const en of batchEntries) callback(en);

                offset += totalBatchLen;

            } else { // SINGLE ENTRY
                if (offset + 9 > buffer.length) break;

                const keyLen = buffer.readUInt32BE(offset + 1);
                const valLen = buffer.readUInt32BE(offset + 5);
                const totalRecordLen = 9 + keyLen + valLen + 4; // +CRC

                if (offset + totalRecordLen > buffer.length) break;

                const dataBuf = buffer.subarray(offset, offset + 9 + keyLen + valLen);
                const storedCrc = buffer.readUInt32BE(offset + 9 + keyLen + valLen);

                if (crc32(dataBuf) !== storedCrc) {
                    console.error("WAL Corruption (Single) detected at offset", offset);
                    break;
                }

                const key = buffer.subarray(offset + 9, offset + 9 + keyLen).toString();
                let value = null;
                if (type === 0) {
                    try {
                        value = JSON.parse(buffer.subarray(offset + 9 + keyLen, offset + 9 + keyLen + valLen).toString());
                    } catch (e) {
                        throw new Error(`CRITICAL WAL INTEGRITY FAILURE: Failed to parse value for key '${key}' at offset ${offset} despite valid CRC. This indicates logic corruption. Error: ${e.message}`);
                    }
                }

                callback({ type: type === 0 ? 'put' : 'del', key, value });
                offset += totalRecordLen;
            }
        }
    }

    async truncate() {
        if (this.fd) {
            await new Promise((resolve, reject) => fs.ftruncate(this.fd, 0, (err) => (err ? reject(err) : resolve())));
            await new Promise((resolve, reject) => fs.fsync(this.fd, (err) => (err ? reject(err) : resolve())));
        }
    }

    async close() {
        if (this.fd) {
            await new Promise((resolve, reject) => fs.close(this.fd, (err) => (err ? reject(err) : resolve())));
            this.fd = null;
        }
    }
}
