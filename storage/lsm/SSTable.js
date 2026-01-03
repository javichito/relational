import fs from 'fs';
import { BloomFilter } from './BloomFilter.js';

export class SSTable {
    constructor(filePath) {
        this.filePath = filePath;
        this.fd = null;
        this.index = []; // { key: string, offset: number, length: number }
        this.bloom = null;
    }

    async open() {
        this.fd = await new Promise((resolve, reject) => {
            fs.open(this.filePath, 'r', (err, fd) => err ? reject(err) : resolve(fd));
        });

        // Read Footer (Last 24 bytes)
        const stats = await new Promise((resolve, reject) => fs.fstat(this.fd, (err, s) => err ? reject(err) : resolve(s)));
        const fileSize = stats.size;
        if (fileSize < 24) {
            throw new Error(`SSTable too small/corrupt: ${this.filePath}`);
        }

        const footerBuf = Buffer.alloc(24);
        const footerRead = await new Promise((resolve, reject) => {
            fs.read(this.fd, footerBuf, 0, 24, fileSize - 24, (err, n) => err ? reject(err) : resolve(n));
        });

        if (footerRead !== 24) {
            throw new Error(`Failed to read SSTable footer: ${this.filePath}`);
        }

        const indexOffset = Number(footerBuf.readBigUInt64BE(0));
        const bloomOffset = Number(footerBuf.readBigUInt64BE(8));
        const magic = footerBuf.readBigUInt64BE(16);

        if (magic !== 0x1234567890ABCDEfn) {
            throw new Error('Invalid SSTable magic number');
        }

        // Read Index
        const indexLen = bloomOffset - indexOffset;
        const indexBuf = Buffer.alloc(indexLen);
        await new Promise((resolve, reject) => {
            fs.read(this.fd, indexBuf, 0, indexLen, indexOffset, (err) => err ? reject(err) : resolve());
        });
        this.index = SSTable.deserializeIndex(indexBuf);

        // Read Bloom
        const bloomLen = fileSize - 24 - bloomOffset;
        const bloomBuf = Buffer.alloc(bloomLen);
        await new Promise((resolve, reject) => {
            fs.read(this.fd, bloomBuf, 0, bloomLen, bloomOffset, (err) => err ? reject(err) : resolve());
        });
        this.bloom = BloomFilter.deserialize(bloomBuf);
    }

    static deserializeIndex(buffer) {
        const index = [];
        let offset = 0;
        const count = buffer.readUInt32BE(offset);
        offset += 4;

        for (let i = 0; i < count; i++) {
            const keyLen = buffer.readUInt32BE(offset);
            const blockOffset = Number(buffer.readBigUInt64BE(offset + 4));
            const blockLen = buffer.readUInt32BE(offset + 12);
            offset += 16;

            const key = buffer.subarray(offset, offset + keyLen).toString();
            offset += keyLen;

            index.push({ key, offset: blockOffset, length: blockLen });
        }
        return index;
    }

    async get(key) {
        if (!this.bloom.mightContain(key)) return null;

        // Binary search in index to find block
        // Index entry `key` is the LAST key in the block.
        // We need the first entry where entry.key >= key.
        let low = 0, high = this.index.length - 1;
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

        if (blockIndex === -1) return null; // Key > all keys in SSTable

        // Read block
        const block = await this.readBlock(this.index[blockIndex].offset, this.index[blockIndex].length);

        // Scan block
        for (const entry of block) {
            if (entry.key === key) return entry.value;
        }

        return null;
    }

    async readBlock(offset, length) {
        const buffer = Buffer.alloc(length);
        const bytesRead = await new Promise((resolve, reject) => {
            fs.read(this.fd, buffer, 0, length, offset, (err, n) => err ? reject(err) : resolve(n));
        });

        // Parse block
        const entries = [];
        let pos = 0;
        const count = buffer.readUInt32BE(pos);
        pos += 4;

        for (let i = 0; i < count; i++) {
            if (pos >= bytesRead) break;
            const keyLen = buffer.readUInt32BE(pos);
            const valLen = buffer.readUInt32BE(pos + 4);
            pos += 8;

            const key = buffer.subarray(pos, pos + keyLen).toString();
            pos += keyLen;
            const valStr = buffer.subarray(pos, pos + valLen).toString();
            pos += valLen;

            let value = null;
            try {
                value = JSON.parse(valStr);
            } catch (e) {
                console.error(`CRITICAL: Failed to parse value in SSTable ${this.filePath} at pos ${pos}. Data corruption possible.`, e);
                // In production, we might want to throw or mark this key as corrupted
                // value remains null
            }

            entries.push({ key, value });
        }
        return entries;
    }

    async *iterator(startKey, endKey) {
        // Find start block index
        let startIndexIdx = 0;
        if (startKey) {
            let low = 0, high = this.index.length - 1;
            while (low <= high) {
                const mid = (low + high) >>> 1;
                if (this.index[mid].key >= startKey) {
                    startIndexIdx = mid;
                    high = mid - 1;
                } else {
                    low = mid + 1;
                }
            }
        }

        for (let i = startIndexIdx; i < this.index.length; i++) {
            // eslint-disable-next-line no-await-in-loop
            const block = await this.readBlock(this.index[i].offset, this.index[i].length);
            for (const entry of block) {
                if (startKey && entry.key < startKey) continue;
                if (endKey && entry.key >= endKey) return;
                yield entry;
            }
        }
    }

    async close() {
        if (this.fd) {
            await new Promise((resolve, reject) => {
                fs.close(this.fd, (err) => (err ? reject(err) : resolve()));
            });
            this.fd = null;
        }
    }
}
