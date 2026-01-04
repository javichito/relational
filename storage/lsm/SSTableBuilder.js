import fs from 'fs';
import { BloomFilter } from './BloomFilter.js';
/**
 * @typedef {Object} Entry
 * @property {string} key
 * @property {any} value
 */

const BLOCK_SIZE = 16384;

export class SSTableBuilder {
    static async build(iterator, filePath) {
        // 1. Setup
        const fd = await new Promise((resolve, reject) => {
            fs.open(filePath, 'w', (err, fd) => err ? reject(err) : resolve(fd));
        });

        const bloom = new BloomFilter(4096 * 8); // 4KB Bloom
        const index = []; // { key: string, offset: number }
        let currentBlock = [];
        let currentBlockSize = 0;
        let fileOffset = 0;

        const flushBlock = async () => {
            if (currentBlock.length === 0) return;

            const blockBuf = SSTableBuilder.serializeBlock(currentBlock);
            await new Promise((resolve, reject) => {
                fs.write(fd, blockBuf, 0, blockBuf.length, fileOffset, (err) => err ? reject(err) : resolve());
            });

            // Index entry (last key in block -> start of block + length)
            const lastKey = currentBlock[currentBlock.length - 1].key;
            index.push({ key: lastKey, offset: fileOffset, length: blockBuf.length });

            fileOffset += blockBuf.length;
            currentBlock = [];
            currentBlockSize = 0;
        };

        // 2. Iterate and Write Data Blocks
        for await (const entry of iterator) {
            bloom.add(entry.key);

            // Calculate size overhead
            const entrySize = 4 + 4 + Buffer.byteLength(entry.key) + (entry.value !== undefined && entry.value !== null ? Buffer.byteLength(JSON.stringify(entry.value)) : 0);

            currentBlock.push(entry);
            currentBlockSize += entrySize;

            if (currentBlockSize >= BLOCK_SIZE) {

                await flushBlock();
            }
        }
        await flushBlock();

        // 3. Write Index Block
        const indexOffset = fileOffset;
        const indexBuf = SSTableBuilder.serializeIndex(index);
        await new Promise((resolve, reject) => {
            fs.write(fd, indexBuf, 0, indexBuf.length, fileOffset, (err) => err ? reject(err) : resolve());
        });
        fileOffset += indexBuf.length;

        // 4. Write Bloom Filter
        const bloomOffset = fileOffset;
        const bloomBuf = bloom.serialize();
        await new Promise((resolve, reject) => {
            fs.write(fd, bloomBuf, 0, bloomBuf.length, fileOffset, (err) => err ? reject(err) : resolve());
        });
        fileOffset += bloomBuf.length;

        // 5. Write Footer
        // [IndexOffset: 8][BloomOffset: 8][Magic: 8]
        const footer = Buffer.alloc(24);
        footer.writeBigUInt64BE(BigInt(indexOffset), 0);
        footer.writeBigUInt64BE(BigInt(bloomOffset), 8);
        footer.writeBigUInt64BE(0x1234567890ABCDEfn, 16); // Magic


        // buffered in the kernel's page cache
        await new Promise((resolve, reject) => {
            fs.write(fd, footer, 0, footer.length, fileOffset, (err) => err ? reject(err) : resolve());
        });

        // flushes the file's data to disk
        await new Promise((resolve, reject) => {
            fs.fsync(fd, (err) => (err ? reject(err) : resolve()));
        });

        await new Promise((resolve, reject) => {
            fs.close(fd, (err) => (err ? reject(err) : resolve()));
        });
    }

    static serializeBlock(entries) {
        // [Count: 4][Entry...]
        // Entry: [KeyLen: 4][ValLen: 4][Key][Val]
        const parts = [];
        let len = 4;
        const countBuf = Buffer.alloc(4);
        countBuf.writeUInt32BE(entries.length, 0);
        parts.push(countBuf);

        for (const entry of entries) {
            const keyBuf = Buffer.from(entry.key);
            // Handle logical updates vs deletes. Value might be object or { _type: 'DEL' }
            let valStr = '';
            if (entry.value !== undefined && entry.value !== null) {
                valStr = JSON.stringify(entry.value);
            }
            const valBuf = Buffer.from(valStr);

            const meta = Buffer.alloc(8);
            meta.writeUInt32BE(keyBuf.length, 0);
            meta.writeUInt32BE(valBuf.length, 4);

            parts.push(meta);
            parts.push(keyBuf);
            parts.push(valBuf);
            len += 8 + keyBuf.length + valBuf.length;
        }

        return Buffer.concat(parts, len);
    }

    static serializeIndex(index) {
        // [Count: 4][Entry...]
        // Entry: [KeyLen: 4][Key][Offset: 8][Length: 4]
        const parts = [];
        let totalLen = 4;
        const countBuf = Buffer.alloc(4);
        countBuf.writeUInt32BE(index.length, 0);
        parts.push(countBuf);

        for (const entry of index) {
            const keyBuf = Buffer.from(entry.key);
            const meta = Buffer.alloc(16); // 4 + 8 + 4
            meta.writeUInt32BE(keyBuf.length, 0);
            meta.writeBigUInt64BE(BigInt(entry.offset), 4);
            meta.writeUInt32BE(entry.length, 12);

            parts.push(meta);
            parts.push(keyBuf);
            totalLen += 16 + keyBuf.length;
        }
        return Buffer.concat(parts, totalLen);
    }
}
