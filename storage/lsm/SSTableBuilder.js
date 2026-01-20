import fs from 'node:fs/promises';
import { BloomFilter } from './BloomFilter.js';
import { encode as binaryEncode } from './BinaryCodec.js';
/**
 * @typedef {Object} Entry
 * @property {string} key
 * @property {any} value
 */

const BLOCK_SIZE = 16384;

export class SSTableBuilder {
    static async build(iterator, filePath) {
        // 1. Setup
        const fd = await fs.open(filePath, 'w');

        try {
            const bloom = new BloomFilter(4096 * 8); // 4KB Bloom
            const index = []; // { key: string, offset: number }
            let currentBlock = [];
            let currentBlockSize = 0;
            let fileOffset = 0;

            const flushBlock = async () => {
                if (currentBlock.length === 0) return;

                const blockBuf = SSTableBuilder.serializeBlock(currentBlock);
                await fd.write(blockBuf, 0, blockBuf.length, null); // Append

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
                const entrySize = 4 + 4 + Buffer.byteLength(entry.key) + (entry.value !== undefined ? binaryEncode(entry.value).length : 0);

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
            await fd.write(indexBuf, 0, indexBuf.length, null);
            fileOffset += indexBuf.length;

            // 4. Write Bloom Filter
            const bloomOffset = fileOffset;
            const bloomBuf = bloom.serialize();
            await fd.write(bloomBuf, 0, bloomBuf.length, null);
            fileOffset += bloomBuf.length;

            // 5. Write Footer
            // [IndexOffset: 8][BloomOffset: 8][Magic: 8]
            const footer = Buffer.alloc(24);
            footer.writeBigUInt64BE(BigInt(indexOffset), 0);
            footer.writeBigUInt64BE(BigInt(bloomOffset), 8);
            footer.writeBigUInt64BE(0x1234567890ABCDEfn, 16); // Magic


            // buffered in the kernel's page cache
            await fd.write(footer, 0, footer.length, null);

            // flushes the file's data to disk
            await fd.sync();
        } finally {
            await fd.close();
        }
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
            let valBuf = Buffer.alloc(0);

            if (entry.value !== undefined) {
                valBuf = binaryEncode(entry.value);
            }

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
