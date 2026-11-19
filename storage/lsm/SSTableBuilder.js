import fs from 'node:fs/promises';
import path from 'path';
import { BloomFilter } from './BloomFilter.js';
import { encode as binaryEncode } from './BinaryCodec.js';
import { fsyncDirectory } from './VersionSet.js';

/**
 * @typedef {Object} Entry
 * @property {string} key
 * @property {any} value
 */

const BLOCK_SIZE = 16384;

async function writeAll(fd, buf) {
    let written = 0;
    while (written < buf.length) {
        // eslint-disable-next-line no-await-in-loop
        const { bytesWritten } = await fd.write(buf, written, buf.length - written, null);
        if (bytesWritten === 0) {
            throw new Error('Short write (0 bytes) while writing SSTable');
        }
        written += bytesWritten;
    }
}

/**
 * Builds immutable, crash-safe SSTable files using write-to-temp, fsync, atomic rename,
 * and directory fsync so partially written `.sst` files can never appear on disk.
 */
export class SSTableBuilder {
    /**
     * Materialize a sorted entry iterator into a durable SSTable file at `filePath`.
     * @param {Iterable<Entry>|AsyncIterable<Entry>} iterator - Sorted entries to persist
     * @param {string} filePath - Target `.sst` path
     */
    static async build(iterator, filePath) {
        const tmpPath = `${filePath}.tmp`;
        let fd = null;

        try {
            fd = await fs.open(tmpPath, 'w');
            const bloom = new BloomFilter(4096 * 8);
            const index = [];
            let currentBlock = [];
            let currentBlockSize = 0;
            let fileOffset = 0;

            const flushBlock = async () => {
                if (currentBlock.length === 0) return;

                const blockBuf = SSTableBuilder.serializeBlock(currentBlock);
                await writeAll(fd, blockBuf);

                const lastKey = currentBlock[currentBlock.length - 1].key;
                index.push({ key: lastKey, offset: fileOffset, length: blockBuf.length });

                fileOffset += blockBuf.length;
                currentBlock = [];
                currentBlockSize = 0;
            };

            for await (const entry of iterator) {
                bloom.add(entry.key);

                const entrySize = 4 + 4 + Buffer.byteLength(entry.key) + (entry.value !== undefined ? binaryEncode(entry.value).length : 0);

                currentBlock.push(entry);
                currentBlockSize += entrySize;

                if (currentBlockSize >= BLOCK_SIZE) {
                    await flushBlock();
                }
            }
            await flushBlock();

            const indexOffset = fileOffset;
            const indexBuf = SSTableBuilder.serializeIndex(index);
            await writeAll(fd, indexBuf);
            fileOffset += indexBuf.length;

            const bloomOffset = fileOffset;
            const bloomBuf = bloom.serialize();
            await writeAll(fd, bloomBuf);
            fileOffset += bloomBuf.length;

            // Footer layout: [IndexOffset: 8][BloomOffset: 8][Magic: 8]
            const footer = Buffer.alloc(24);
            footer.writeBigUInt64BE(BigInt(indexOffset), 0);
            footer.writeBigUInt64BE(BigInt(bloomOffset), 8);
            footer.writeBigUInt64BE(0x1234567890ABCDEfn, 16);

            await writeAll(fd, footer);

            // Sync file data before rename so the published file is complete even after power loss
            await fd.sync();
            await fd.close();
            fd = null;

            await fs.rename(tmpPath, filePath);
            await fsyncDirectory(path.dirname(filePath));
        } catch (err) {
            if (fd) {
                await fd.close().catch(() => {});
                fd = null;
            }
            await fs.unlink(tmpPath).catch(() => {});
            throw err;
        }
    }

    /**
     * Serialize an array of sorted block entries into binary format.
     * @param {Entry[]} entries
     * @returns {Buffer}
     */
    static serializeBlock(entries) {
        const parts = [];
        let len = 4;
        const countBuf = Buffer.alloc(4);
        countBuf.writeUInt32BE(entries.length, 0);
        parts.push(countBuf);

        for (const entry of entries) {
            const keyBuf = Buffer.from(entry.key);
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

    /**
     * Serialize the sparse block index into binary format.
     * @param {Array<{ key: string, offset: number, length: number }>} index
     * @returns {Buffer}
     */
    static serializeIndex(index) {
        const parts = [];
        let totalLen = 4;
        const countBuf = Buffer.alloc(4);
        countBuf.writeUInt32BE(index.length, 0);
        parts.push(countBuf);

        for (const entry of index) {
            const keyBuf = Buffer.from(entry.key);
            const meta = Buffer.alloc(16);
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
