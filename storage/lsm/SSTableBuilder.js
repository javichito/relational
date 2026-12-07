import path from 'path';
import { BloomFilter, BLOOM_VERSION_V1, DEFAULT_BLOOM_BITS_PER_KEY } from './BloomFilter.js';
import { encode as binaryEncode, isBlobRef } from './BinaryCodec.js';
import { BlobFileBuilder } from './BlobFile.js';
import { fsyncDirectory } from './VersionSet.js';
import { defaultRealEnv } from '../../utils/env/index.js';
import { isMvccTombstone } from './mvccUtils.js';
import {
    SSTABLE_FORMAT_V3,
    SSTABLE_CURRENT_FORMAT_VERSION,
    SSTABLE_MIN_SUPPORTED_VERSION,
    SSTABLE_MAX_SUPPORTED_VERSION,
    SSTABLE_FLAG_BLOOM_V2,
    encodeSstableFooter,
    frameSstableDataBlock,
    appendSectionChecksum,
    UnsupportedFormatVersionError
} from './FormatVersion.js';
import { normalizeCompressionConfig, compressBlock } from './BlockCompression.js';
import { DEFAULT_MIN_BLOB_SIZE } from '../../utils/constants.js';

/**
 * @typedef {Object} Entry
 * @property {string} key
 * @property {any} value
 */

export const DEFAULT_BLOCK_SIZE = 16384;
export const MIN_BLOCK_SIZE = 1024;
export const MAX_BLOCK_SIZE = 1024 * 1024;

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

function isTombstoneValue(value) {
    return (
        value !== null &&
        typeof value === 'object' &&
        (value._type === 'DEL' || isMvccTombstone(value))
    );
}

/**
 * Builds immutable, crash-safe SSTable files using write-to-temp, fsync, atomic rename,
 * and directory fsync so partially written `.sst` files can never appear on disk.
 * Optionally separates large values into an immutable `.blob` file in WiscKey/TOAST style.
 */
export class SSTableBuilder {
    /**
     * Materialize a sorted entry iterator into a durable SSTable file at `filePath`.
     * @param {Iterable<Entry>|AsyncIterable<Entry>} iterator - Sorted entries to persist
     * @param {string} filePath - Target `.sst` path
     * @param {Object} [options]
     * @param {boolean} [options.enableValueSeparation=false] - Externalize values >= `minBlobSize` into `.blob`
     * @param {number} [options.minBlobSize] - Minimum BinaryCodec byte length to separate
     * @param {boolean} [options.enableBlobCompression=true] - Compress separated values when beneficial
     * @param {(() => { id: number, filePath: string })|null} [options.allocateBlobFile=null] - Lazy allocator invoked only when a value is externalized
     * @param {Map<number, import('./BlobFile.js').BlobFile>|null} [options.gcBlobFiles=null] - Fragmented blob files being rewritten during GC
     * @param {number} [options.formatVersion] - SSTable on-disk format version (defaults to current version)
     * @param {number} [options.blockSize=DEFAULT_BLOCK_SIZE] - Target uncompressed data block byte threshold
     * @param {number} [options.bloomBitsPerKey] - Target Bloom filter bit budget per key (defaults to 10)
     * @param {string} [options.compression] - Block compression algorithm (`'none' | 'deflate' | 'zstd'`)
     * @param {number} [options.compressionLevel] - Algorithm-specific compression level
     * @param {number} [options.minCompressionRatio] - Adaptive compression skip threshold
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     * @returns {Promise<{ blobId: number|null, blobPath: string|null, blobSize: number, referencedBlobBytes: Object<number, number>, compressionStats: { rawBytes: number, storedBytes: number, compressedBlocks: number, uncompressedBlocks: number } }>}
     */
    static async build(iterator, filePath, options = {}) {
        const {
            enableValueSeparation = false,
            minBlobSize = DEFAULT_MIN_BLOB_SIZE,
            enableBlobCompression = true,
            allocateBlobFile = null,
            gcBlobFiles = null,
            formatVersion = SSTABLE_CURRENT_FORMAT_VERSION,
            blockSize = DEFAULT_BLOCK_SIZE,
            bloomBitsPerKey = DEFAULT_BLOOM_BITS_PER_KEY,
            env = defaultRealEnv
        } = options;
        const runtime = env || defaultRealEnv;

        if (
            !Number.isSafeInteger(blockSize) ||
            blockSize < MIN_BLOCK_SIZE ||
            blockSize > MAX_BLOCK_SIZE
        ) {
            throw new RangeError(
                `Invalid blockSize "${blockSize}": expected safe integer in [${MIN_BLOCK_SIZE}, ${MAX_BLOCK_SIZE}]`
            );
        }

        const compressionConfig = normalizeCompressionConfig({
            compression: options.compression,
            compressionLevel: options.compressionLevel,
            minCompressionRatio: options.minCompressionRatio
        });

        if (
            !Number.isInteger(formatVersion) ||
            formatVersion < SSTABLE_MIN_SUPPORTED_VERSION ||
            formatVersion > SSTABLE_MAX_SUPPORTED_VERSION
        ) {
            throw new UnsupportedFormatVersionError(
                'SSTable',
                filePath,
                formatVersion,
                SSTABLE_MIN_SUPPORTED_VERSION,
                SSTABLE_MAX_SUPPORTED_VERSION
            );
        }

        const tmpPath = `${filePath}.tmp`;
        let fd = null;
        let blobBuilder = null;
        let blobMeta = null;
        const referencedBlobBytes = Object.create(null);

        const ensureBlobBuilder = async () => {
            if (blobBuilder) {
                return blobBuilder;
            }
            const { id, filePath: blobPath } = allocateBlobFile();
            const builder = new BlobFileBuilder(blobPath, id, {
                enableCompression: enableBlobCompression,
                env: runtime
            });
            await builder.open();
            blobBuilder = builder;
            return blobBuilder;
        };

        const trackBlobRef = (ref) => {
            referencedBlobBytes[ref.blobId] = (referencedBlobBytes[ref.blobId] || 0) + ref.recordLen;
        };

        try {
            fd = await runtime.fs.open(tmpPath, 'w');
            const HASH_CHUNK_KEYS = 4096;
            const useBloomV2 = formatVersion >= SSTABLE_FORMAT_V3;
            // Buffer Murmur3 (h1, h2) pairs in compact chunks so we know exact keyCount before sizing the v2 Bloom filter.
            const hashChunks = useBloomV2 ? [] : null;
            let currentChunk = useBloomV2 ? new Uint32Array(HASH_CHUNK_KEYS * 2) : null;
            let currentChunkPairs = 0;
            let minKey = null;
            let maxKey = null;
            let totalKeys = 0;
            const legacyBloom = useBloomV2 ? null : new BloomFilter(4096 * 8, 3, { version: BLOOM_VERSION_V1 });
            const index = [];
            let currentBlock = [];
            let currentBlockSize = 0;
            let fileOffset = 0;
            const compressionStats = {
                rawBytes: 0,
                storedBytes: 0,
                compressedBlocks: 0,
                uncompressedBlocks: 0
            };

            const flushBlock = async () => {
                if (currentBlock.length === 0) return;

                const rawBlockBuf = SSTableBuilder.serializeBlock(currentBlock);
                compressionStats.rawBytes += rawBlockBuf.length;

                let blockBuf;
                if (formatVersion >= SSTABLE_FORMAT_V3) {
                    const { data, blockType, compressed } = compressBlock(rawBlockBuf, compressionConfig);
                    if (compressed) {
                        compressionStats.compressedBlocks += 1;
                    } else {
                        compressionStats.uncompressedBlocks += 1;
                    }
                    compressionStats.storedBytes += data.length;
                    blockBuf = frameSstableDataBlock(data, blockType);
                } else {
                    compressionStats.uncompressedBlocks += 1;
                    compressionStats.storedBytes += rawBlockBuf.length;
                    blockBuf = rawBlockBuf;
                }

                await writeAll(fd, blockBuf);

                const lastKey = currentBlock[currentBlock.length - 1].key;
                index.push({ key: lastKey, offset: fileOffset, length: blockBuf.length });

                fileOffset += blockBuf.length;
                currentBlock = [];
                currentBlockSize = 0;
            };

            for await (const entry of iterator) {
                if (minKey === null) {
                    minKey = entry.key;
                }
                maxKey = entry.key;

                if (useBloomV2) {
                    const [h1, h2] = BloomFilter.hashKey(entry.key);
                    if (currentChunkPairs >= HASH_CHUNK_KEYS) {
                        hashChunks.push(currentChunk);
                        currentChunk = new Uint32Array(HASH_CHUNK_KEYS * 2);
                        currentChunkPairs = 0;
                    }
                    const base = currentChunkPairs << 1;
                    currentChunk[base] = h1;
                    currentChunk[base + 1] = h2;
                    currentChunkPairs += 1;
                    totalKeys += 1;
                } else {
                    legacyBloom.add(entry.key);
                    totalKeys += 1;
                }

                let valBuf;
                if (entry.value === undefined) {
                    valBuf = Buffer.alloc(0);
                } else if (isBlobRef(entry.value)) {
                    if (gcBlobFiles && gcBlobFiles.has(entry.value.blobId)) {
                        const srcBlob = gcBlobFiles.get(entry.value.blobId);
                        const rawBuf = await srcBlob.readRaw(entry.value.offset, entry.value.recordLen);
                        if (enableValueSeparation && allocateBlobFile && rawBuf.length >= minBlobSize) {
                            const builder = await ensureBlobBuilder();
                            const newRef = await builder.append(rawBuf);
                            trackBlobRef(newRef);
                            valBuf = binaryEncode(newRef);
                        } else {
                            valBuf = rawBuf;
                        }
                    } else {
                        trackBlobRef(entry.value);
                        valBuf = binaryEncode(entry.value);
                    }
                } else if (isTombstoneValue(entry.value)) {
                    valBuf = binaryEncode(entry.value);
                } else {
                    const rawBuf = binaryEncode(entry.value);
                    if (enableValueSeparation && allocateBlobFile && rawBuf.length >= minBlobSize) {
                        const builder = await ensureBlobBuilder();
                        const blobRef = await builder.append(rawBuf);
                        trackBlobRef(blobRef);
                        valBuf = binaryEncode(blobRef);
                    } else {
                        valBuf = rawBuf;
                    }
                }

                const entrySize = 8 + Buffer.byteLength(entry.key) + valBuf.length;

                currentBlock.push({ key: entry.key, valBuf });
                currentBlockSize += entrySize;

                if (currentBlockSize >= blockSize) {
                    await flushBlock();
                }
            }
            await flushBlock();

            const indexOffset = fileOffset;
            const rawIndexBuf = SSTableBuilder.serializeIndex(index);
            const indexBuf = formatVersion >= SSTABLE_FORMAT_V3
                ? appendSectionChecksum(rawIndexBuf)
                : rawIndexBuf;
            await writeAll(fd, indexBuf);
            fileOffset += indexBuf.length;

            let bloom;
            if (useBloomV2) {
                bloom = BloomFilter.forExpectedItems(totalKeys, bloomBitsPerKey);
                for (const chunk of hashChunks) {
                    for (let i = 0; i < chunk.length; i += 2) {
                        bloom.addPrehashed(chunk[i], chunk[i + 1]);
                    }
                }
                for (let i = 0; i < (currentChunkPairs << 1); i += 2) {
                    bloom.addPrehashed(currentChunk[i], currentChunk[i + 1]);
                }
            } else {
                bloom = legacyBloom;
            }

            const bloomOffset = fileOffset;
            const rawBloomBuf = bloom.serialize();
            const bloomBuf = formatVersion >= SSTABLE_FORMAT_V3
                ? appendSectionChecksum(rawBloomBuf)
                : rawBloomBuf;
            await writeAll(fd, bloomBuf);
            fileOffset += bloomBuf.length;

            const footer = encodeSstableFooter({
                indexOffset,
                bloomOffset,
                version: formatVersion,
                flags: useBloomV2 ? SSTABLE_FLAG_BLOOM_V2 : 0
            });

            await writeAll(fd, footer);
            fileOffset += footer.length;

            // Finalize `.blob` before renaming `.sst` so no published SSTable can point to an unpublished blob.
            if (blobBuilder) {
                blobMeta = await blobBuilder.finish();
            }

            // Sync file data before rename so the published file is complete even after power loss
            await fd.sync();
            await fd.close();
            fd = null;

            await runtime.fs.rename(tmpPath, filePath);
            await fsyncDirectory(path.dirname(filePath), runtime);

            return {
                blobId: blobMeta ? blobMeta.id : null,
                blobPath: blobMeta ? blobMeta.filePath : null,
                blobSize: blobMeta ? blobMeta.fileSize : 0,
                referencedBlobBytes,
                compressionStats,
                minKey,
                maxKey,
                entryCount: totalKeys,
                fileSize: fileOffset
            };
        } catch (err) {
            if (fd) {
                await fd.close().catch(() => {});
                fd = null;
            }
            await runtime.fs.unlink(tmpPath).catch(() => {});
            if (blobMeta) {
                await runtime.fs.unlink(blobMeta.filePath).catch(() => {});
            } else if (blobBuilder) {
                await blobBuilder.abort().catch(() => {});
            }
            throw err;
        }
    }

    /**
     * Serialize an array of sorted block entries into binary format.
     * Accepts either pre-encoded `{ key, valBuf }` entries or raw `{ key, value }` entries.
     * @param {Array<{ key: string, value?: any, valBuf?: Buffer }>} entries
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
            let valBuf;

            if (Buffer.isBuffer(entry.valBuf)) {
                valBuf = entry.valBuf;
            } else if (entry.value !== undefined) {
                valBuf = binaryEncode(entry.value);
            } else {
                valBuf = Buffer.alloc(0);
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
