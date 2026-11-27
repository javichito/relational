import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
    COMPRESSION_NONE,
    COMPRESSION_DEFLATE,
    COMPRESSION_ZSTD,
    DEFAULT_SSTABLE_COMPRESSION,
    MAX_UNCOMPRESSED_BLOCK_BYTES,
    normalizeCompressionConfig,
    compressBlock,
    decompressBlock
} from '../storage/lsm/BlockCompression.js';
import {
    CorruptionError,
    SSTABLE_BLOCK_TYPE_UNCOMPRESSED,
    SSTABLE_BLOCK_TYPE_DEFLATE,
    SSTABLE_BLOCK_TYPE_ZSTD,
    SSTABLE_DATA_BLOCK_TRAILER_SIZE,
    frameSstableDataBlock,
    crc32
} from '../storage/lsm/FormatVersion.js';
import { BlockCache } from '../storage/lsm/BlockCache.js';
import { SSTable } from '../storage/lsm/SSTable.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { ByteaValue } from '../execution-engine/ValueUtils.js';
import { parseSstableCompressionConfig } from '../utils/config.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-sst-comp-'));
}

describe('SSTable Block Compression (#56)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    test('achieves >= 3x disk space reduction with zstd and deflate while preserving exact round-trip reads', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const entries = [];
        for (let i = 0; i < 200; i++) {
            entries.push({
                key: `row_${String(i).padStart(4, '0')}`,
                value: {
                    id: i,
                    status: 'active',
                    category: `segment_${i % 5}`,
                    description: 'repetitive-structured-row-payload-'.repeat(6)
                }
            });
        }

        const nonePath = path.join(dir, '000001.sst');
        const deflatePath = path.join(dir, '000002.sst');
        const zstdPath = path.join(dir, '000003.sst');

        const resNone = await SSTableBuilder.build(entries, nonePath, { compression: COMPRESSION_NONE });
        const resDeflate = await SSTableBuilder.build(entries, deflatePath, { compression: COMPRESSION_DEFLATE });
        const resZstd = await SSTableBuilder.build(entries, zstdPath, { compression: COMPRESSION_ZSTD });

        expect(resNone.compressionStats.compressedBlocks).toBe(0);
        expect(resDeflate.compressionStats.compressedBlocks).toBeGreaterThan(0);
        expect(resZstd.compressionStats.compressedBlocks).toBeGreaterThan(0);

        const sizeNone = (await fs.stat(nonePath)).size;
        const sizeDeflate = (await fs.stat(deflatePath)).size;
        const sizeZstd = (await fs.stat(zstdPath)).size;

        expect(sizeNone / sizeDeflate).toBeGreaterThanOrEqual(3);
        expect(sizeNone / sizeZstd).toBeGreaterThanOrEqual(3);

        for (const [sstPath, id] of [[deflatePath, 2], [zstdPath, 3]]) {
            const cache = new BlockCache(1024 * 1024);
            const sst = new SSTable(sstPath, id, null, cache);
            await sst.open();

            let diskReads = 0;
            const origRead = sst._readBlockFromDisk.bind(sst);
            sst._readBlockFromDisk = async (offset, length) => {
                diskReads += 1;
                return origRead(offset, length);
            };

            try {
                expect(await sst.verifyChecksums()).toBe(sst.index.length);
                expect(await sst.get('row_0000')).toEqual(entries[0].value);
                expect(await sst.get('row_0199')).toEqual(entries[199].value);

                // Verify BlockCache caches uncompressed footprint (> on-disk compressed length) and skips disk on hits
                const cachedStats = cache.getStats();
                expect(cachedStats.blockCount).toBeGreaterThan(0);
                expect(cachedStats.sizeBytes).toBeGreaterThan(sst.index[0].length);

                const readsBeforeHit = diskReads;
                expect(await sst.get('row_0000')).toEqual(entries[0].value);
                expect(diskReads).toBe(readsBeforeHit);

                const scanned = [];
                for await (const item of sst.iterator()) {
                    scanned.push(item);
                }
                expect(scanned).toEqual(entries);
            } finally {
                await sst.close();
            }
        }
    });

    test('adaptively falls back to uncompressed block type on incompressible random payloads', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);
        const sstPath = path.join(dir, '000001.sst');

        // 16 incompressible random binary payloads (< 4KB each so value separation does not apply)
        const entries = [];
        for (let i = 0; i < 16; i++) {
            entries.push({
                key: `rand_${String(i).padStart(3, '0')}`,
                value: new ByteaValue(crypto.randomBytes(1500))
            });
        }

        const res = await SSTableBuilder.build(entries, sstPath, {
            compression: COMPRESSION_ZSTD,
            minCompressionRatio: 0.9
        });
        expect(res.compressionStats.compressedBlocks).toBe(0);
        expect(res.compressionStats.uncompressedBlocks).toBeGreaterThan(0);

        const sst = new SSTable(sstPath, 1);
        await sst.open();
        try {
            const rawFile = await fs.readFile(sstPath);
            for (const idxEntry of sst.index) {
                const blockType = rawFile.readUInt8(idxEntry.offset + idxEntry.length - SSTABLE_DATA_BLOCK_TRAILER_SIZE);
                expect(blockType).toBe(SSTABLE_BLOCK_TYPE_UNCOMPRESSED);
            }
            const got = await sst.get('rand_007');
            expect(got).toBeInstanceOf(ByteaValue);
            expect(got.buffer.equals(entries[7].value.buffer)).toBe(true);
        } finally {
            await sst.close();
        }
    });

    test('supports reading mixed-algorithm SSTables in one LSMTree and rewrites via compaction', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const makeEntries = (prefix) => Array.from({ length: 40 }, (_, i) => ({
            key: `${prefix}_${String(i).padStart(3, '0')}`,
            value: `${prefix}_compressible_payload_`.repeat(8)
        }));

        await SSTableBuilder.build(makeEntries('a'), path.join(dir, '000001.sst'), { compression: COMPRESSION_NONE });
        await SSTableBuilder.build(makeEntries('b'), path.join(dir, '000002.sst'), { compression: COMPRESSION_DEFLATE });
        await SSTableBuilder.build(makeEntries('c'), path.join(dir, '000003.sst'), { compression: COMPRESSION_ZSTD });

        const lsm = new LSMTree(dir, { compression: COMPRESSION_ZSTD, compressionLevel: 3 });
        await lsm.open();
        try {
            expect(await lsm.get('a_010')).toBe(`${'a'}_compressible_payload_`.repeat(8));
            expect(await lsm.get('b_020')).toBe(`${'b'}_compressible_payload_`.repeat(8));
            expect(await lsm.get('c_030')).toBe(`${'c'}_compressible_payload_`.repeat(8));

            await lsm.compact();
            expect(lsm.sstables).toHaveLength(1);
            const compactedPath = lsm.sstables[0].filePath;
            const raw = await fs.readFile(compactedPath);
            const blockType = raw.readUInt8(
                lsm.sstables[0].index[0].offset + lsm.sstables[0].index[0].length - SSTABLE_DATA_BLOCK_TRAILER_SIZE
            );
            expect(blockType).toBe(SSTABLE_BLOCK_TYPE_ZSTD);

            expect(await lsm.get('a_010')).toBe(`${'a'}_compressible_payload_`.repeat(8));
            expect(await lsm.get('b_020')).toBe(`${'b'}_compressible_payload_`.repeat(8));
            expect(await lsm.get('c_030')).toBe(`${'c'}_compressible_payload_`.repeat(8));
        } finally {
            await lsm.close();
        }
    });

    test('guards against bit flips, corrupt compressed streams, and decompression bombs', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);
        const sstPath = path.join(dir, '000001.sst');

        const entries = Array.from({ length: 40 }, (_, i) => ({
            key: `k_${String(i).padStart(3, '0')}`,
            value: 'highly_repetitive_value_'.repeat(10)
        }));
        await SSTableBuilder.build(entries, sstPath, { compression: COMPRESSION_ZSTD });

        // 1. Corrupt a compressed byte on disk -> caught by CRC32
        const corrupted = await fs.readFile(sstPath);
        corrupted[10] ^= 0x40;
        const badPath = path.join(dir, '000002.sst');
        await fs.writeFile(badPath, corrupted);
        const sstBad = new SSTable(badPath, 2);
        await sstBad.open();
        try {
            await expect(sstBad.get('k_000')).rejects.toThrow(CorruptionError);
        } finally {
            await sstBad.close();
        }

        // 2. Corrupt compressed stream WITH valid CRC32 -> caught by decompressBlock
        const bogusCompressed = Buffer.concat([Buffer.from([0, 0, 0, 128]), Buffer.from('not-valid-zstd-stream')]);
        expect(() => decompressBlock(bogusCompressed, SSTABLE_BLOCK_TYPE_ZSTD, 'test.sst', 0)).toThrow(CorruptionError);

        // 3. Oversized uncompressed header bomb (> MAX_UNCOMPRESSED_BLOCK_BYTES)
        const bombHeader = Buffer.allocUnsafe(8);
        bombHeader.writeUInt32BE(MAX_UNCOMPRESSED_BLOCK_BYTES + 1, 0);
        Buffer.from('abcd').copy(bombHeader, 4);
        expect(() => decompressBlock(bombHeader, SSTABLE_BLOCK_TYPE_DEFLATE, 'bomb.sst', 64)).toThrow(
            /exceeds limit/
        );

        // Framed CRC block still passes frame verification cleanly for valid compressed block
        const rawBlock = SSTableBuilder.serializeBlock([{ key: 'k', value: 'v'.repeat(200) }]);
        const compressed = compressBlock(rawBlock, normalizeCompressionConfig({ compression: COMPRESSION_DEFLATE }));
        expect(compressed.blockType).toBe(SSTABLE_BLOCK_TYPE_DEFLATE);
        const framed = frameSstableDataBlock(compressed.data, compressed.blockType);
        expect(crc32(framed.subarray(0, -4))).toBe(framed.readUInt32BE(framed.length - 4));
    });

    test('validates SSTable compression configuration and environment parsing', () => {
        expect(normalizeCompressionConfig()).toEqual({
            compression: DEFAULT_SSTABLE_COMPRESSION,
            compressionLevel: 3,
            minCompressionRatio: 0.9
        });
        expect(parseSstableCompressionConfig({
            SSTABLE_COMPRESSION: 'deflate',
            SSTABLE_COMPRESSION_LEVEL: '6',
            SSTABLE_MIN_COMPRESSION_RATIO: '0.85'
        })).toEqual({
            compression: 'deflate',
            compressionLevel: 6,
            minCompressionRatio: 0.85
        });

        expect(() => normalizeCompressionConfig({ compression: 'snappy' })).toThrow(/Invalid SSTable compression/);
        expect(() => normalizeCompressionConfig({ compression: 'zstd', compressionLevel: 99 })).toThrow(/Invalid zstd compressionLevel/);
        expect(() => normalizeCompressionConfig({ compression: 'deflate', compressionLevel: 12 })).toThrow(/Invalid deflate compressionLevel/);
        expect(() => normalizeCompressionConfig({ minCompressionRatio: 1.5 })).toThrow(/Invalid minCompressionRatio/);
        expect(() => normalizeCompressionConfig({ minCompressionRatio: 0 })).toThrow(/Invalid minCompressionRatio/);
    });
});
