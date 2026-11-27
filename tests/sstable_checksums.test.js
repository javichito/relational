import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
    CorruptionError,
    SSTABLE_FORMAT_V1,
    SSTABLE_FORMAT_V2,
    SSTABLE_FORMAT_V3,
    SSTABLE_CURRENT_FORMAT_VERSION,
    SSTABLE_DATA_BLOCK_TRAILER_SIZE,
    SSTABLE_SECTION_CRC_SIZE,
    SSTABLE_VERSIONED_FOOTER_SIZE
} from '../storage/lsm/FormatVersion.js';
import { SSTable } from '../storage/lsm/SSTable.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-sst-crc-'));
}

async function flipBitAt(filePath, byteOffset, bitMask = 0x01) {
    const buf = await fs.readFile(filePath);
    buf[byteOffset] ^= bitMask;
    await fs.writeFile(filePath, buf);
    return buf;
}

describe('SSTable CRC32 Checksums and Corruption Detection (#54)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    test('multi-block v3 SSTable passes get(), iterator(), and verifyChecksums()', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);
        const sstPath = path.join(dir, '000001.sst');

        // > 16KB of entries ensures multiple data blocks
        const entries = [];
        for (let i = 0; i < 150; i++) {
            const key = `k_${String(i).padStart(4, '0')}`;
            entries.push({ key, value: { id: i, payload: 'x'.repeat(220) } });
        }

        await SSTableBuilder.build(entries, sstPath);

        const sst = new SSTable(sstPath, 1);
        await sst.open();
        try {
            expect(sst.formatVersion).toBe(SSTABLE_FORMAT_V3);
            expect(sst.index.length).toBeGreaterThan(1);

            const verifiedBlocks = await sst.verifyChecksums();
            expect(verifiedBlocks).toBe(sst.index.length);

            expect(await sst.get('k_0000')).toEqual({ id: 0, payload: 'x'.repeat(220) });
            expect(await sst.get('k_0149')).toEqual({ id: 149, payload: 'x'.repeat(220) });

            const scanned = [];
            for await (const item of sst.iterator('k_0050', 'k_0060')) {
                scanned.push(item.key);
            }
            expect(scanned).toHaveLength(10);
        } finally {
            await sst.close();
        }
    });

    test('detects bit flips in data block payload, block type byte, and CRC trailer', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const makeSampleSst = async (name) => {
            const sstPath = path.join(dir, name);
            const entries = [];
            for (let i = 0; i < 120; i++) {
                entries.push({ key: `item_${String(i).padStart(4, '0')}`, value: 'y'.repeat(250) });
            }
            await SSTableBuilder.build(entries, sstPath);
            const sst = new SSTable(sstPath, 1);
            await sst.open();
            const indexCopy = sst.index.map((e) => ({ ...e }));
            await sst.close();
            return { sstPath, index: indexCopy };
        };

        // 1. Corrupt payload byte inside second data block
        const payloadCase = await makeSampleSst('000001.sst');
        const secondBlock = payloadCase.index[1];
        await flipBitAt(payloadCase.sstPath, secondBlock.offset + 8, 0x20);

        const sstPayload = new SSTable(payloadCase.sstPath, 1);
        await sstPayload.open();
        try {
            // Uncorrupted first block still reads cleanly
            expect(await sstPayload.get('item_0000')).toBe('y'.repeat(250));

            let caught = null;
            try {
                await sstPayload.get(secondBlock.key);
            } catch (err) {
                caught = err;
            }
            expect(caught).toBeInstanceOf(CorruptionError);
            expect(caught.file).toBe(payloadCase.sstPath);
            expect(caught.blockOffset).toBe(secondBlock.offset);
            expect(caught.section).toBe('data block');
            expect(caught.expected).not.toBe(caught.actual);

            // Range scan and verifyChecksums also fail with CorruptionError
            const drain = async () => {
                for await (const item of sstPayload.iterator()) {
                    void item;
                }
            };
            await expect(drain()).rejects.toThrow(CorruptionError);
            await expect(sstPayload.verifyChecksums()).rejects.toThrow(CorruptionError);
        } finally {
            await sstPayload.close();
        }

        // 2. Corrupt BlockType byte (stored at block end - SSTABLE_DATA_BLOCK_TRAILER_SIZE)
        const typeCase = await makeSampleSst('000002.sst');
        const firstBlock = typeCase.index[0];
        const blockTypeOffset = firstBlock.offset + firstBlock.length - SSTABLE_DATA_BLOCK_TRAILER_SIZE;
        await flipBitAt(typeCase.sstPath, blockTypeOffset, 0x01);

        const sstType = new SSTable(typeCase.sstPath, 2);
        await sstType.open();
        try {
            await expect(sstType.get('item_0000')).rejects.toThrow(CorruptionError);
        } finally {
            await sstType.close();
        }

        // 3. Corrupt CRC32 trailer byte itself
        const crcCase = await makeSampleSst('000003.sst');
        const crcByteOffset = crcCase.index[0].offset + crcCase.index[0].length - 1;
        await flipBitAt(crcCase.sstPath, crcByteOffset, 0x80);

        const sstCrc = new SSTable(crcCase.sstPath, 3);
        await sstCrc.open();
        try {
            await expect(sstCrc.get('item_0000')).rejects.toThrow(CorruptionError);
        } finally {
            await sstCrc.close();
        }
    });

    test('detects index block, bloom filter, and footer corruption on SSTable.open()', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);
        const origPath = path.join(dir, '000001.sst');

        await SSTableBuilder.build(
            [
                { key: 'a', value: 'alpha' },
                { key: 'b', value: 'beta' },
                { key: 'c', value: 'gamma' }
            ],
            origPath
        );

        const raw = await fs.readFile(origPath);
        const footerStart = raw.length - SSTABLE_VERSIONED_FOOTER_SIZE;
        const indexOffset = Number(raw.readBigUInt64BE(footerStart));
        const bloomOffset = Number(raw.readBigUInt64BE(footerStart + 8));

        // 1. Flip bit inside index block payload
        const badIndexPath = path.join(dir, '000002.sst');
        await fs.writeFile(badIndexPath, raw);
        await flipBitAt(badIndexPath, indexOffset + 2, 0x04);
        const sstBadIndex = new SSTable(badIndexPath, 2);
        let indexErr = null;
        try {
            await sstBadIndex.open();
        } catch (err) {
            indexErr = err;
        }
        expect(indexErr).toBeInstanceOf(CorruptionError);
        expect(indexErr.section).toBe('index block');
        expect(indexErr.blockOffset).toBe(indexOffset);

        // 2. Flip bit in index CRC32 trailer
        const badIndexCrcPath = path.join(dir, '000003.sst');
        await fs.writeFile(badIndexCrcPath, raw);
        await flipBitAt(badIndexCrcPath, bloomOffset - SSTABLE_SECTION_CRC_SIZE, 0x01);
        await expect(new SSTable(badIndexCrcPath, 3).open()).rejects.toThrow(CorruptionError);

        // 3. Flip bit inside bloom filter payload
        const badBloomPath = path.join(dir, '000004.sst');
        await fs.writeFile(badBloomPath, raw);
        await flipBitAt(badBloomPath, bloomOffset + 10, 0x10);
        let bloomErr = null;
        try {
            await new SSTable(badBloomPath, 4).open();
        } catch (err) {
            bloomErr = err;
        }
        expect(bloomErr).toBeInstanceOf(CorruptionError);
        expect(bloomErr.section).toBe('bloom filter');
        expect(bloomErr.blockOffset).toBe(bloomOffset);

        // 4. Flip bit inside footer metadata (caught by footer CRC32)
        const badFooterPath = path.join(dir, '000005.sst');
        await fs.writeFile(badFooterPath, raw);
        await flipBitAt(badFooterPath, footerStart + 18, 0x02);
        let footerErr = null;
        try {
            await new SSTable(badFooterPath, 5).open();
        } catch (err) {
            footerErr = err;
        }
        expect(footerErr).toBeInstanceOf(CorruptionError);
        expect(footerErr.section).toBe('footer');
    });

    test('aborts compaction cleanly on CorruptionError without losing or mutating manifest/SSTables', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const lsm = new LSMTree(dir);
        await lsm.open();
        await lsm.put('k1', 'value_1');
        await lsm.checkpoint();
        await lsm.put('k2', 'value_2');
        await lsm.checkpoint();
        await lsm.close();

        expect((await fs.readdir(dir)).filter((f) => f.endsWith('.sst')).sort()).toEqual([
            '000001.sst',
            '000002.sst'
        ]);

        const manifestPath = path.join(dir, 'LSM_MANIFEST');
        const manifestBefore = await fs.readFile(manifestPath, 'utf8');

        // Reopen normally, then corrupt SSTable #1's data block on disk before compacting
        const lsm2 = new LSMTree(dir);
        await lsm2.open();
        const sst1Path = path.join(dir, '000001.sst');
        await flipBitAt(sst1Path, 6, 0x01);

        let compactErr = null;
        try {
            await lsm2.compact();
        } catch (err) {
            compactErr = err;
        }

        expect(compactErr).toBeInstanceOf(CorruptionError);
        expect(compactErr.file).toBe(sst1Path);
        expect(compactErr.section).toBe('data block');
        expect(lsm2.compacting).toBe(false);
        expect(lsm2.sstables.map((s) => s.id).sort((a, b) => a - b)).toEqual([1, 2]);
        expect(await lsm2.get('k2')).toBe('value_2');

        // Manifest and on-disk SSTable inventory must be completely unchanged, with no leftover .tmp/.sst
        const manifestAfter = await fs.readFile(manifestPath, 'utf8');
        expect(manifestAfter).toBe(manifestBefore);
        const dirEntries = await fs.readdir(dir);
        expect(dirEntries.some((f) => f.endsWith('.tmp'))).toBe(false);
        expect(dirEntries.filter((f) => f.endsWith('.sst')).sort()).toEqual(['000001.sst', '000002.sst']);

        await lsm2.close();

        // Also confirm index corruption prevents reopening when the index CRC fails
        await flipBitAt(path.join(dir, '000002.sst'), (await fs.readFile(path.join(dir, '000002.sst'))).length - SSTABLE_VERSIONED_FOOTER_SIZE - SSTABLE_SECTION_CRC_SIZE - 5, 0x01);
        const lsm3 = new LSMTree(dir);
        await expect(lsm3.open()).rejects.toThrow(CorruptionError);
    });

    test('maintains backward compatibility with unchecksummed v1 and v2 SSTables and upgrades on compaction', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        await SSTableBuilder.build([{ key: 'k_v1', value: 'old_v1' }], path.join(dir, '000001.sst'), {
            formatVersion: SSTABLE_FORMAT_V1
        });
        await SSTableBuilder.build([{ key: 'k_v2', value: 'old_v2' }], path.join(dir, '000002.sst'), {
            formatVersion: SSTABLE_FORMAT_V2
        });

        const lsm = new LSMTree(dir);
        await lsm.open();
        try {
            expect(lsm.sstables.map((s) => s.formatVersion)).toEqual([SSTABLE_FORMAT_V2, SSTABLE_FORMAT_V1]);
            expect(await lsm.get('k_v1')).toBe('old_v1');
            expect(await lsm.get('k_v2')).toBe('old_v2');

            await lsm.compact();
            expect(lsm.sstables).toHaveLength(1);
            expect(lsm.sstables[0].formatVersion).toBe(SSTABLE_CURRENT_FORMAT_VERSION);
            expect(await lsm.sstables[0].verifyChecksums()).toBe(1);
            expect(await lsm.get('k_v1')).toBe('old_v1');
            expect(await lsm.get('k_v2')).toBe('old_v2');
        } finally {
            await lsm.close();
        }
    });
});
