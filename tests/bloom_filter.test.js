import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
    BloomFilter,
    BLOOM_MAGIC,
    BLOOM_VERSION_V1,
    BLOOM_VERSION_V2,
    DEFAULT_BLOOM_BITS_PER_KEY,
    murmur3_32
} from '../storage/lsm/BloomFilter.js';
import {
    SSTABLE_FORMAT_V1,
    SSTABLE_FORMAT_V2,
    SSTABLE_FLAG_BLOOM_V2
} from '../storage/lsm/FormatVersion.js';
import { SSTable } from '../storage/lsm/SSTable.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-bloom-'));
}

describe('Enhanced Bloom Filter Hashing (#21)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    test('MurmurHash3 produces deterministic well-distributed 32-bit digests', () => {
        const hEmpty = murmur3_32(Buffer.from(''), 0);
        const hQuick = murmur3_32(Buffer.from('hello'), 0);
        const hQuick2 = murmur3_32(Buffer.from('hello'), 0);
        const hNear = murmur3_32(Buffer.from('hellp'), 0);

        expect(hQuick).toBe(hQuick2);
        expect(hEmpty).not.toBe(hQuick);
        expect(hQuick).not.toBe(hNear);
        expect(Number.isInteger(hQuick) && hQuick >= 0 && hQuick <= 0xFFFFFFFF).toBe(true);
    });

    test('achieves zero false negatives and <1.5% false positive rate at 10 bits/key across 50k probes', () => {
        const numInserted = 10_000;
        const filter = BloomFilter.forExpectedItems(numInserted, DEFAULT_BLOOM_BITS_PER_KEY);

        expect(filter.version).toBe(BLOOM_VERSION_V2);
        expect(filter.hashes).toBe(7); // round(ln(2) * 10) === 7
        expect(filter.size).toBeGreaterThanOrEqual(numInserted * DEFAULT_BLOOM_BITS_PER_KEY);

        const specialKeys = ['', 'row:public.users:1', 'uuid:550e8400-e29b-41d4-a716-446655440000', 'utf8:こんにちは🚀'];
        for (const k of specialKeys) {
            filter.add(k);
        }
        for (let i = 0; i < numInserted; i++) {
            filter.add(`row:public.orders:${String(i).padStart(8, '0')}`);
        }

        // 0% false negatives
        for (const k of specialKeys) {
            expect(filter.mightContain(k)).toBe(true);
        }
        for (let i = 0; i < numInserted; i++) {
            expect(filter.mightContain(`row:public.orders:${String(i).padStart(8, '0')}`)).toBe(true);
        }

        // Measure empirical false positive rate across 50,000 disjoint keys
        const probeCount = 50_000;
        let falsePositives = 0;
        for (let i = numInserted; i < numInserted + probeCount; i++) {
            if (filter.mightContain(`row:public.orders:${String(i).padStart(8, '0')}`)) {
                falsePositives += 1;
            }
        }
        const fpRate = falsePositives / probeCount;
        expect(fpRate).toBeLessThan(0.015);
    });

    test('serializes and deserializes v2 BLMF payloads and legacy v1 FNV-1a raw buffers cleanly', () => {
        const v2 = BloomFilter.forExpectedItems(500, 12);
        v2.add('alpha');
        v2.add('beta');
        v2.add('unicode:éàü');

        const bufV2 = v2.serialize();
        expect(bufV2.subarray(0, 4).equals(BLOOM_MAGIC)).toBe(true);
        expect(bufV2.readUInt8(4)).toBe(BLOOM_VERSION_V2);
        expect(bufV2.readUInt8(5)).toBe(v2.hashes);

        const v2Restored = BloomFilter.deserialize(bufV2, { version: BLOOM_VERSION_V2 });
        expect(v2Restored.version).toBe(BLOOM_VERSION_V2);
        expect(v2Restored.hashes).toBe(v2.hashes);
        expect(v2Restored.mightContain('alpha')).toBe(true);
        expect(v2Restored.mightContain('beta')).toBe(true);
        expect(v2Restored.mightContain('unicode:éàü')).toBe(true);
        expect(v2Restored.mightContain('definitely-absent-key-xyz')).toBe(false);

        const v1 = new BloomFilter(1024, 3, { version: BLOOM_VERSION_V1 });
        v1.add('legacy1');
        v1.add('legacy2');
        const bufV1 = v1.serialize();
        expect(bufV1.length).toBe(128);
        const v1Restored = BloomFilter.deserialize(bufV1, { version: BLOOM_VERSION_V1 });
        expect(v1Restored.version).toBe(BLOOM_VERSION_V1);
        expect(v1Restored.mightContain('legacy1')).toBe(true);
        expect(v1Restored.mightContain('legacy2')).toBe(true);
        expect(v1Restored.mightContain('not-in-v1')).toBe(false);
    });

    test('SSTableBuilder scales Bloom filter dynamically and filters >98% of missing lookups before disk I/O', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const smallPath = path.join(dir, '000001.sst');
        await SSTableBuilder.build(
            Array.from({ length: 10 }, (_, i) => ({ key: `s_${i}`, value: i })),
            smallPath
        );

        const largePath = path.join(dir, '000002.sst');
        const largeEntries = [];
        for (let i = 0; i < 5000; i++) {
            largeEntries.push({ key: `k_${String(i).padStart(6, '0')}`, value: { id: i } });
        }
        await SSTableBuilder.build(largeEntries, largePath);

        const sstSmall = new SSTable(smallPath, 1);
        const sstLarge = new SSTable(largePath, 2);
        await sstSmall.open();
        await sstLarge.open();

        try {
            expect(sstSmall.formatFlags & SSTABLE_FLAG_BLOOM_V2).toBe(SSTABLE_FLAG_BLOOM_V2);
            expect(sstLarge.formatFlags & SSTABLE_FLAG_BLOOM_V2).toBe(SSTABLE_FLAG_BLOOM_V2);
            expect(sstSmall.bloom.size).toBeLessThan(sstLarge.bloom.size);
            expect(sstLarge.bloom.size).toBeGreaterThanOrEqual(5000 * DEFAULT_BLOOM_BITS_PER_KEY);

            // Disable caching so only the Bloom filter prevents disk reads on misses
            sstLarge.blockCache = null;
            let diskReads = 0;
            const origRead = sstLarge._readBlockFromDisk.bind(sstLarge);
            sstLarge._readBlockFromDisk = async (offset, length) => {
                diskReads += 1;
                return origRead(offset, length);
            };

            for (let i = 0; i < 1000; i++) {
                const res = await sstLarge.get(`missing_${i}`);
                expect(res).toBeUndefined();
            }
            expect(diskReads).toBeLessThan(20); // < 2% false positive disk reads
            expect(await sstLarge.get('k_002500')).toEqual({ id: 2500 });
        } finally {
            await sstSmall.close();
            await sstLarge.close();
        }
    });

    test('maintains backward compatibility with legacy v1/v2 SSTable Bloom filters and upgrades via compact()', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        await SSTableBuilder.build([{ key: 'k_v1', value: 'v1' }], path.join(dir, '000001.sst'), {
            formatVersion: SSTABLE_FORMAT_V1
        });
        await SSTableBuilder.build([{ key: 'k_v2', value: 'v2' }], path.join(dir, '000002.sst'), {
            formatVersion: SSTABLE_FORMAT_V2
        });

        const lsm = new LSMTree(dir);
        await lsm.open();
        try {
            expect(lsm.sstables[0].bloom.version).toBe(BLOOM_VERSION_V1);
            expect(lsm.sstables[1].bloom.version).toBe(BLOOM_VERSION_V1);
            expect(await lsm.get('k_v1')).toBe('v1');
            expect(await lsm.get('k_v2')).toBe('v2');
            expect(await lsm.get('missing')).toBeNull();

            await lsm.compact();
            expect(lsm.sstables).toHaveLength(1);
            expect(lsm.sstables[0].formatFlags & SSTABLE_FLAG_BLOOM_V2).toBe(SSTABLE_FLAG_BLOOM_V2);
            expect(lsm.sstables[0].bloom.version).toBe(BLOOM_VERSION_V2);
            expect(await lsm.get('k_v1')).toBe('v1');
            expect(await lsm.get('k_v2')).toBe('v2');
        } finally {
            await lsm.close();
        }
    });
});
