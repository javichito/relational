import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { LSMTree, LSMOptions } from '../storage/lsm/LSMTree.js';
import {
    LSMOptions as DirectLSMOptions,
    DEFAULT_MEMTABLE_SIZE
} from '../storage/lsm/LSMOptions.js';
import { DEFAULT_BLOCK_SIZE, MIN_BLOCK_SIZE, MAX_BLOCK_SIZE } from '../storage/lsm/SSTableBuilder.js';
import { DEFAULT_BLOOM_BITS_PER_KEY } from '../storage/lsm/BloomFilter.js';
import { DEFAULT_BLOCK_CACHE_BYTES } from '../storage/lsm/BlockCache.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-lsm-options-'));
}

describe('LSM Engine Configurable Options (#61)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    test('LSMOptions.defaults() exposes documented defaults and is immutable', () => {
        expect(LSMOptions).toBe(DirectLSMOptions);

        const opts = LSMOptions.defaults();
        expect(opts).toBeInstanceOf(LSMOptions);
        expect(Object.isFrozen(opts)).toBe(true);

        expect(opts.memtableSize).toBe(DEFAULT_MEMTABLE_SIZE);
        expect(opts.maxImmutableMemtables).toBe(4);
        expect(opts.blockSize).toBe(DEFAULT_BLOCK_SIZE);
        expect(opts.compression).toBe('zstd');
        expect(opts.bloomFilterBitsPerKey).toBe(DEFAULT_BLOOM_BITS_PER_KEY);
        expect(opts.maxLevels).toBe(7);
        expect(opts.levelRatio).toBe(10);
        expect(opts.l0FileLimit).toBe(4);
        expect(opts.l0SlowdownTrigger).toBe(8);
        expect(opts.l0StopTrigger).toBe(12);
        expect(opts.maxBytesPerLevel).toBeNull();
        expect(opts.blockCacheSize).toBe(DEFAULT_BLOCK_CACHE_BYTES);
        expect(opts.rateLimitBytesPerSec).toBe(0);
        expect(opts.tombstoneRetentionMs).toBe(0);
        expect(opts.syncWrites).toBe(true);
        expect(opts.enableValueSeparation).toBe(true);
        expect(opts.enableBlobCompression).toBe(true);

        const json = opts.toJSON();
        expect(json.memtableSize).toBe(DEFAULT_MEMTABLE_SIZE);
        expect(json.syncWrites).toBe(true);
    });

    test('validates bounds and types strictly on invalid option values', () => {
        expect(() => new LSMOptions('invalid')).toThrow(TypeError);
        expect(() => new LSMOptions({ memtableSize: 512 })).toThrow(RangeError);
        expect(() => new LSMOptions({ memtableSize: 2048.5 })).toThrow(RangeError);
        expect(() => new LSMOptions({ maxImmutableMemtables: 0 })).toThrow(RangeError);
        expect(() => new LSMOptions({ blockSize: MIN_BLOCK_SIZE - 1 })).toThrow(RangeError);
        expect(() => new LSMOptions({ blockSize: MAX_BLOCK_SIZE + 1 })).toThrow(RangeError);
        expect(() => new LSMOptions({ blockSize: 4096.2 })).toThrow(RangeError);
        expect(() => new LSMOptions({ compression: 'snappy' })).toThrow(/Invalid SSTable compression/);
        expect(() => new LSMOptions({ bloomFilterBitsPerKey: 0 })).toThrow(RangeError);
        expect(() => new LSMOptions({ bloomFilterBitsPerKey: -4 })).toThrow(RangeError);
        expect(() => new LSMOptions({ bloomFilterBitsPerKey: 65 })).toThrow(RangeError);
        expect(() => new LSMOptions({ maxLevels: 1 })).toThrow(RangeError);
        expect(() => new LSMOptions({ levelRatio: 1.5 })).toThrow(RangeError);
        expect(() => new LSMOptions({ l0FileLimit: 0 })).toThrow(RangeError);
        expect(() => new LSMOptions({ l0SlowdownTrigger: 10, l0StopTrigger: 5 })).toThrow(RangeError);
        expect(() => new LSMOptions({ softPendingCompactionLimit: 1000, hardPendingCompactionLimit: 500 })).toThrow(RangeError);
        expect(() => new LSMOptions({ maxBytesPerLevel: [] })).toThrow(RangeError);
        expect(() => new LSMOptions({ maxBytesPerLevel: '100' })).toThrow(RangeError);
        expect(() => new LSMOptions({ maxBytesPerLevel: [1024, -10] })).toThrow(RangeError);
        expect(() => new LSMOptions({ blockCacheSize: -1 })).toThrow(RangeError);
        expect(() => new LSMOptions({ rateLimitBytesPerSec: -50 })).toThrow(RangeError);
        expect(() => new LSMOptions({ tombstoneRetentionMs: -1 })).toThrow(RangeError);
        expect(() => new LSMOptions({ syncWrites: 'yes' })).toThrow(TypeError);
        expect(() => LSMOptions.fromPreset('nonexistent')).toThrow(/Unknown LSMOptions preset/);
    });

    test('supports default, bulkLoad, analytics, and embedded presets with overrides', () => {
        expect(Object.isFrozen(LSMOptions.presets)).toBe(true);
        expect(Object.keys(LSMOptions.presets).sort()).toEqual(['analytics', 'bulkLoad', 'default', 'embedded']);

        const def = LSMOptions.fromPreset('default');
        expect(def.toJSON()).toEqual(LSMOptions.defaults().toJSON());

        const bulk = LSMOptions.fromPreset('bulkLoad');
        expect(bulk.memtableSize).toBe(64 * 1024 * 1024);
        expect(bulk.maxImmutableMemtables).toBe(6);
        expect(bulk.l0FileLimit).toBe(12);
        expect(bulk.compression).toBe('none');
        expect(bulk.syncWrites).toBe(false);

        const analytics = LSMOptions.fromPreset('analytics', { bloomFilterBitsPerKey: 20 });
        expect(analytics.blockCacheSize).toBe(512 * 1024 * 1024);
        expect(analytics.bloomFilterBitsPerKey).toBe(20);
        expect(analytics.compression).toBe('zstd');
        expect(analytics.blockSize).toBe(32 * 1024);

        const embedded = LSMOptions.fromPreset('embedded');
        expect(embedded.memtableSize).toBe(1 * 1024 * 1024);
        expect(embedded.maxImmutableMemtables).toBe(2);
        expect(embedded.blockCacheSize).toBe(8 * 1024 * 1024);
        expect(embedded.blockSize).toBe(4 * 1024);
    });

    test('small memtableSize triggers automatic flush without explicit flush()', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const opts = new LSMOptions({ memtableSize: 2048, blockCacheSize: 1024 * 1024 });
        const lsm = new LSMTree(dir, opts);
        expect(lsm.getOptions().memtableSize).toBe(2048);

        await lsm.open();
        try {
            for (let i = 0; i < 60; i++) {
                await lsm.put(`key-${String(i).padStart(3, '0')}`, { payload: 'x'.repeat(64), idx: i });
            }
            expect(lsm.sstables.length).toBeGreaterThanOrEqual(1);
            expect(await lsm.get('key-000')).toEqual({ payload: 'x'.repeat(64), idx: 0 });
            expect(await lsm.get('key-059')).toEqual({ payload: 'x'.repeat(64), idx: 59 });
        } finally {
            await lsm.close();
        }
    });

    test('blockSize and bloomFilterBitsPerKey shape both flushed and compacted SSTables', async () => {
        const smallDir = await makeTempDir();
        const largeDir = await makeTempDir();
        tempDirs.push(smallDir, largeDir);

        const lsmSmall = new LSMTree(smallDir, new LSMOptions({
            blockSize: 1024,
            bloomFilterBitsPerKey: 4,
            compression: 'none',
            l0FileLimit: 1
        }));
        const lsmLarge = new LSMTree(largeDir, new LSMOptions({
            blockSize: 32 * 1024,
            bloomFilterBitsPerKey: 20,
            compression: 'none',
            l0FileLimit: 1
        }));

        await Promise.all([lsmSmall.open(), lsmLarge.open()]);
        try {
            for (let batch = 0; batch < 2; batch++) {
                for (let i = 0; i < 60; i++) {
                    const key = `k-${batch}-${String(i).padStart(3, '0')}`;
                    const val = `val-${'a'.repeat(100)}-${i}`;
                    await lsmSmall.put(key, val);
                    await lsmLarge.put(key, val);
                }
                await lsmSmall.flushLocal();
                await lsmLarge.flushLocal();
            }

            const smallFlushedBlocks = lsmSmall.sstables[0].index.length;
            const largeFlushedBlocks = lsmLarge.sstables[0].index.length;
            expect(smallFlushedBlocks).toBeGreaterThan(largeFlushedBlocks);
            expect(lsmLarge.sstables[0].bloom.size).toBeGreaterThan(lsmSmall.sstables[0].bloom.size);

            // Compact into L1 and verify worker honors both blockSize and bloomBitsPerKey.
            await lsmSmall.compact({ leveled: false, minTables: 2 });
            await lsmLarge.compact({ leveled: false, minTables: 2 });

            expect(lsmSmall.sstables).toHaveLength(1);
            expect(lsmLarge.sstables).toHaveLength(1);
            expect(lsmSmall.sstables[0].index.length).toBeGreaterThan(lsmLarge.sstables[0].index.length);
            expect(lsmLarge.sstables[0].bloom.size).toBeGreaterThan(lsmSmall.sstables[0].bloom.size);

            expect(await lsmSmall.get('k-1-042')).toBe(`val-${'a'.repeat(100)}-42`);
            expect(await lsmLarge.get('k-1-042')).toBe(`val-${'a'.repeat(100)}-42`);
        } finally {
            await Promise.all([lsmSmall.close(), lsmLarge.close()]);
        }

        // Reopen and verify persisted SSTables with custom block sizes decode identically.
        const reopenedSmall = new LSMTree(smallDir);
        await reopenedSmall.open();
        try {
            expect(await reopenedSmall.get('k-0-015')).toBe(`val-${'a'.repeat(100)}-15`);
        } finally {
            await reopenedSmall.close();
        }
    });

    test('maxBytesPerLevel, rateLimitBytesPerSec, and syncWrites configure compaction, I/O limiter, and WAL fsync', async () => {
        const asyncDir = await makeTempDir();
        const syncDir = await makeTempDir();
        tempDirs.push(asyncDir, syncDir);

        const lsmAsync = new LSMTree(asyncDir, new LSMOptions({
            maxLevels: 5,
            levelRatio: 5,
            maxBytesPerLevel: [1024, 4096],
            rateLimitBytesPerSec: 1_000_000,
            syncWrites: false
        }));
        const lsmSync = new LSMTree(syncDir);

        await Promise.all([lsmAsync.open(), lsmSync.open()]);
        try {
            const levelStats = lsmAsync.getLevelStats();
            expect(levelStats[0].maxBytes).toBe(Infinity);
            expect(levelStats[1].maxBytes).toBe(1024);
            expect(levelStats[2].maxBytes).toBe(4096);
            expect(levelStats[3].maxBytes).toBe(20480); // Extrapolated 4096 * levelRatio (5)

            expect(lsmAsync.rateLimiter).not.toBeNull();
            expect(lsmAsync.rateLimiter.bytesPerSecond).toBe(1_000_000);

            await lsmAsync.put('alpha', 'one');
            await lsmSync.put('alpha', 'one');

            expect(lsmAsync._standaloneWal.getStats().totalWrites).toBe(1);
            expect(lsmAsync._standaloneWal.getStats().syncCount).toBe(0);
            expect(lsmSync._standaloneWal.getStats().syncCount).toBe(1);
        } finally {
            await Promise.all([lsmAsync.close(), lsmSync.close()]);
        }

        // WAL replay recovers buffered OS writes written with syncWrites: false.
        const reopened = new LSMTree(asyncDir);
        await reopened.open();
        try {
            expect(await reopened.get('alpha')).toBe('one');
        } finally {
            await reopened.close();
        }
    });

    test('preserves backward compatibility with legacy flat options and writeController hooks', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const customSleep = async () => {};
        const lsm = new LSMTree(dir, {
            l0CompactionTrigger: 6,
            levelSizeMultiplier: 4,
            bloomBitsPerKey: 12,
            writeController: {
                l0SlowdownTrigger: 9,
                l0StopTrigger: 15,
                sleepFn: customSleep
            }
        });

        await lsm.open();
        try {
            expect(lsm.compactionPolicy.l0CompactionTrigger).toBe(6);
            expect(lsm.compactionPolicy.levelSizeMultiplier).toBe(4);
            expect(lsm.bloomFilterBitsPerKey).toBe(12);
            expect(lsm.writeController.l0SlowdownTrigger).toBe(9);
            expect(lsm.writeController.l0StopTrigger).toBe(15);
            expect(lsm.writeController._sleep).toBe(customSleep);
        } finally {
            await lsm.close();
        }
    });
});
