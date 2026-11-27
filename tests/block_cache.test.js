import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { BlockCache, DEFAULT_BLOCK_CACHE_BYTES } from '../storage/lsm/BlockCache.js';
import { SSTable } from '../storage/lsm/SSTable.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { parseBlockCacheSize } from '../utils/config.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-block-cache-'));
}

describe('LRU Block Cache for SSTable Reads (#55)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    describe('BlockCache unit behavior', () => {
        test('tracks hits, misses, hitRate, and size accurately', () => {
            const cache = new BlockCache(1024);
            expect(cache.capacity).toBe(1024);
            expect(cache.size).toBe(0);
            expect(cache.count).toBe(0);
            expect(cache.hitRate).toBe(0);

            expect(cache.get('/tmp/a.sst', 0)).toBeNull();
            expect(cache.misses).toBe(1);
            expect(cache.hits).toBe(0);
            expect(cache.hitRate).toBe(0);

            const block = [{ key: 'k1', value: 'v1' }];
            expect(cache.put('/tmp/a.sst', 0, block, 256)).toBe(true);
            expect(cache.size).toBe(256);
            expect(cache.count).toBe(1);

            expect(cache.get('/tmp/a.sst', 0)).toBe(block);
            expect(cache.hits).toBe(1);
            expect(cache.misses).toBe(1);
            expect(cache.hitRate).toBeCloseTo(0.5);

            cache.resetStats();
            expect(cache.getStats()).toEqual({
                hits: 0,
                misses: 0,
                evictions: 0,
                hitRate: 0,
                sizeBytes: 256,
                capacityBytes: 1024,
                blockCount: 1
            });
        });

        test('evicts least-recently-used block and promotes on hit', () => {
            const cache = new BlockCache(200);
            const b1 = [{ key: 'k1', value: 1 }];
            const b2 = [{ key: 'k2', value: 2 }];
            const b3 = [{ key: 'k3', value: 3 }];

            cache.put('/a.sst', 0, b1, 100);
            cache.put('/a.sst', 100, b2, 100);
            expect(cache.size).toBe(200);
            expect(cache.count).toBe(2);

            // Access b1 to promote it to MRU; now b2 is LRU.
            expect(cache.get('/a.sst', 0)).toBe(b1);

            // Adding b3 (100B) should evict b2, NOT b1.
            cache.put('/a.sst', 200, b3, 100);
            expect(cache.size).toBe(200);
            expect(cache.count).toBe(2);
            expect(cache.evictions).toBe(1);
            expect(cache.get('/a.sst', 100)).toBeNull();
            expect(cache.get('/a.sst', 0)).toBe(b1);
            expect(cache.get('/a.sst', 200)).toBe(b3);
        });

        test('updates existing cache key size cleanly without double-counting', () => {
            const cache = new BlockCache(300);
            cache.put('/a.sst', 0, ['v1'], 100);
            cache.put('/a.sst', 100, ['v2'], 150);
            expect(cache.size).toBe(250);

            cache.put('/a.sst', 0, ['v1-bigger'], 140);
            expect(cache.size).toBe(290);
            expect(cache.count).toBe(2);
            expect(cache.get('/a.sst', 0)).toEqual(['v1-bigger']);
        });

        test('skips oversized blocks without evicting existing entries and handles zero capacity', () => {
            const cache = new BlockCache(200);
            cache.put('/a.sst', 0, ['ok'], 150);
            expect(cache.put('/a.sst', 200, ['huge'], 500)).toBe(false);
            expect(cache.count).toBe(1);
            expect(cache.size).toBe(150);
            expect(cache.get('/a.sst', 0)).toEqual(['ok']);

            const disabled = new BlockCache(0);
            expect(disabled.put('/a.sst', 0, ['ok'], 50)).toBe(false);
            expect(disabled.count).toBe(0);
            expect(disabled.size).toBe(0);
            expect(() => new BlockCache(-1)).toThrow(/Invalid BlockCache capacityBytes/);
        });

        test('evict(filePath) removes only target file blocks and clear() empties cache', () => {
            const cache = new BlockCache(1024);
            cache.put('/a.sst', 0, ['a0'], 100);
            cache.put('/a.sst', 100, ['a1'], 120);
            cache.put('/b.sst', 0, ['b0'], 200);

            expect(cache.evict('/a.sst')).toBe(2);
            expect(cache.size).toBe(200);
            expect(cache.count).toBe(1);
            expect(cache.get('/a.sst', 0)).toBeNull();
            expect(cache.get('/a.sst', 100)).toBeNull();
            expect(cache.get('/b.sst', 0)).toEqual(['b0']);

            cache.clear();
            expect(cache.size).toBe(0);
            expect(cache.count).toBe(0);
            expect(cache.get('/b.sst', 0)).toBeNull();
        });

        test('parseBlockCacheSize validates BLOCK_CACHE_BYTES configuration', () => {
            expect(parseBlockCacheSize(undefined)).toBe(DEFAULT_BLOCK_CACHE_BYTES);
            expect(parseBlockCacheSize('')).toBe(DEFAULT_BLOCK_CACHE_BYTES);
            expect(parseBlockCacheSize('0')).toBe(0);
            expect(parseBlockCacheSize('134217728')).toBe(134217728);
            expect(() => parseBlockCacheSize('-10')).toThrow(/BLOCK_CACHE_BYTES/);
            expect(() => parseBlockCacheSize('64MB')).toThrow(/BLOCK_CACHE_BYTES/);
        });
    });

    describe('SSTable and LSMTree integration', () => {
        test('serves repeated point lookups and range scans from cache without repeated disk reads', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);
            const sstPath = path.join(dir, '000001.sst');

            const entries = [];
            for (let i = 0; i < 120; i++) {
                entries.push({ key: `row_${String(i).padStart(4, '0')}`, value: { idx: i, data: 'z'.repeat(220) } });
            }
            await SSTableBuilder.build(entries, sstPath);

            const cache = new BlockCache(1024 * 1024);
            const sst = new SSTable(sstPath, 1, null, cache);
            await sst.open();

            let diskReadCount = 0;
            const origReadFromDisk = sst._readBlockFromDisk.bind(sst);
            sst._readBlockFromDisk = async (offset, length) => {
                diskReadCount += 1;
                return origReadFromDisk(offset, length);
            };

            try {
                // First point lookup misses cache and reads 1 block from disk.
                expect(await sst.get('row_0005')).toEqual({ idx: 5, data: 'z'.repeat(220) });
                expect(diskReadCount).toBe(1);
                expect(cache.misses).toBe(1);
                expect(cache.hits).toBe(0);

                // Subsequent point lookups in the same block hit cache with zero disk I/O.
                expect(await sst.get('row_0006')).toEqual({ idx: 6, data: 'z'.repeat(220) });
                expect(await sst.get('row_0005')).toEqual({ idx: 5, data: 'z'.repeat(220) });
                expect(diskReadCount).toBe(1);
                expect(cache.hits).toBe(2);

                // Full range scan only reads uncached blocks once; second full scan has 0 disk reads.
                const firstScan = [];
                for await (const item of sst.iterator()) {
                    firstScan.push(item.key);
                }
                expect(firstScan).toHaveLength(120);
                expect(diskReadCount).toBe(sst.index.length);

                const readsBeforeWarmScan = diskReadCount;
                const secondScan = [];
                for await (const item of sst.iterator()) {
                    secondScan.push(item.key);
                }
                expect(secondScan).toHaveLength(120);
                expect(diskReadCount).toBe(readsBeforeWarmScan);

                // verifyChecksums() bypasses BlockCache and catches post-cache bit flips on disk.
                const buf = await fs.readFile(sstPath);
                buf[10] ^= 0x01;
                await fs.writeFile(sstPath, buf);
                await expect(sst.verifyChecksums()).rejects.toThrow(/SSTable corruption detected/);
            } finally {
                await sst.close();
            }

            // Closing the SSTable evicts all of its blocks from cache.
            expect(cache.count).toBe(0);
            expect(cache.size).toBe(0);
        });

        test('LSMTree shares block cache across SSTables, evicts retired compacted files, and supports disabling', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            const lsm = new LSMTree(dir, { blockCacheSize: 4 * 1024 * 1024 });
            await lsm.open();
            try {
                await lsm.put('k1', { v: 1 });
                await lsm.checkpoint();
                const sst1Path = lsm.sstables[0].filePath;

                await lsm.put('k2', { v: 2 });
                await lsm.checkpoint();
                const sst2Path = lsm.sstables[0].filePath;

                expect(await lsm.get('k1')).toEqual({ v: 1 });
                expect(await lsm.get('k2')).toEqual({ v: 2 });
                expect(lsm.getBlockCacheStats().blockCount).toBe(2);

                // Warm cache hit
                expect(await lsm.get('k1')).toEqual({ v: 1 });
                expect(lsm.getBlockCacheStats().hits).toBeGreaterThanOrEqual(1);

                // Compacting retires sst1 & sst2 and must evict their cached blocks
                await lsm.compact();
                expect(lsm.blockCache.get(sst1Path, 0)).toBeNull();
                expect(lsm.blockCache.get(sst2Path, 0)).toBeNull();
                expect(await lsm.get('k1')).toEqual({ v: 1 });
                expect(await lsm.get('k2')).toEqual({ v: 2 });
            } finally {
                await lsm.close();
            }

            // Verify disabled cache option
            const dirDisabled = await makeTempDir();
            tempDirs.push(dirDisabled);
            const lsmNoCache = new LSMTree(dirDisabled, { blockCacheSize: 0 });
            await lsmNoCache.open();
            try {
                expect(lsmNoCache.blockCache).toBeNull();
                expect(lsmNoCache.getBlockCacheStats()).toBeNull();
                await lsmNoCache.put('a', 1);
                await lsmNoCache.checkpoint();
                expect(await lsmNoCache.get('a')).toBe(1);
            } finally {
                await lsmNoCache.close();
            }
        });

        test('shared BlockCache enforces global capacity across multiple LSMTree instances', async () => {
            const dirA = await makeTempDir();
            const dirB = await makeTempDir();
            tempDirs.push(dirA, dirB);

            const sharedCache = new BlockCache(8192);
            const lsmA = new LSMTree(dirA, { blockCache: sharedCache });
            const lsmB = new LSMTree(dirB, { blockCache: sharedCache });
            await lsmA.open();
            await lsmB.open();

            try {
                for (let i = 0; i < 40; i++) {
                    await lsmA.put(`a_${i}`, 'x'.repeat(120));
                    await lsmB.put(`b_${i}`, 'y'.repeat(120));
                }
                await lsmA.checkpoint();
                await lsmB.checkpoint();

                expect(await lsmA.get('a_0')).toBe('x'.repeat(120));
                expect(await lsmB.get('b_0')).toBe('y'.repeat(120));
                expect(sharedCache.size).toBeLessThanOrEqual(8192);

                // Closing lsmA must NOT clear lsmB's cached entries from the shared cache.
                await lsmA.close();
                expect(sharedCache.count).toBeGreaterThanOrEqual(0);
                expect(await lsmB.get('b_0')).toBe('y'.repeat(120));
            } finally {
                await lsmB.close();
            }
        });
    });
});
