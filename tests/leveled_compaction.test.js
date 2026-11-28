import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { jest } from '@jest/globals';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { SSTable } from '../storage/lsm/SSTable.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import { CompactionPolicy } from '../storage/lsm/Compaction.js';
import { LevelIterator, findFileForKey, findOverlappingFiles } from '../storage/lsm/LevelIterator.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../storage/lsm/mvccUtils.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-leveled-'));
}

describe('Leveled Compaction for Scalable LSM Tree (#53)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    describe('CompactionPolicy and LevelIterator unit tests', () => {
        test('computes level size targets, pending compaction bytes, and picks highest-score level', () => {
            const policy = new CompactionPolicy({
                maxLevels: 7,
                l0CompactionTrigger: 4,
                level1MaxBytes: 1000,
                levelSizeMultiplier: 10,
                targetFileSizeBytes: 500
            });

            expect(policy.maxBytesForLevel(0)).toBe(Infinity);
            expect(policy.maxBytesForLevel(1)).toBe(1000);
            expect(policy.maxBytesForLevel(2)).toBe(10_000);
            expect(policy.maxBytesForLevel(3)).toBe(100_000);

            const emptyLevels = Array.from({ length: 7 }, () => []);
            expect(policy.pickCompaction(emptyLevels)).toBeNull();
            expect(policy.getPendingCompactionBytes(emptyLevels)).toBe(0);

            // L0 triggers only when count > 4 (i.e., >= 5)
            const fourL0 = Array.from({ length: 7 }, () => []);
            for (let i = 1; i <= 4; i++) {
                fourL0[0].push({ id: i, fileSize: 200, minKey: 'a', maxKey: 'z' });
            }
            expect(policy.pickCompaction(fourL0)).toBeNull();

            fourL0[0].push({ id: 5, fileSize: 200, minKey: 'a', maxKey: 'z' });
            const l0Job = policy.pickCompaction(fourL0);
            expect(l0Job).not.toBeNull();
            expect(l0Job.srcLevel).toBe(0);
            expect(l0Job.dstLevel).toBe(1);
            expect(l0Job.inputsSrc).toHaveLength(5);
            expect(l0Job.isBottomMostLevel).toBe(true);

            // Higher score in L1 (3000 / 1000 = 3.0) beats L0 (5 / 4 = 1.25)
            const l1Over = Array.from({ length: 7 }, (_, idx) => [...fourL0[idx]]);
            l1Over[1].push(
                { id: 10, fileSize: 1500, minKey: 'a', maxKey: 'f', formatVersion: 3, formatFlags: 1 },
                { id: 11, fileSize: 1500, minKey: 'g', maxKey: 'm', formatVersion: 3, formatFlags: 1 }
            );
            l1Over[2].push({ id: 12, fileSize: 500, minKey: 'a', maxKey: 'c' });

            const l1Job = policy.pickCompaction(l1Over);
            expect(l1Job.srcLevel).toBe(1);
            expect(l1Job.dstLevel).toBe(2);
            // Must pick id 11 ('g'..'m') because it has 0 overlapping bytes in L2 whereas id 10 overlaps 500B
            expect(l1Job.inputsSrc.map((f) => f.id)).toEqual([11]);
            expect(l1Job.inputsDst).toEqual([]);
        });

        test('LevelIterator binary searches non-overlapping L1+ SSTables cleanly', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            const specs = [
                { id: 1, entries: [{ key: 'a', value: 1 }, { key: 'c', value: 3 }] },
                { id: 2, entries: [{ key: 'f', value: 6 }, { key: 'h', value: 8 }] },
                { id: 3, entries: [{ key: 'm', value: 13 }, { key: 'z', value: 26 }] }
            ];
            const levelFiles = [];
            for (const s of specs) {
                const p = path.join(dir, `${String(s.id).padStart(6, '0')}.sst`);
                const meta = await SSTableBuilder.build(s.entries, p);
                const sst = new SSTable(p, s.id, null, null, { level: 1, ...meta });
                await sst.open();
                levelFiles.push(sst);
            }

            try {
                expect(findFileForKey(levelFiles, 'a')?.id).toBe(1);
                expect(findFileForKey(levelFiles, 'd')).toBeNull(); // In gap between c and f
                expect(findFileForKey(levelFiles, 'g')?.id).toBe(2);
                expect(findFileForKey(levelFiles, 'zz')).toBeNull();

                expect(findOverlappingFiles(levelFiles, 'd', 'n').map((s) => s.id)).toEqual([2, 3]);
                expect(findOverlappingFiles(levelFiles, 'b', 'f').map((s) => s.id)).toEqual([1]);

                const collected = [];
                for await (const entry of LevelIterator.iterate(levelFiles, 'c', 'o')) {
                    collected.push(entry);
                }
                expect(collected).toEqual([
                    { key: 'c', value: 3 },
                    { key: 'f', value: 6 },
                    { key: 'h', value: 8 },
                    { key: 'm', value: 13 }
                ]);
            } finally {
                for (const sst of levelFiles) {
                    await sst.close();
                }
            }
        });
    });

    describe('LSMTree leveled compaction behavior', () => {
        test('compacts L0 -> L1 into sorted non-overlapping SSTables and cascades L1 -> L2 -> L3', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            const lsm = new LSMTree(dir, {
                maxLevels: 7,
                l0CompactionTrigger: 3,
                level1MaxBytes: 1500,
                levelSizeMultiplier: 3,
                targetFileSizeBytes: 600,
                compression: 'none'
            });
            await lsm.open();

            try {
                // Flush 6 L0 SSTables covering overlapping key ranges
                for (let round = 0; round < 6; round++) {
                    for (let k = 0; k < 20; k++) {
                        const key = `k_${String(k * 3 + (round % 3)).padStart(4, '0')}`;
                        await lsm.put(key, { round, k, pad: 'p'.repeat(80) });
                    }
                    await lsm.flushLocal();
                }

                // Drain background compaction and run explicit leveled compaction cascade
                await lsm.compact({ leveled: true });

                expect(lsm.getL0FileCount()).toBeLessThanOrEqual(3);
                const stats = lsm.getLevelStats();
                const deeperFiles = stats.slice(1).reduce((acc, s) => acc + s.fileCount, 0);
                expect(deeperFiles).toBeGreaterThan(1);

                // Every L1+ level must maintain strictly sorted, non-overlapping key ranges
                for (let lvl = 1; lvl < lsm.levels.length; lvl++) {
                    const files = lsm.levels[lvl];
                    for (let i = 1; i < files.length; i++) {
                        expect(files[i - 1].maxKey < files[i].minKey).toBe(true);
                    }
                }

                // Point lookup across multi-file L1+ must inspect at most 1 file per level
                const readSpies = [];
                for (const sst of lsm.sstables) {
                    const spy = jest.spyOn(sst, 'get');
                    readSpies.push({ sst, spy });
                }

                expect(await lsm.get('k_0000')).toMatchObject({ k: 0 });
                for (let lvl = 1; lvl < lsm.levels.length; lvl++) {
                    const hitsInLevel = readSpies
                        .filter((r) => r.sst.level === lvl)
                        .reduce((sum, r) => sum + r.spy.mock.calls.length, 0);
                    expect(hitsInLevel).toBeLessThanOrEqual(1);
                }
                for (const { spy } of readSpies) {
                    spy.mockRestore();
                }

                const scanned = [];
                for await (const entry of lsm.scan('k_0000', 'k_9999')) {
                    scanned.push(entry);
                }
                expect(scanned).toHaveLength(60);
            } finally {
                await lsm.close();
            }

            // Reopen and verify level metadata persisted durably in LSM_MANIFEST
            const lsmReopened = new LSMTree(dir, {
                maxLevels: 7,
                l0CompactionTrigger: 3,
                level1MaxBytes: 1500,
                levelSizeMultiplier: 3,
                targetFileSizeBytes: 600,
                compression: 'none'
            });
            await lsmReopened.open();
            try {
                expect(lsmReopened.getL0FileCount()).toBeLessThanOrEqual(3);
                expect(lsmReopened.sstables.some((s) => s.level >= 1)).toBe(true);
                expect(await lsmReopened.get('k_0000')).toMatchObject({ k: 0 });
                expect(await lsmReopened.get('k_0059')).toMatchObject({ k: 19 });
            } finally {
                await lsmReopened.close();
            }
        });

        test('preserves physical DEL and MVCC tombstones in non-bottommost levels so older levels never resurrect', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            // Part A: Physical DEL tombstones across levels
            const lsm = new LSMTree(dir, {
                maxLevels: 4,
                l0CompactionTrigger: 2,
                level1MaxBytes: 10 * 1024 * 1024,
                compression: 'none'
            });
            await lsm.open();

            try {
                // Seed SSTable directly at L2 containing 'victim' and 'survivor'
                const basePath = path.join(dir, '000001.sst');
                const metaBase = await SSTableBuilder.build(
                    [
                        { key: 'survivor', value: 'alive_v1' },
                        { key: 'victim', value: 'old_val_in_L2' }
                    ],
                    basePath,
                    { compression: 'none' }
                );
                const sstBase = new SSTable(basePath, 1, lsm.blobStore, lsm.blockCache, { level: 2, ...metaBase });
                await sstBase.open();
                await lsm.versionSet.recordAdd(1, null, { level: 2, ...metaBase });
                lsm.levels[2].push(sstBase);
                lsm._sortLevels();
                lsm._rebuildSstablesView();

                // Flush 3 L0 SSTables (>= trigger=2), one carrying a physical DEL for 'victim'
                await lsm.put('victim', 'temp_newer');
                await lsm.flushLocal();
                await lsm.delete('victim');
                await lsm.flushLocal();
                await lsm.put('other', 'hello');
                await lsm.flushLocal();

                // Drain L0 -> L1 leveled compaction (NOT bottommost because L2 has 'victim' in overlapping range!)
                await lsm.compact({ leveled: true });
                expect(lsm.getL0FileCount()).toBe(0);
                expect(lsm.levels[1].length).toBeGreaterThan(0);
                expect(lsm.levels[2].length).toBeGreaterThan(0);

                // 'victim' MUST remain deleted (tombstone preserved in L1!) even across reopen
                expect(await lsm.get('victim')).toBeNull();
                expect(await lsm.get('survivor')).toBe('alive_v1');
                expect(await lsm.get('other')).toBe('hello');
            } finally {
                await lsm.close();
            }

            const lsmAfterRestart = new LSMTree(dir, { maxLevels: 4, compression: 'none' });
            await lsmAfterRestart.open();
            try {
                expect(await lsmAfterRestart.get('victim')).toBeNull();
                expect(await lsmAfterRestart.get('survivor')).toBe('alive_v1');

                // Full bottommost compaction reclaims the tombstone cleanly
                await lsmAfterRestart.compact();
                expect(await lsmAfterRestart.get('victim')).toBeNull();
                expect(await lsmAfterRestart.get('survivor')).toBe('alive_v1');
            } finally {
                await lsmAfterRestart.close();
            }

            // Part B: MVCC tombstones preserved at non-bottommost level
            const mvccDir = await makeTempDir();
            tempDirs.push(mvccDir);
            const safeGcTs = 100;
            const mvccLsm = new LSMTree(mvccDir, {
                maxLevels: 4,
                l0CompactionTrigger: 2,
                getSafeGcTs: () => safeGcTs,
                compression: 'none'
            });
            await mvccLsm.open();

            try {
                const l2Path = path.join(mvccDir, '000001.sst');
                const kTs10 = encodeVersionedKey('row:public.t:1', 10);
                const kTs20 = encodeVersionedKey('row:public.t:1', 20);
                const l2Meta = await SSTableBuilder.build([{ key: kTs10, value: [1, 'old'] }], l2Path);
                const sstL2 = new SSTable(l2Path, 1, mvccLsm.blobStore, mvccLsm.blockCache, { level: 2, ...l2Meta });
                await sstL2.open();
                await mvccLsm.versionSet.recordAdd(1, null, { level: 2, ...l2Meta });
                mvccLsm.levels[2].push(sstL2);
                mvccLsm._sortLevels();
                mvccLsm._rebuildSstablesView();

                await mvccLsm.put(kTs20, MVCC_TOMBSTONE);
                await mvccLsm.flushLocal();
                await mvccLsm.put(encodeVersionedKey('row:public.t:2', 25), [2, 'live']);
                await mvccLsm.flushLocal();
                await mvccLsm.put(encodeVersionedKey('row:public.t:3', 30), [3, 'live']);
                await mvccLsm.flushLocal();

                // L0 -> L1 compaction sees L2 overlap; MVCC tombstone at ts=20 MUST stay even though 20 <= safeGcTs (100)
                await mvccLsm.compactLevel();
                expect(await mvccLsm.getVersionedWithMeta('row:public.t:1', Infinity)).toBeNull();
                expect(await mvccLsm.getVersionedWithMeta('row:public.t:1', 50)).toBeNull();
                expect((await mvccLsm.getVersionedWithMeta('row:public.t:2', Infinity)).value).toEqual([2, 'live']);
            } finally {
                await mvccLsm.close();
            }
        });

        test('performs zero-rewrite trivial move when L1 file has no overlapping range in L2', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            const lsm = new LSMTree(dir, {
                maxLevels: 4,
                l0CompactionTrigger: 4,
                level1MaxBytes: 100,
                levelSizeMultiplier: 10,
                compression: 'none'
            });
            await lsm.open();

            try {
                // Plant a single L1 SSTable (size > level1MaxBytes=100) and an overlapping older version
                // at L3 so L1->L2 is NOT bottommost, triggering trivial move without invoking worker.
                const p1 = path.join(dir, '000001.sst');
                const m1 = await SSTableBuilder.build(
                    [{ key: 'a_key', value: 'x'.repeat(200) }],
                    p1,
                    { compression: 'none' }
                );
                const s1 = new SSTable(p1, 1, lsm.blobStore, lsm.blockCache, { level: 1, ...m1 });
                await s1.open();
                await lsm.versionSet.recordAdd(1, null, { level: 1, ...m1 });
                lsm.levels[1].push(s1);

                const p2 = path.join(dir, '000002.sst');
                const m2 = await SSTableBuilder.build([{ key: 'a_key', value: 'older_in_L3' }], p2, { compression: 'none' });
                const s2 = new SSTable(p2, 2, lsm.blobStore, lsm.blockCache, { level: 3, ...m2 });
                await s2.open();
                await lsm.versionSet.recordAdd(2, null, { level: 3, ...m2 });
                lsm.levels[3].push(s2);
                lsm._sortLevels();
                lsm._rebuildSstablesView();

                const workerSpy = jest.spyOn(lsm, '_runCompactionWorker');
                const ran = await lsm.compactLevel();
                expect(ran).toBe(true);
                expect(workerSpy).not.toHaveBeenCalled();
                expect(lsm.levels[1]).toHaveLength(0);
                expect(lsm.levels[2].map((f) => f.id)).toEqual([1]);
                expect(lsm.versionSet.getFileLevel(1)).toBe(2);
                expect(await lsm.get('a_key')).toBe('x'.repeat(200));
            } finally {
                await lsm.close();
            }
        });

        test('cleans up leftover .sst.staged files on startup', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);
            await fs.writeFile(path.join(dir, 'compact_99_0.sst.staged'), 'stale crash artifact');

            const lsm = new LSMTree(dir);
            await lsm.open();
            try {
                const entries = await fs.readdir(dir);
                expect(entries.some((f) => f.endsWith('.sst.staged'))).toBe(false);
            } finally {
                await lsm.close();
            }
        });
    });
});
