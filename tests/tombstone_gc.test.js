import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import { TransactionManager } from '../execution-engine/TransactionManager.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../storage/lsm/mvccUtils.js';
import { parseTombstoneRetentionMs, DEFAULT_TOMBSTONE_RETENTION_MS } from '../utils/config.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-tombstone-gc-'));
}

async function collectRaw(lsm, startKey = null, endKey = null) {
    const out = [];
    for await (const entry of lsm.scanRaw(startKey, endKey)) {
        out.push(entry);
    }
    return out;
}

async function collectSstableEntries(sstable) {
    const out = [];
    for await (const entry of sstable.iterator()) {
        out.push(entry);
    }
    return out;
}

describe('Tombstone Garbage Collection in Compaction (#59)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    test('config parser and LSMTree validate tombstoneRetentionMs', () => {
        expect(DEFAULT_TOMBSTONE_RETENTION_MS).toBe(0);
        expect(parseTombstoneRetentionMs(undefined)).toBe(0);
        expect(parseTombstoneRetentionMs('')).toBe(0);
        expect(parseTombstoneRetentionMs('86400000')).toBe(86_400_000);
        expect(parseTombstoneRetentionMs(5000)).toBe(5000);
        expect(() => parseTombstoneRetentionMs('-1')).toThrow(/TOMBSTONE_RETENTION_MS/);
        expect(() => parseTombstoneRetentionMs('abc')).toThrow(/TOMBSTONE_RETENTION_MS/);

        expect(() => new LSMTree('/tmp/invalid-ret-neg', { tombstoneRetentionMs: -10 })).toThrow(RangeError);
        expect(() => new LSMTree('/tmp/invalid-ret-nan', { tombstoneRetentionMs: Number.NaN })).toThrow(RangeError);
    });

    test('bottommost compaction drops physical tombstones and removes empty SSTables when all keys are deleted', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const lsm = new LSMTree(dir);
        await lsm.open();
        try {
            await lsm.put('k1', 'v1');
            await lsm.put('k2', 'v2');
            await lsm.flushLocal();

            await lsm.delete('k1');
            await lsm.flushLocal();

            // Major compaction is bottommost: drops k1 tombstone, keeps k2
            await lsm.compact();

            expect(await lsm.get('k1')).toBeNull();
            expect(await lsm.get('k2')).toBe('v2');
            expect(lsm.sstables).toHaveLength(1);
            expect(await collectRaw(lsm)).toEqual([{ key: 'k2', value: 'v2' }]);

            const statsAfterFirst = lsm.getTombstoneGcStats();
            expect(statsAfterFirst.tombstonesDroppedTotal).toBe(1);
            expect(statsAfterFirst.lastCompactionTombstonesDropped).toBe(1);
            expect(statsAfterFirst.lastCompactionTombstonesPreserved).toBe(0);

            // Delete remaining key and force major compaction -> empty SSTable unlinked
            await lsm.delete('k2');
            await lsm.flushLocal();
            await lsm.compact();

            expect(await lsm.get('k2')).toBeNull();
            expect(lsm.sstables).toHaveLength(0);
            expect(await collectRaw(lsm)).toEqual([]);
            expect(lsm.getTombstoneGcStats().tombstonesDroppedTotal).toBe(2);
        } finally {
            await lsm.close();
        }

        // Reopen after empty compaction to ensure manifest state stays consistent
        const reopened = new LSMTree(dir);
        await reopened.open();
        try {
            expect(reopened.sstables).toHaveLength(0);
            expect(await reopened.get('k1')).toBeNull();
            expect(await reopened.get('k2')).toBeNull();
        } finally {
            await reopened.close();
        }
    });

    test('non-bottommost leveled compaction preserves tombstones so deeper L2 values never resurrect', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const lsm = new LSMTree(dir, {
            maxLevels: 3,
            l0CompactionTrigger: 1,
            level1MaxBytes: 50_000,
            levelSizeMultiplier: 10,
            targetFileSizeBytes: 64 * 1024
        });
        await lsm.open();
        try {
            // Seed old key directly into L2
            await lsm.put('row_a', 'old_val_in_l2');
            await lsm.put('row_b', 'stay_alive');
            await lsm.flushLocal();
            const l2Id = lsm.levels[0][0].id;
            const l2Sst = lsm.levels[0][0];
            await lsm.versionSet.recordCompaction([l2Id], [l2Id], [], [], [{
                id: l2Id,
                level: 2,
                fileSize: l2Sst.fileSize,
                minKey: l2Sst.minKey,
                maxKey: l2Sst.maxKey
            }]);
            lsm.levels[0] = [];
            l2Sst.level = 2;
            lsm.levels[2].push(l2Sst);
            lsm._rebuildSstablesView();

            // Write tombstone for row_a in L0 and a second overlapping L0 file so L0 -> L1 runs (non-bottommost because L2 exists)
            await lsm.delete('row_a');
            await lsm.flushLocal();
            await lsm.put('row_c', 'live_c');
            await lsm.flushLocal();

            await lsm.compact({ leveled: true });
            expect(lsm.levels[1]).toHaveLength(1);
            expect(lsm.levels[2]).toHaveLength(1);
            expect(await lsm.get('row_a')).toBeNull();
            expect(await lsm.get('row_b')).toBe('stay_alive');
            expect(await lsm.get('row_c')).toBe('live_c');

            const l1Entries = await collectSstableEntries(lsm.levels[1][0]);
            expect(l1Entries.find((e) => e.key === 'row_a')?.value).toEqual({ _type: 'DEL' });

            const midStats = lsm.getTombstoneGcStats();
            expect(midStats.tombstonesDroppedTotal).toBe(0);
            expect(midStats.tombstonesPreservedTotal).toBe(1);
        } finally {
            await lsm.close();
        }

        // Reopen with tight L1 budget so L1 -> L2 runs (bottommost) and reclaims row_a's tombstone
        const reopened = new LSMTree(dir, {
            maxLevels: 3,
            l0CompactionTrigger: 1,
            level1MaxBytes: 1,
            levelSizeMultiplier: 10,
            targetFileSizeBytes: 64 * 1024
        });
        await reopened.open();
        try {
            expect(await reopened.get('row_a')).toBeNull();
            await reopened.compact({ leveled: true });
            expect(reopened.levels[1]).toHaveLength(0);
            expect(reopened.levels[2]).toHaveLength(1);
            expect(await reopened.get('row_a')).toBeNull();
            expect(await reopened.get('row_b')).toBe('stay_alive');
            expect(await reopened.get('row_c')).toBe('live_c');

            const l2Entries = await collectSstableEntries(reopened.levels[2][0]);
            expect(l2Entries.find((e) => e.key === 'row_a')).toBeUndefined();
            expect(reopened.getTombstoneGcStats().tombstonesDroppedTotal).toBe(1);
        } finally {
            await reopened.close();
        }
    });

    test('tombstoneRetentionMs retains young tombstones and drops only expired tombstones', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        let nowMs = 1_000_000;
        const retentionMs = 60_000;
        const lsm = new LSMTree(dir, {
            tombstoneRetentionMs: retentionMs,
            nowFn: () => nowMs
        });
        await lsm.open();

        try {
            await lsm.put('old_key', 'v_old');
            await lsm.put('young_key', 'v_young');
            await lsm.put('live_key', 'v_live');
            await lsm.flushLocal();

            // Delete old_key at t = 1_000_000
            await lsm.delete('old_key');
            await lsm.flushLocal();

            // Advance 30s (still within 60s retention) and compact
            nowMs += 30_000;
            await lsm.compact();

            expect(lsm.sstables).toHaveLength(1);
            const sstAt30s = await collectSstableEntries(lsm.sstables[0]);
            const oldEntryAt30s = sstAt30s.find((e) => e.key === 'old_key');
            expect(oldEntryAt30s).toBeDefined();
            expect(oldEntryAt30s.value._type).toBe('DEL');
            expect(oldEntryAt30s.value.deletedAt).toBe(1_000_000);
            expect(lsm.getTombstoneGcStats().tombstonesDroppedTotal).toBe(0);
            expect(lsm.getTombstoneGcStats().tombstonesPreservedTotal).toBe(1);

            // Delete young_key at t = 1_045_000
            nowMs = 1_045_000;
            await lsm.delete('young_key');
            await lsm.flushLocal();

            // Advance to t = 1_065_000: old_key age = 65s (expired!), young_key age = 20s (preserved!)
            nowMs = 1_065_000;
            await lsm.compact();

            const sstAt65s = await collectSstableEntries(lsm.sstables[0]);
            expect(sstAt65s.find((e) => e.key === 'old_key')).toBeUndefined();
            const youngAt65s = sstAt65s.find((e) => e.key === 'young_key');
            expect(youngAt65s).toBeDefined();
            expect(youngAt65s.value._type).toBe('DEL');
            expect(youngAt65s.value.deletedAt).toBe(1_045_000);
            expect(sstAt65s.find((e) => e.key === 'live_key')?.value).toBe('v_live');

            const statsAt65s = lsm.getTombstoneGcStats();
            expect(statsAt65s.lastCompactionTombstonesDropped).toBe(1);
            expect(statsAt65s.lastCompactionTombstonesPreserved).toBe(1);

            // Advance to t = 1_110_000: young_key expires cleanly on next single-SSTable compaction
            nowMs = 1_110_000;
            await lsm.compact();

            const rawFinal = await collectRaw(lsm);
            expect(rawFinal).toEqual([{ key: 'live_key', value: 'v_live' }]);
            const sstFinal = await collectSstableEntries(lsm.sstables[0]);
            expect(sstFinal).toEqual([{ key: 'live_key', value: 'v_live' }]);
            expect(lsm.getTombstoneGcStats().tombstonesDroppedTotal).toBe(2);
        } finally {
            await lsm.close();
        }
    });

    test('un-timestamped legacy tombstones infer age from SSTable mtime and do not reset clock across compactions', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const initialSstPath = path.join(dir, '000001.sst');
        const createdAt = 2_000_000;
        await SSTableBuilder.build(
            [
                { key: 'a_live', value: 'keep' },
                { key: 'b_legacy_del', value: { _type: 'DEL' } }
            ],
            initialSstPath
        );
        // Backdate SSTable mtime deterministically via utimes
        const mtimeSec = createdAt / 1000;
        await fs.utimes(initialSstPath, mtimeSec, mtimeSec);

        let nowMs = createdAt + 10_000; // 10s old -> under 30s retention
        const lsm = new LSMTree(dir, {
            tombstoneRetentionMs: 30_000,
            nowFn: () => nowMs
        });
        await lsm.open();

        try {
            // First compaction: retained, and deletedAt pinned to original SSTable mtimeMs
            await lsm.compact();
            expect(lsm.sstables).toHaveLength(1);
            const sstAfterFirst = await collectSstableEntries(lsm.sstables[0]);
            const preserved = sstAfterFirst.find((e) => e.key === 'b_legacy_del');
            expect(preserved).toBeDefined();
            expect(preserved.value._type).toBe('DEL');
            expect(Math.abs(preserved.value.deletedAt - createdAt)).toBeLessThan(1000);
            expect(lsm.getTombstoneGcStats().tombstonesPreservedTotal).toBe(1);

            // Second compaction after advancing past original mtime + 30s -> must drop even though new SSTable mtime is newer
            nowMs = createdAt + 35_000;
            await lsm.compact();
            const sstAfterSecond = await collectSstableEntries(lsm.sstables[0]);
            expect(sstAfterSecond).toEqual([{ key: 'a_live', value: 'keep' }]);
            expect(lsm.getTombstoneGcStats().tombstonesDroppedTotal).toBe(1);
        } finally {
            await lsm.close();
        }
    });

    test('MVCC snapshot GC and tombstoneRetentionMs combine safely for versioned tombstones', async () => {
        const dir = await makeTempDir();
        tempDirs.push(dir);

        const txManager = new TransactionManager(dir);
        await txManager.open();

        let nowMs = 5_000_000;
        const lsm = new LSMTree(dir, {
            getSafeGcTs: () => txManager.getSafeGcTs(),
            tombstoneRetentionMs: 10_000,
            nowFn: () => nowMs
        });
        await lsm.open();

        try {
            const ts1 = await txManager.allocateCommitTs();
            await lsm.batch([{ type: 'put', key: encodeVersionedKey('k1', ts1), value: 'v1' }]);
            txManager.publishCommitTs(ts1);
            await lsm.flushLocal();

            // Snap1 pins ts1 so active snapshot must continue seeing v1
            const snap1 = txManager.acquireSnapshot();
            expect(snap1.readTs).toBe(ts1);

            const ts2 = await txManager.allocateCommitTs();
            await lsm.batch([{ type: 'put', key: encodeVersionedKey('k1', ts2), value: MVCC_TOMBSTONE }]);
            txManager.publishCommitTs(ts2);
            await lsm.flushLocal();

            // Even after retention expires, active snap1 keeps k1@ts1 AND k1@ts2 tombstone
            nowMs += 20_000;
            await lsm.compact();
            expect(await lsm.getVersioned('k1', snap1.readTs)).toBe('v1');
            expect(await lsm.getVersioned('k1', ts2)).toBeNull();
            expect(await collectRaw(lsm)).toHaveLength(2);

            // Release snap1 -> write k2 tombstone at t = nowMs so it is younger than retention
            txManager.releaseSnapshot(snap1);

            const ts3 = await txManager.allocateCommitTs();
            await lsm.batch([
                { type: 'put', key: encodeVersionedKey('k2', ts3), value: MVCC_TOMBSTONE }
            ]);
            txManager.publishCommitTs(ts3);
            await lsm.flushLocal();

            // Compact at t = nowMs:
            // - k1's tombstone is 20s old (>= 10s retention) & below safeGcTs -> DROPPED along with k1@ts1
            // - k2's tombstone is 0s old (< 10s retention) & below safeGcTs -> PRESERVED until retention expires
            await lsm.compact();
            const rawMid = await collectRaw(lsm);
            expect(rawMid).toHaveLength(1);
            expect(rawMid[0].value._mvccDel).toBe(true);
            expect(rawMid[0].value.deletedAt).toBe(nowMs);
            expect(lsm.getTombstoneGcStats().lastCompactionTombstonesDropped).toBe(1);
            expect(lsm.getTombstoneGcStats().lastCompactionTombstonesPreserved).toBe(1);

            // Advance past retention and compact again -> k2's tombstone dropped too
            nowMs += 15_000;
            await lsm.compact();
            expect(await collectRaw(lsm)).toEqual([]);
            expect(lsm.sstables).toHaveLength(0);
            expect(lsm.getTombstoneGcStats().tombstonesDroppedTotal).toBe(2);
        } finally {
            await lsm.close();
            txManager.close();
        }
    });
});
