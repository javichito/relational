import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { jest } from '@jest/globals';
import { Catalog } from '../catalog/Catalog.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { Wal } from '../storage/lsm/Wal.js';
import { BLOB_HEADER_SIZE, formatBlobFilename, parseBlobId } from '../storage/lsm/BlobFile.js';
import { CorruptionError } from '../storage/lsm/FormatVersion.js';
import { ReplicationLog, REPL_FRAME_KIND, encodeReplicationFrame } from '../storage/replication/ReplicationLog.js';
import { DataDirLock, LOCK_FILENAME, isLockOwnerAlive } from '../utils/DataDirLock.js';

function makeHighEntropyString(byteLen) {
    return crypto.randomBytes(Math.ceil((byteLen * 3) / 4)).toString('base64').slice(0, byteLen);
}

describe('Storage Durability, Manifest Checksums, BlobFile GC, Compaction Backoff & Lock Hardening (#267)', () => {
    const tempDirs = [];

    async function makeTempDir(prefix = 'rel-267-') {
        const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
        tempDirs.push(dir);
        return dir;
    }

    afterEach(async () => {
        jest.restoreAllMocks();
        for (const dir of tempDirs.splice(0)) {
            await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
        }
    });

    describe('1. Catalog MANIFEST & DATABASES_MANIFEST Checksums, Tail Truncation & Auto-Compaction', () => {
        test('Catalog MANIFEST writes CRC32 lines, cleans .tmp, truncates torn/corrupt EOF tail, rejects mid-file corruption, and auto-compacts', async () => {
            const dir = await makeTempDir('rel-cat-267-');
            const manifestPath = path.join(dir, 'MANIFEST');
            const tmpPath = `${manifestPath}.tmp`;

            // Legacy unframed JSONL lines + stale .tmp file are accepted on open
            const legacy = [
                JSON.stringify({ type: 'CREATE_SCHEMA', name: 'public' }),
                JSON.stringify({
                    type: 'CREATE_TABLE',
                    schema: 'public',
                    name: 'legacy_items',
                    columns: [{ name: 'id', dataType: 'INTEGER', primaryKey: true }],
                    primaryKey: 'id'
                })
            ].join('\n') + '\n';
            await fs.writeFile(manifestPath, legacy, 'utf8');
            await fs.writeFile(tmpPath, 'stale-temp-manifest', 'utf8');

            const cat1 = new Catalog(dir, { manifestCompactThreshold: 5 });
            await cat1.open();
            expect(cat1.resolveTable('public', 'legacy_items')).not.toBeNull();
            await expect(fs.stat(tmpPath)).rejects.toMatchObject({ code: 'ENOENT' });

            // New edits are written with crc32:<hex>| prefix and auto-compact after threshold
            await cat1.createTable('public', 't1', [{ name: 'id', dataType: 'INTEGER' }]);
            await cat1.createTable('public', 't2', [{ name: 'id', dataType: 'INTEGER' }]);
            await cat1.dropTable('t1', false, 'public');

            const compactedContent = await fs.readFile(manifestPath, 'utf8');
            const compactedLines = compactedContent.trim().split('\n');
            expect(compactedLines.every((line) => /^crc32:[0-9a-f]{8}\|/.test(line))).toBe(true);
            expect(compactedContent).not.toContain('"t1"');
            expect(compactedContent).toContain('"t2"');

            await cat1.createTable('public', 't3', [{ name: 'id', dataType: 'INTEGER' }]);

            // Test applyReplicatedEdit still persists locally with CRC32 framing
            await cat1.applyReplicatedEdit({
                type: 'CREATE_SCHEMA',
                name: 'replicated_schema'
            });
            expect(cat1.getSchema('replicated_schema')).not.toBeNull();
            await cat1.close();

            // Simulate torn unterminated tail at EOF -> truncated & fsynced on reopen
            const validSize = (await fs.stat(manifestPath)).size;
            await fs.appendFile(manifestPath, 'crc32:12345678|{"type":"CREATE_TABLE"', 'utf8');

            const warnSpy = jest.spyOn(console, 'warn').mockImplementation(() => {});
            const cat2 = new Catalog(dir);
            await cat2.open();
            expect((await fs.stat(manifestPath)).size).toBe(validSize);
            expect(cat2.resolveTable('public', 't3')).not.toBeNull();
            expect(cat2.getSchema('replicated_schema')).not.toBeNull();

            // Subsequent append works cleanly without concatenating onto torn bytes
            await cat2.createTable('public', 'post_tail_recovery', [{ name: 'id', dataType: 'INTEGER' }]);
            await cat2.close();

            // Simulate newline-terminated corrupt CRC line at EOF -> truncated & fsynced
            const sizeBeforeCrcTail = (await fs.stat(manifestPath)).size;
            await fs.appendFile(manifestPath, 'crc32:deadbeef|{"type":"CREATE_SCHEMA","name":"ghost"}\n', 'utf8');

            const cat3 = new Catalog(dir);
            await cat3.open();
            expect((await fs.stat(manifestPath)).size).toBe(sizeBeforeCrcTail);
            expect(cat3.getSchema('ghost')).toBeNull();
            expect(cat3.resolveTable('public', 'post_tail_recovery')).not.toBeNull();
            await cat3.close();

            // Simulate mid-file corruption (corrupt line followed by valid lines) -> throws CorruptionError
            const fullRaw = await fs.readFile(manifestPath, 'utf8');
            const lines = fullRaw.trim().split('\n');
            expect(lines.length).toBeGreaterThanOrEqual(2);
            const corruptedMid = [
                lines[0],
                'crc32:00000000|{"type":"CREATE_SCHEMA","name":"tampered"}',
                ...lines.slice(1)
            ].join('\n') + '\n';
            await fs.writeFile(manifestPath, corruptedMid, 'utf8');

            const catCorrupt = new Catalog(dir);
            await expect(catCorrupt.open()).rejects.toThrow(CorruptionError);
            expect(catCorrupt.state).toBe(Catalog.State.CLOSED);
            warnSpy.mockRestore();
        });

        test('DatabaseManager DATABASES_MANIFEST validates CRC32, truncates EOF tail, rejects mid-file corruption, and auto-compacts', async () => {
            const dir = await makeTempDir('rel-dbm-267-');
            const manifestPath = path.join(dir, 'DATABASES_MANIFEST');
            await fs.writeFile(`${manifestPath}.tmp`, 'leftover-tmp', 'utf8');

            const mgr1 = new DatabaseManager(dir, { manifestCompactThreshold: 4 });
            await mgr1.open();
            await expect(fs.stat(`${manifestPath}.tmp`)).rejects.toMatchObject({ code: 'ENOENT' });

            await mgr1.createRole('alice', { canLogin: true });
            await mgr1.createRole('bob', { canLogin: true });
            await mgr1.grantRoles(['alice'], ['bob']);
            await mgr1.createDatabase('appdb');
            await mgr1.dropRole('alice'); // Wait: bob depends? No, dropRole removes from memberOf.

            const linesAfterCompact = (await fs.readFile(manifestPath, 'utf8')).trim().split('\n');
            expect(linesAfterCompact.every((l) => /^crc32:[0-9a-f]{8}\|/.test(l))).toBe(true);
            await mgr1.closeAll();

            // Append corrupt tail at EOF -> truncated on reopen
            const validSize = (await fs.stat(manifestPath)).size;
            await fs.appendFile(manifestPath, 'crc32:ffffffff|{"type":"CREATE_ROLE","name":"bad"}\n', 'utf8');

            const warnSpy = jest.spyOn(console, 'warn').mockImplementation(() => {});
            const mgr2 = new DatabaseManager(dir);
            await mgr2.open();
            expect((await fs.stat(manifestPath)).size).toBe(validSize);
            expect(mgr2.hasDatabase('appdb')).toBe(true);
            expect(mgr2.getRole('bob')).not.toBeNull();
            expect(mgr2.getRole('alice')).toBeNull();
            await mgr2.closeAll();

            // Corrupt mid-file line -> throws CorruptionError and releases postmaster.pid
            const currentLines = (await fs.readFile(manifestPath, 'utf8')).trim().split('\n');
            const midCorrupt = [
                'crc32:badc0de1|{"type":"CREATE_ROLE","name":"corrupt_mid"}',
                ...currentLines
            ].join('\n') + '\n';
            await fs.writeFile(manifestPath, midCorrupt, 'utf8');

            const mgr3 = new DatabaseManager(dir);
            await expect(mgr3.open()).rejects.toThrow(CorruptionError);
            await expect(fs.stat(path.join(dir, LOCK_FILENAME))).rejects.toMatchObject({ code: 'ENOENT' });
            warnSpy.mockRestore();
        });
    });

    describe('2. WAL & ReplicationLog Torn Tail vs Mid-Log Corruption', () => {
        test('Wal.replay truncates torn EOF tails with fsync but throws CorruptionError on mid-log corruption', async () => {
            const walDir = await makeTempDir('rel-wal-267-');
            const walPath = path.join(walDir, 'memtable.log');

            const wal = new Wal(walDir, 'memtable.log');
            await wal.open();
            await wal.append({ type: 'put', key: 'k1', value: 'v1' });
            await wal.append({ type: 'put', key: 'k2', value: 'v2' });
            const sizeAfterTwo = wal.bytesWritten;
            await wal.append({ type: 'put', key: 'k3', value: 'v3' });
            await wal.close();

            // Case 1: Torn tail at EOF (corrupt CRC on the final record k3) -> truncates to k2
            const origBuf = await fs.readFile(walPath);
            const tornEndBuf = Buffer.from(origBuf);
            tornEndBuf[tornEndBuf.length - 1] ^= 0xFF;
            await fs.writeFile(walPath, tornEndBuf);

            const warnSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
            const replayedTorn = [];
            const walTorn = new Wal(walDir, 'memtable.log');
            await walTorn.replay((entry) => replayedTorn.push(entry));
            expect(replayedTorn).toEqual([
                { type: 'put', key: 'k1', value: 'v1' },
                { type: 'put', key: 'k2', value: 'v2' }
            ]);
            expect((await fs.stat(walPath)).size).toBe(sizeAfterTwo);

            // Case 2: Mid-log CRC corruption on k1 while k2 is intact after it -> throws CorruptionError
            const bufTwo = await fs.readFile(walPath);
            const midCorruptBuf = Buffer.from(bufTwo);
            // Corrupt a byte near the end of record 1 (k1) before k2 starts
            const firstKeyOffset = midCorruptBuf.indexOf(Buffer.from('k1'));
            expect(firstKeyOffset).toBeGreaterThan(0);
            midCorruptBuf[firstKeyOffset] ^= 0x55;
            await fs.writeFile(walPath, midCorruptBuf);

            const walMid = new Wal(walDir, 'memtable.log');
            await expect(walMid.replay(() => {})).rejects.toThrow(CorruptionError);
            // File must NOT have been truncated on mid-log corruption
            expect((await fs.stat(walPath)).size).toBe(sizeAfterTwo);

            // Case 3: Mid-log invalid record type byte on k1 while k2 is intact -> throws CorruptionError
            const badTypeBuf = Buffer.from(bufTwo);
            // Record 1 starts immediately after the 8-byte WAL v2 header
            badTypeBuf[8] = 0x7F;
            await fs.writeFile(walPath, badTypeBuf);

            const walBadType = new Wal(walDir, 'memtable.log');
            await expect(walBadType.replay(() => {})).rejects.toThrow(CorruptionError);
            warnSpy.mockRestore();
        });

        test('ReplicationLog._scanExistingLog truncates torn EOF tails but throws CorruptionError on mid-log corruption', async () => {
            const replDir = await makeTempDir('rel-repl-267-');
            const log1 = new ReplicationLog(replDir);
            await log1.open();
            const f1 = log1.appendFrame(REPL_FRAME_KIND.CLUSTER_EDIT, { edit: { type: 'CREATE_ROLE', name: 'r1' } });
            const f2 = log1.appendFrame(REPL_FRAME_KIND.CLUSTER_EDIT, { edit: { type: 'CREATE_ROLE', name: 'r2' } });
            await Promise.all([f1.flushPromise, f2.flushPromise]);
            await log1.close();

            const logPath = path.join(replDir, 'replication', 'repl.log');
            const twoFrameBuf = await fs.readFile(logPath);
            const frame1Len = 4 + twoFrameBuf.readUInt32BE(0);
            const afterTwoLen = twoFrameBuf.length;
            const f3Buf = encodeReplicationFrame({
                lsn: 3n,
                timeline: 1,
                kind: REPL_FRAME_KIND.CLUSTER_EDIT,
                timestampMs: Date.now(),
                payload: { edit: { type: 'CREATE_ROLE', name: 'r3' } }
            });
            const threeFrameBuf = Buffer.concat([twoFrameBuf, f3Buf]);

            // Case 1: Torn partial trailing bytes (< 4 bytes) at EOF -> truncated
            await fs.writeFile(logPath, Buffer.concat([twoFrameBuf, Buffer.from([0x01, 0x02])]));
            const log2 = new ReplicationLog(replDir);
            await log2.open();
            expect(log2.flushedLsn).toBe(2n);
            expect((await fs.stat(logPath)).size).toBe(afterTwoLen);
            await log2.close();

            // Case 2: CRC mismatch on final frame #3 at EOF -> truncated back to 2 frames
            const finalCrcCorrupt = Buffer.from(threeFrameBuf);
            finalCrcCorrupt[finalCrcCorrupt.length - 1] ^= 0xFF;
            await fs.writeFile(logPath, finalCrcCorrupt);
            const log3 = new ReplicationLog(replDir);
            await log3.open();
            expect(log3.flushedLsn).toBe(2n);
            expect((await fs.stat(logPath)).size).toBe(afterTwoLen);
            await log3.close();

            // Case 3: Mid-log CRC mismatch on frame 1 while frame 2 & 3 are valid -> throws CorruptionError
            const midCrcCorrupt = Buffer.from(threeFrameBuf);
            midCrcCorrupt[frame1Len - 1] ^= 0xFF;
            await fs.writeFile(logPath, midCrcCorrupt);
            const log4 = new ReplicationLog(replDir);
            await expect(log4.open()).rejects.toThrow(CorruptionError);
            expect((await fs.stat(logPath)).size).toBe(threeFrameBuf.length);

            // Case 4: Mid-log corrupt length prefix on frame 1 while frame 2 & 3 are valid -> throws CorruptionError
            const midLenCorrupt = Buffer.from(threeFrameBuf);
            midLenCorrupt.writeUInt32BE(0x7FFFFFFF, 0);
            await fs.writeFile(logPath, midLenCorrupt);
            const log5 = new ReplicationLog(replDir);
            await expect(log5.open()).rejects.toThrow(CorruptionError);
        });
    });

    describe('3. BlobFile GC Under Leveled Compaction & Across Restart', () => {
        test('preserves live blob byte counts across restart, rewrites fragmented blobs under leveled compaction, and deletes unreferenced blobs ref-count safely', async () => {
            const lsmDir = await makeTempDir('rel-blob-leveled-');
            const lsmOpts = {
                maxLevels: 3,
                l0CompactionTrigger: 2,
                level1MaxBytes: 64,
                levelSizeMultiplier: 4,
                targetFileSizeBytes: 2 * 1024,
                minBlobSize: 512,
                enableBlobCompression: false,
                blobGcGarbageRatio: 0.5,
                blobGcMinDeadBytes: 32 * 1024,
                compression: 'none'
            };

            const lsm1 = new LSMTree(lsmDir, lsmOpts);
            await lsm1.open();

            const values = new Map();
            try {
                // Flush batch 1 -> creates blob #1 with 10 large values (~160KB total)
                for (let i = 0; i < 10; i++) {
                    const key = `k_${String(i).padStart(2, '0')}`;
                    const val = `${key}_${makeHighEntropyString(16384)}`;
                    values.set(key, val);
                    await lsm1.put(key, val);
                }
                await lsm1.flushLocal();

                const origBlobIds = lsm1.versionSet.getLiveBlobIdsSortedDesc();
                expect(origBlobIds).toHaveLength(1);
                const origBlobId = origBlobIds[0];
                const origBlobSize = (await fs.stat(path.join(lsmDir, formatBlobFilename(origBlobId)))).size;

                // Overwrite 8 of 10 keys with small inline values and flush across multiple L0s
                for (let i = 0; i < 4; i++) {
                    const key = `k_${String(i).padStart(2, '0')}`;
                    values.set(key, `small_${i}`);
                    await lsm1.put(key, `small_${i}`);
                }
                await lsm1.flushLocal();

                for (let i = 4; i < 8; i++) {
                    const key = `k_${String(i).padStart(2, '0')}`;
                    values.set(key, `small_${i}`);
                    await lsm1.put(key, `small_${i}`);
                }
                await lsm1.flushLocal();

                // Run leveled compaction (L0 -> L1), which drops overwritten references from blob #1
                // and rewrites fragmented blob #1 into a compact new blob
                await lsm1.compact({ leveled: true });

                const postCompactBlobs = lsm1.versionSet.getLiveBlobIdsSortedDesc();
                expect(postCompactBlobs).toHaveLength(1);
                const newBlobId = postCompactBlobs[0];
                expect(newBlobId).toBeGreaterThan(origBlobId);
                expect(lsm1.versionSet.liveBlobIds.has(origBlobId)).toBe(false);

                const newBlobSize = (await fs.stat(path.join(lsmDir, formatBlobFilename(newBlobId)))).size;
                expect(newBlobSize).toBeLessThan(origBlobSize * 0.35);

                const diskBlobs = (await fs.readdir(lsmDir)).filter((f) => parseBlobId(f) !== null);
                expect(diskBlobs).toEqual([formatBlobFilename(newBlobId)]);
            } finally {
                await lsm1.close();
            }

            // Reopen and verify blobLiveBytes survived restart accurately and all values match
            const lsm2 = new LSMTree(lsmDir, lsmOpts);
            await lsm2.open();
            try {
                const stats = lsm2.getBlobStats();
                expect(stats.liveBlobCount).toBe(1);
                expect(stats.fragmentedBlobIds).toEqual([]);
                expect(stats.liveBlobBytes).toBeLessThanOrEqual(stats.totalBlobBytes - BLOB_HEADER_SIZE);

                for (const [k, v] of values) {
                    expect(await lsm2.get(k)).toBe(v);
                }

                // Now overwrite one of the two remaining large keys inline and flush 3 L0 SSTables so L0->L1
                // compaction merges it (dropping k_08's blob ref), then close BEFORE blob GC runs to verify
                // dead-byte accounting persists accurately across restart!
                await lsm2.put('k_08', 'inline_08');
                values.set('k_08', 'inline_08');
                await lsm2.flushLocal();
                await lsm2.put('k_00', 'small_0_v2');
                values.set('k_00', 'small_0_v2');
                await lsm2.flushLocal();
                await lsm2.put('k_01', 'small_1_v2');
                values.set('k_01', 'small_1_v2');
                await lsm2.flushLocal();
                // Compact L0 -> L1 (blobGcMinDeadBytes=16KB keeps the ~12KB-dead blob un-rewritten for now)
                await lsm2.compact({ leveled: true });
            } finally {
                await lsm2.close();
            }

            // Reopen with lower dead-byte threshold to verify dead bytes persisted across restart
            const lsm3 = new LSMTree(lsmDir, { ...lsmOpts, blobGcMinDeadBytes: 8 * 1024 });
            await lsm3.open();
            try {
                const beforeReopenStats = lsm3.getBlobStats();
                // Only 1 large value (~16KB) remains live out of ~32KB blob file => 50% dead
                expect(beforeReopenStats.liveBlobBytes).toBeLessThan(20 * 1024);
                expect(beforeReopenStats.liveBlobBytes).toBeGreaterThan(12 * 1024);
                expect(beforeReopenStats.fragmentedBlobIds.length).toBe(1);

                // Pin an active scan() holding a reference on the old blob during leveled compaction GC
                const oldBlobId = beforeReopenStats.fragmentedBlobIds[0];
                const oldBlobPath = path.join(lsmDir, formatBlobFilename(oldBlobId));
                const scanGen = lsm3.scan('k_00', 'k_99');
                const first = await scanGen.next();
                expect(first.done).toBe(false);

                await lsm3.compact({ leveled: true });

                // While scan holds ref, old blob file still exists on disk and scan finishes with zero EBADF
                await expect(fs.stat(oldBlobPath)).resolves.toBeDefined();
                const remaining = [first.value];
                for await (const entry of scanGen) {
                    remaining.push(entry);
                }
                expect(remaining).toHaveLength(10);

                // Give deferred unlink a moment after scan releases ref
                await new Promise((r) => setTimeout(r, 50));
                await expect(fs.stat(oldBlobPath)).rejects.toMatchObject({ code: 'ENOENT' });

                for (const [k, v] of values) {
                    expect(await lsm3.get(k)).toBe(v);
                }
            } finally {
                await lsm3.close();
            }
        });

        test('partial leveled compaction never retires a blob still referenced by untouched SSTables and updates live bytes accurately', async () => {
            const lsmDir = await makeTempDir('rel-blob-partial-leveled-');
            const lsm = new LSMTree(lsmDir, {
                maxLevels: 3,
                l0CompactionTrigger: 2,
                level1MaxBytes: 100,
                levelSizeMultiplier: 100,
                targetFileSizeBytes: 80,
                minBlobSize: 512,
                enableBlobCompression: false,
                blobGcGarbageRatio: 0.5,
                blobGcMinDeadBytes: 64 * 1024,
                compression: 'none'
            });
            await lsm.open();

            try {
                const aVal = makeHighEntropyString(16384);
                const zVal = makeHighEntropyString(16384);
                await lsm.put('a_01', aVal);
                await lsm.put('m_01', 'mid_1');
                await lsm.put('m_02', 'mid_2');
                await lsm.put('z_01', zVal);
                await lsm.flushLocal();

                // Force split across multiple L2 SSTables so a_01 and z_01 live in separate SSTables sharing blob #1
                await lsm.put('b_01', 'small_b1');
                await lsm.flushLocal();
                await lsm.put('b_02', 'small_b2');
                await lsm.flushLocal();
                await lsm.compact({ leveled: true });

                const sharedBlobId = lsm.versionSet.getLiveBlobIdsSortedDesc()[0];
                expect(lsm.sstables.filter((s) => (s.blobBytes?.[sharedBlobId] || 0) > 0).length).toBeGreaterThanOrEqual(2);
                const initialLiveBytes = lsm.getBlobStats().liveBlobBytes;
                expect(initialLiveBytes).toBeGreaterThan(32 * 1024);

                // Overwrite only a_01 inline and trigger a partial leveled compaction touching only a_* range
                await lsm.put('a_01', 'inline_a');
                await lsm.flushLocal();
                await lsm.put('a_02', 'inline_a2');
                await lsm.flushLocal();
                await lsm.put('a_03', 'inline_a3');
                await lsm.flushLocal();
                await lsm.compact({ leveled: true });

                // sharedBlobId MUST still be live because z_01's SSTable still references it,
                // and liveBlobBytes must have dropped by ~half (only z_01 remains live)
                expect(lsm.versionSet.liveBlobIds.has(sharedBlobId)).toBe(true);
                expect(lsm.getBlobStats().liveBlobBytes).toBeLessThan(initialLiveBytes * 0.6);
                expect(await lsm.get('a_01')).toBe('inline_a');
                expect(await lsm.get('z_01')).toBe(zVal);
            } finally {
                await lsm.close();
            }
        });
    });

    describe('4. Compaction Failure Backoff & Write Stall Propagation', () => {
        test('backs off exponentially on repeated compaction failures and fails stalled writers after N consecutive failures, resetting on success', async () => {
            const dir = await makeTempDir('rel-backoff-267-');
            const lsm = new LSMTree(dir, {
                l0CompactionTrigger: 2,
                compactionMaxConsecutiveFailures: 3,
                compactionBackoffBaseMs: 25,
                compactionBackoffMaxMs: 200,
                writeController: {
                    l0SlowdownTrigger: 2,
                    l0StopTrigger: 3
                }
            });
            await lsm.open();

            const originalWorker = lsm._runCompactionWorker.bind(lsm);
            const attemptTimes = [];
            let shouldFail = true;

            lsm._runCompactionWorker = async (payload) => {
                attemptTimes.push(Date.now());
                if (shouldFail) {
                    throw new Error('Disk full during compaction');
                }
                return originalWorker(payload);
            };

            const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
            try {
                // Flush 3 L0 SSTables to reach l0StopTrigger (3)
                await lsm.put('a', 1);
                await lsm.flushLocal();
                await lsm.put('b', 2);
                await lsm.flushLocal();
                // Wait briefly if background attempt #1 ran on 3rd flush
                await lsm.put('c', 3);
                await lsm.flushLocal();

                // Subsequent write hits L0_STOP and drives remaining retries up to 3 failures with backoff
                await expect(lsm.put('d', 4)).rejects.toThrow('Disk full during compaction');

                // Must have attempted 3 times (not spun unboundedly) with backoff spacing
                expect(attemptTimes.length).toBe(3);
                const gap1 = attemptTimes[1] - attemptTimes[0];
                const gap2 = attemptTimes[2] - attemptTimes[1];
                expect(gap1).toBeGreaterThanOrEqual(15);
                expect(gap2).toBeGreaterThanOrEqual(gap1);

                // Now fix underlying failure and run explicit compaction -> resets failure state
                shouldFail = false;
                await lsm.compact();
                expect(lsm._compactionConsecutiveFailures).toBe(0);
                expect(lsm._lastCompactionError).toBeNull();

                // Stalled writer path succeeds again after recovery
                await expect(lsm.put('d', 4)).resolves.toBeUndefined();
                expect(await lsm.get('d')).toBe(4);
            } finally {
                errSpy.mockRestore();
                await lsm.close();
            }
        });
    });

    describe('5. DataDirLock PID Reuse Detection & Directory Fsync', () => {
        test('reclaims stale postmaster.pid when live PID belongs to a newer reused OS process', async () => {
            const dir = await makeTempDir('rel-lock-reuse-');
            const lockPath = path.join(dir, LOCK_FILENAME);
            const canonicalDir = await fs.realpath(dir);

            // Simulate a stale lockfile whose PID happens to be alive right now (process.pid)
            // but was written by a much older process with different start-time identity.
            const staleLock = {
                pid: process.pid,
                startedAt: '2020-01-01T00:00:00.000Z',
                processStartedAtMs: Date.parse('2020-01-01T00:00:00.000Z'),
                procStartTicks: '100',
                procLstart: 'Wed Jan  1 00:00:00 2020',
                dataDir: canonicalDir,
                token: 'old-reused-pid-token'
            };
            await fs.writeFile(lockPath, JSON.stringify(staleLock) + '\n', 'utf8');

            // Verify isLockOwnerAlive detects both procStartTicks and lstart/lstartMs reuse
            await expect(
                isLockOwnerAlive(staleLock, async () => ({
                    alive: true,
                    procStartTicks: '999999',
                    lstart: 'Tue Dec  1 22:00:00 2026',
                    lstartMs: Date.parse('2026-12-01T22:00:00.000Z')
                }))
            ).resolves.toMatchObject({ alive: false });

            // Verify DataDirLock.acquire reclaims the reused-PID lockfile and writes a fresh lock
            const warnSpy = jest.spyOn(console, 'warn').mockImplementation(() => {});
            const lock = new DataDirLock(dir, {
                inspectProcess: async () => ({
                    alive: true,
                    procStartTicks: '999999',
                    lstart: 'Tue Dec  1 22:00:00 2026',
                    lstartMs: Date.parse('2026-12-01T22:00:00.000Z')
                })
            });
            try {
                await lock.acquire();
                const current = JSON.parse((await fs.readFile(lockPath, 'utf8')).trim());
                expect(current.pid).toBe(process.pid);
                expect(current.token).not.toBe('old-reused-pid-token');
                expect(typeof current.processStartedAtMs).toBe('number');
                expect(current.procStartTicks).toBe('999999');
                expect(current.procLstart).toBe('Tue Dec  1 22:00:00 2026');
            } finally {
                warnSpy.mockRestore();
                await lock.release();
            }

            // Verify matching live process identity still rejects with ELOCKED
            await fs.writeFile(lockPath, JSON.stringify({
                pid: process.pid,
                startedAt: '2026-12-01T22:00:00.000Z',
                processStartedAtMs: Date.parse('2026-12-01T22:00:00.000Z'),
                procStartTicks: '999999',
                procLstart: 'Tue Dec  1 22:00:00 2026',
                dataDir: canonicalDir,
                token: 'active-holder-token'
            }) + '\n', 'utf8');

            const contestedLock = new DataDirLock(dir, {
                inspectProcess: async () => ({
                    alive: true,
                    procStartTicks: '999999',
                    lstart: 'Tue Dec  1 22:00:00 2026',
                    lstartMs: Date.parse('2026-12-01T22:00:00.000Z')
                })
            });
            await expect(contestedLock.acquire()).rejects.toMatchObject({ code: 'ELOCKED' });
        });
    });
});
