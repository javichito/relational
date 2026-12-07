import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
    SSTABLE_LEGACY_MAGIC,
    SSTABLE_VERSIONED_MAGIC,
    SSTABLE_LEGACY_FOOTER_SIZE,
    SSTABLE_VERSIONED_FOOTER_SIZE,
    SSTABLE_FORMAT_V1,
    SSTABLE_FORMAT_V2,
    SSTABLE_CURRENT_FORMAT_VERSION,
    SSTABLE_FLAG_BLOOM_V2,
    WAL_HEADER_MAGIC,
    WAL_HEADER_SIZE,
    WAL_FORMAT_V1,
    WAL_FORMAT_V2,
    WAL_CURRENT_FORMAT_VERSION,
    UnsupportedFormatVersionError,
    encodeSstableFooter,
    decodeSstableFooter,
    encodeWalHeader,
    inspectWalHeader
} from '../storage/lsm/FormatVersion.js';
import { SSTable } from '../storage/lsm/SSTable.js';
import { SSTableBuilder } from '../storage/lsm/SSTableBuilder.js';
import { Wal } from '../storage/lsm/Wal.js';
import { UnifiedWal } from '../storage/lsm/UnifiedWal.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';

async function makeTempDir() {
    return fs.mkdtemp(path.join(os.tmpdir(), 'rel-format-version-'));
}

describe('File-Level Format Versioning for SSTable and WAL (#37)', () => {
    const tempDirs = [];

    afterEach(async () => {
        await Promise.all(tempDirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })));
    });

    describe('SSTable Footer Versioning', () => {
        test('writes versioned v2 footer by default with magic RELSSTAB and valid CRC32', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);
            const sstPath = path.join(dir, '000001.sst');

            await SSTableBuilder.build(
                [
                    { key: 'alpha', value: { v: 1 } },
                    { key: 'beta', value: 'two' },
                    { key: 'gamma', value: 42 }
                ],
                sstPath
            );

            const raw = await fs.readFile(sstPath);
            expect(raw.length).toBeGreaterThanOrEqual(SSTABLE_VERSIONED_FOOTER_SIZE);
            const footer = raw.subarray(raw.length - SSTABLE_VERSIONED_FOOTER_SIZE);

            expect(footer.readBigUInt64BE(24)).toBe(SSTABLE_VERSIONED_MAGIC);
            expect(footer.readUInt8(16)).toBe(SSTABLE_CURRENT_FORMAT_VERSION);
            expect(footer.readUInt8(17)).toBe(SSTABLE_FLAG_BLOOM_V2);

            const decoded = decodeSstableFooter(footer, raw.length, sstPath);
            expect(decoded.version).toBe(SSTABLE_CURRENT_FORMAT_VERSION);
            expect(decoded.footerSize).toBe(SSTABLE_VERSIONED_FOOTER_SIZE);

            const sst = new SSTable(sstPath, 1);
            await sst.open();
            try {
                expect(sst.formatVersion).toBe(SSTABLE_CURRENT_FORMAT_VERSION);
                expect(await sst.get('alpha')).toEqual({ v: 1 });
                expect(await sst.get('beta')).toBe('two');
                expect(await sst.get('gamma')).toBe(42);
            } finally {
                await sst.close();
            }
        });

        test('detects corrupted v2 SSTable footer checksum and rejects invalid magic', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);
            const sstPath = path.join(dir, '000001.sst');

            await SSTableBuilder.build([{ key: 'k1', value: 'v1' }], sstPath);

            // Corrupt indexOffset byte inside v2 footer without updating footer CRC32
            const raw = await fs.readFile(sstPath);
            const footerStart = raw.length - SSTABLE_VERSIONED_FOOTER_SIZE;
            raw[footerStart + 7] ^= 0xFF;
            await fs.writeFile(sstPath, raw);

            const sstBadCrc = new SSTable(sstPath, 1);
            await expect(sstBadCrc.open()).rejects.toThrow(/Corrupt SSTable footer checksum/);

            // Corrupt trailing magic
            const badMagic = Buffer.from(raw);
            badMagic.writeBigUInt64BE(0x0BADF00D0BADF00Dn, badMagic.length - 8);
            await fs.writeFile(sstPath, badMagic);

            const sstBadMagic = new SSTable(sstPath, 1);
            await expect(sstBadMagic.open()).rejects.toThrow(/Invalid SSTable magic number/);
        });

        test('rejects unsupported future SSTable format versions with UnsupportedFormatVersionError', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);
            const sstPath = path.join(dir, '000001.sst');

            await expect(
                SSTableBuilder.build([{ key: 'k1', value: 1 }], sstPath, { formatVersion: 99 })
            ).rejects.toThrow(UnsupportedFormatVersionError);

            await SSTableBuilder.build([{ key: 'k1', value: 1 }], sstPath, { formatVersion: SSTABLE_FORMAT_V2 });
            const raw = await fs.readFile(sstPath);
            const footerStart = raw.length - SSTABLE_VERSIONED_FOOTER_SIZE;

            // Craft a valid-CRC v2-layout footer claiming unsupported version 7
            const futureFooter = encodeSstableFooter({
                indexOffset: Number(raw.readBigUInt64BE(footerStart)),
                bloomOffset: Number(raw.readBigUInt64BE(footerStart + 8)),
                version: SSTABLE_FORMAT_V2
            });
            futureFooter.writeUInt8(7, 16);
            // Recompute CRC with version=7 using helper table indirectly via decode failure check,
            // or reuse crc32 indirectly through encode/decode helper import
            const { crc32 } = await import('../storage/lsm/FormatVersion.js');
            futureFooter.writeUInt32BE(crc32(futureFooter.subarray(0, 20)), 20);
            futureFooter.copy(raw, footerStart);
            await fs.writeFile(sstPath, raw);

            const sst = new SSTable(sstPath, 1);
            await expect(sst.open()).rejects.toThrow(UnsupportedFormatVersionError);
        });

        test('reads legacy v1 SSTables seamlessly and upgrades them to v2 during compaction', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            // Seed SSTable 1 in legacy v1 format and SSTable 2 in v2 format
            const sst1Path = path.join(dir, '000001.sst');
            const sst2Path = path.join(dir, '000002.sst');

            await SSTableBuilder.build(
                [
                    { key: 'a', value: 'v1_old' },
                    { key: 'b', value: 'v1_only' }
                ],
                sst1Path,
                { formatVersion: SSTABLE_FORMAT_V1 }
            );

            const rawV1 = await fs.readFile(sst1Path);
            expect(rawV1.readBigUInt64BE(rawV1.length - 8)).toBe(SSTABLE_LEGACY_MAGIC);
            const v1Decoded = decodeSstableFooter(
                rawV1.subarray(rawV1.length - SSTABLE_LEGACY_FOOTER_SIZE),
                rawV1.length,
                sst1Path
            );
            expect(v1Decoded.version).toBe(SSTABLE_FORMAT_V1);

            await SSTableBuilder.build(
                [
                    { key: 'a', value: 'v2_new' },
                    { key: 'c', value: 'v2_only' }
                ],
                sst2Path,
                { formatVersion: SSTABLE_FORMAT_V2 }
            );

            const lsm = new LSMTree(dir);
            await lsm.open();
            try {
                expect(lsm.sstables).toHaveLength(2);
                const versions = lsm.sstables.map((s) => s.formatVersion);
                expect(versions).toEqual([SSTABLE_FORMAT_V2, SSTABLE_FORMAT_V1]);

                expect(await lsm.get('a')).toBe('v2_new');
                expect(await lsm.get('b')).toBe('v1_only');
                expect(await lsm.get('c')).toBe('v2_only');

                // Compaction upgrades legacy v1 SSTables into current format version
                await lsm.compact();
                expect(lsm.sstables).toHaveLength(1);
                expect(lsm.sstables[0].formatVersion).toBe(SSTABLE_CURRENT_FORMAT_VERSION);
            } finally {
                await lsm.close();
            }

            // Reopen and verify post-compaction SSTable persists in current format version
            const lsm2 = new LSMTree(dir);
            await lsm2.open();
            try {
                expect(lsm2.sstables).toHaveLength(1);
                expect(lsm2.sstables[0].formatVersion).toBe(SSTABLE_CURRENT_FORMAT_VERSION);
                expect(await lsm2.get('a')).toBe('v2_new');
                expect(await lsm2.get('b')).toBe('v1_only');
                expect(await lsm2.get('c')).toBe('v2_only');
            } finally {
                await lsm2.close();
            }
        });

        test('compacting a single standalone legacy v1 SSTable migrates it to v2', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);
            const sst1Path = path.join(dir, '000001.sst');

            await SSTableBuilder.build([{ key: 'solo', value: 123 }], sst1Path, {
                formatVersion: SSTABLE_FORMAT_V1
            });

            const lsm = new LSMTree(dir);
            await lsm.open();
            try {
                expect(lsm.sstables).toHaveLength(1);
                expect(lsm.sstables[0].formatVersion).toBe(SSTABLE_FORMAT_V1);

                await lsm.compact();
                expect(lsm.sstables).toHaveLength(1);
                expect(lsm.sstables[0].formatVersion).toBe(SSTABLE_CURRENT_FORMAT_VERSION);
                expect(await lsm.get('solo')).toBe(123);
            } finally {
                await lsm.close();
            }
        });
    });

    describe('WAL Header Versioning', () => {
        test('keeps empty/truncated WAL at 0 bytes and prepends RWAL v2 header atomically on first write', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);
            const walPath = path.join(dir, 'memtable.log');

            const wal = new Wal(dir, 'memtable.log');
            await wal.open();
            expect(wal.sizeBytes).toBe(0);
            expect((await fs.stat(walPath)).size).toBe(0);

            await wal.append({ type: 'put', key: 'k1', value: { x: 1 } });
            await wal.append({ type: 'put', key: 'k2', value: { x: 2 } });

            const raw = await fs.readFile(walPath);
            expect(raw.subarray(0, 4).equals(WAL_HEADER_MAGIC)).toBe(true);
            expect(raw.readUInt8(4)).toBe(WAL_CURRENT_FORMAT_VERSION);
            expect(raw.readUInt8(5)).toBe(0);

            // Header must only be written once (next RWAL occurrence must not follow record 1 unnecessarily)
            const headerInfo = inspectWalHeader(raw, walPath);
            expect(headerInfo).toEqual({
                hasHeader: true,
                incomplete: false,
                version: WAL_FORMAT_V2,
                flags: 0,
                headerSize: WAL_HEADER_SIZE
            });

            await wal.close();

            // Reopen and append another entry — should preserve v2 header and replay all 3 records
            const wal2 = new Wal(dir, 'memtable.log');
            await wal2.open();
            expect(wal2.formatVersion).toBe(WAL_FORMAT_V2);
            await wal2.append({ type: 'del', key: 'k1' });
            await wal2.close();

            const replayed = [];
            const walReplay = new Wal(dir, 'memtable.log');
            const count = await walReplay.replay((entry) => replayed.push(entry));
            expect(count).toBe(3);
            expect(replayed).toEqual([
                { type: 'put', key: 'k1', value: { x: 1 } },
                { type: 'put', key: 'k2', value: { x: 2 } },
                { type: 'del', key: 'k1', value: null }
            ]);

            // Truncating resets back to 0 bytes, and next write emits v2 header cleanly
            const walTrunc = new Wal(dir, 'memtable.log');
            await walTrunc.open();
            await walTrunc.truncate();
            expect(walTrunc.sizeBytes).toBe(0);
            expect((await fs.stat(walPath)).size).toBe(0);

            await walTrunc.append({ type: 'put', key: 'after_ckpt', value: true });
            await walTrunc.close();

            const rawAfter = await fs.readFile(walPath);
            expect(rawAfter.subarray(0, 4).equals(WAL_HEADER_MAGIC)).toBe(true);
            expect(rawAfter.readUInt8(4)).toBe(WAL_FORMAT_V2);
        });

        test('replays legacy headerless v1 WAL files (single, batch, multi-LSM) and upgrades on checkpoint', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);

            // Write legacy v1 standalone WAL without any RWAL header
            const v1Wal = new Wal(dir, 'memtable.log', { formatVersion: WAL_FORMAT_V1 });
            await v1Wal.open();
            await v1Wal.append({ type: 'put', key: 'v1_single', value: 'hello' });
            await v1Wal.appendBatch([
                { type: 'put', key: 'v1_batch1', value: 10 },
                { type: 'del', key: 'v1_single' }
            ]);
            await v1Wal.close();

            const v1Raw = await fs.readFile(path.join(dir, 'memtable.log'));
            expect(v1Raw.subarray(0, 4).equals(WAL_HEADER_MAGIC)).toBe(false);

            // Open with default (v2) engine and append one more entry to non-empty v1 WAL
            const modernWal = new Wal(dir, 'memtable.log');
            await modernWal.open();
            expect(modernWal.formatVersion).toBe(WAL_FORMAT_V1);
            await modernWal.append({ type: 'put', key: 'appended_later', value: 'world' });
            await modernWal.close();

            // Verify LSMTree recovers all legacy v1 + appended records
            const lsm = new LSMTree(dir);
            await lsm.open();
            try {
                expect(await lsm.get('v1_single')).toBeNull();
                expect(await lsm.get('v1_batch1')).toBe(10);
                expect(await lsm.get('appended_later')).toBe('world');

                // Checkpoint flushes to v2 SSTable and truncates memtable.log, upgrading WAL to v2 on next write
                await lsm.checkpoint();
                await lsm.put('fresh_v2', 'upgraded');
            } finally {
                await lsm.close();
            }

            const upgradedWalRaw = await fs.readFile(path.join(dir, 'memtable.log'));
            expect(upgradedWalRaw.subarray(0, 4).equals(WAL_HEADER_MAGIC)).toBe(true);
            expect(upgradedWalRaw.readUInt8(4)).toBe(WAL_FORMAT_V2);

            // Also verify UnifiedWal recovers legacy v1 Type-3 multi-LSM records cleanly
            const uDir = await makeTempDir();
            tempDirs.push(uDir);
            const uPrimary = new LSMTree(path.join(uDir, 'primary'), { externalWal: true });
            await uPrimary.open();

            const legacyUnified = new Wal(uDir, 'unified.log', { formatVersion: WAL_FORMAT_V1 });
            await legacyUnified.open();
            await legacyUnified.appendMultiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: 'u1', value: 'from_v1_unified' }]]
            ]));
            await legacyUnified.close();
            await uPrimary.close();

            const recoveredPrimary = new LSMTree(path.join(uDir, 'primary'), { externalWal: true });
            await recoveredPrimary.open();
            const uwal = new UnifiedWal(uDir);
            uwal.register('primary', recoveredPrimary);
            await uwal.open();
            try {
                expect(await recoveredPrimary.get('u1')).toBe('from_v1_unified');
            } finally {
                await uwal.close();
                await recoveredPrimary.close();
            }
        });

        test('handles partial WAL headers and rejects unsupported future WAL versions without truncating', async () => {
            const dir = await makeTempDir();
            tempDirs.push(dir);
            const walPath = path.join(dir, 'memtable.log');

            // 1. Future WAL version throws UnsupportedFormatVersionError and does NOT truncate the file
            const futureHeader = encodeWalHeader(WAL_FORMAT_V2);
            futureHeader.writeUInt8(99, 4);
            await fs.writeFile(walPath, futureHeader);

            const walOpenFuture = new Wal(dir, 'memtable.log');
            await expect(walOpenFuture.open()).rejects.toThrow(UnsupportedFormatVersionError);

            const walReplayFuture = new Wal(dir, 'memtable.log');
            await expect(walReplayFuture.replay(() => {})).rejects.toThrow(UnsupportedFormatVersionError);
            expect((await fs.stat(walPath)).size).toBe(WAL_HEADER_SIZE);

            // 2. Partial header (< 8 bytes starting with "RW") fails in readOnly mode and truncates in recovery mode
            await fs.writeFile(walPath, Buffer.from('RW', 'ascii'));
            const walReadOnly = new Wal(dir, 'memtable.log');
            await expect(walReadOnly.replay(() => {}, null, { readOnly: true })).rejects.toThrow(/Truncated WAL/);
            expect((await fs.stat(walPath)).size).toBe(2);

            const walRecover = new Wal(dir, 'memtable.log');
            const replayed = await walRecover.replay(() => {});
            expect(replayed).toBe(0);
            expect((await fs.stat(walPath)).size).toBe(0);

            // 3. Torn zero-tailed WAL header ("RWAL\0\0\0\0" from power loss) truncates in recovery mode
            await fs.writeFile(walPath, Buffer.concat([WAL_HEADER_MAGIC, Buffer.alloc(12)]));
            const walTornReadOnly = new Wal(dir, 'memtable.log');
            await expect(walTornReadOnly.replay(() => {}, null, { readOnly: true })).rejects.toThrow(/Truncated WAL/);
            const walTornRecover = new Wal(dir, 'memtable.log');
            expect(await walTornRecover.replay(() => {})).toBe(0);
            expect((await fs.stat(walPath)).size).toBe(0);
        });
    });
});
