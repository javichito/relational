import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'path';
import os from 'os';
import { jest } from '@jest/globals';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import {
    BlobFile,
    BlobFileBuilder,
    BLOB_FLAG_COMPRESSED,
    BLOB_HEADER_SIZE,
    formatBlobFilename,
    parseBlobId
} from '../storage/lsm/BlobFile.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../storage/lsm/mvccUtils.js';

function makeHighEntropyString(byteLen) {
    // Base64 of cryptographically random bytes yields low LZ77 redundancy to exercise uncompressed/poorly-compressible payloads.
    return crypto.randomBytes(Math.ceil((byteLen * 3) / 4)).toString('base64').slice(0, byteLen);
}

describe('WiscKey / TOAST Immutable Blob Storage', () => {
    let tempDir;

    beforeEach(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-blob-test-'));
    });

    afterEach(async () => {
        jest.restoreAllMocks();
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    test('Keeps small values inline with zero .blob files and externalizes values >= minBlobSize', async () => {
        const lsmDir = path.join(tempDir, 'threshold');
        const lsm = new LSMTree(lsmDir, { minBlobSize: 1024 });
        await lsm.open();

        try {
            await lsm.put('small_1', 'x'.repeat(200));
            await lsm.checkpoint();

            let files = await fs.readdir(lsmDir);
            expect(files.filter(f => f.endsWith('.blob'))).toEqual([]);
            expect(lsm.getBlobStats().liveBlobCount).toBe(0);

            const bigVal = makeHighEntropyString(16384);
            await lsm.put('big_1', bigVal);
            await lsm.checkpoint();

            files = await fs.readdir(lsmDir);
            const blobFiles = files.filter(f => f.endsWith('.blob'));
            const sstFiles = files.filter(f => f.endsWith('.sst'));
            expect(blobFiles.length).toBe(1);
            expect(sstFiles.length).toBe(2);

            // Second SSTable only holds the key and a 21-byte BlobRef pointer, not the 16KB value.
            const newestSstStat = await fs.stat(path.join(lsmDir, sstFiles.sort().at(-1)));
            expect(newestSstStat.size).toBeLessThan(8192);
            expect(lsm.getBlobStats().liveBlobCount).toBe(1);

            await lsm.close();

            const reopened = new LSMTree(lsmDir, { minBlobSize: 1024 });
            await reopened.open();
            try {
                expect(await reopened.get('small_1')).toBe('x'.repeat(200));
                expect(await reopened.get('big_1')).toBe(bigVal);
            } finally {
                await reopened.close();
            }
        } finally {
            if (!lsm.closed) await lsm.close();
        }
    });

    test('Adaptively compresses compressible buffers and stores high-entropy random buffers raw', async () => {
        const blobPath = path.join(tempDir, '000001.blob');
        const builder = new BlobFileBuilder(blobPath, 1, { enableCompression: true });
        await builder.open();

        const compressibleBuf = Buffer.from('TOAST_REPEAT_'.repeat(4000)); // ~48KB
        const incompressibleBuf = crypto.randomBytes(16384); // 16KB pure entropy

        const refComp = await builder.append(compressibleBuf);
        const refRaw = await builder.append(incompressibleBuf);
        await builder.finish();

        // Repetitive text should compress well below 10% of original length.
        expect(refComp.recordLen).toBeLessThan(2048);
        // True random bytes achieve <10% savings and must skip deflate completely.
        expect(refRaw.recordLen).toBe(13 + incompressibleBuf.length);

        const fd = await fs.open(blobPath, 'r');
        try {
            const compFlagBuf = Buffer.alloc(1);
            await fd.read(compFlagBuf, 0, 1, refComp.offset);
            expect(compFlagBuf[0]).toBe(BLOB_FLAG_COMPRESSED);

            const rawFlagBuf = Buffer.alloc(1);
            await fd.read(rawFlagBuf, 0, 1, refRaw.offset);
            expect(rawFlagBuf[0]).toBe(0);
        } finally {
            await fd.close();
        }

        const reader = new BlobFile(blobPath, 1);
        await reader.open();
        try {
            expect(await reader.readRaw(refComp.offset, refComp.recordLen)).toEqual(compressibleBuf);
            expect(await reader.readRaw(refRaw.offset, refRaw.recordLen)).toEqual(incompressibleBuf);
        } finally {
            await reader.close();
        }
    });

    test('Detects CRC32 bit-rot corruption inside .blob records on read', async () => {
        const lsmDir = path.join(tempDir, 'crc_corrupt');
        const lsm = new LSMTree(lsmDir, { minBlobSize: 1024, enableBlobCompression: false });
        await lsm.open();

        const val = makeHighEntropyString(8192);
        await lsm.put('corrupt_k', val);
        await lsm.checkpoint();
        await lsm.close();

        const files = await fs.readdir(lsmDir);
        const blobFilename = files.find(f => f.endsWith('.blob'));
        expect(blobFilename).toBeDefined();

        const blobFullPath = path.join(lsmDir, blobFilename);
        const stat = await fs.stat(blobFullPath);
        const handle = await fs.open(blobFullPath, 'r+');
        try {
            const flipPos = stat.size - 10;
            const byteBuf = Buffer.alloc(1);
            await handle.read(byteBuf, 0, 1, flipPos);
            byteBuf[0] ^= 0xFF;
            await handle.write(byteBuf, 0, 1, flipPos);
            await handle.sync();
        } finally {
            await handle.close();
        }

        const reopened = new LSMTree(lsmDir, { minBlobSize: 1024, enableBlobCompression: false });
        await reopened.open();
        try {
            await expect(reopened.get('corrupt_k')).rejects.toThrow(/CRC32 mismatch/);
        } finally {
            await reopened.close();
        }
    });

    test('MVCC getVersionedWithMeta and scanVersioned skip shadowed blob versions without reading them', async () => {
        const lsmDir = path.join(tempDir, 'mvcc_lazy');
        const lsm = new LSMTree(lsmDir, { minBlobSize: 1024 });
        await lsm.open();

        const v1 = `v1_${makeHighEntropyString(6000)}`;
        const v2 = `v2_${makeHighEntropyString(6000)}`;
        const k2v1 = `k2_${makeHighEntropyString(6000)}`;

        await lsm.batch([
            { type: 'put', key: encodeVersionedKey('k1', 10), value: v1 },
            { type: 'put', key: encodeVersionedKey('k2', 10), value: k2v1 }
        ]);
        await lsm.checkpoint();

        await lsm.batch([
            { type: 'put', key: encodeVersionedKey('k1', 20), value: v2 },
            { type: 'put', key: encodeVersionedKey('k2', 20), value: MVCC_TOMBSTONE }
        ]);
        await lsm.checkpoint();

        const readSpy = jest.spyOn(BlobFile.prototype, 'readValue');

        const metaLatest = await lsm.getVersionedWithMeta('k1', 25);
        expect(metaLatest).toEqual({ value: v2, txId: 20 });
        // Only the winning version at ts=20 should dereference a BlobFile; shadowed ts=10 is skipped.
        expect(readSpy).toHaveBeenCalledTimes(1);

        readSpy.mockClear();
        expect(await lsm.getVersioned('k1', 15)).toBe(v1);
        expect(readSpy).toHaveBeenCalledTimes(1);

        readSpy.mockClear();
        expect(await lsm.getVersioned('k2', 25)).toBeNull();
        // Tombstoned k2 must return null without reading shadowed ts=10 blob.
        expect(readSpy).toHaveBeenCalledTimes(0);

        readSpy.mockClear();
        const scanned = [];
        for await (const entry of lsm.scanVersioned('k0', 'k9', 25)) {
            scanned.push(entry);
        }
        expect(scanned).toEqual([{ key: 'k1', value: v2, txId: 20 }]);
        expect(readSpy).toHaveBeenCalledTimes(1);

        await lsm.close();
    });

    test('Compaction passes live unfragmented BlobRefs zero-copy without rewriting .blob files', async () => {
        const lsmDir = path.join(tempDir, 'zero_copy_compaction');
        const lsm = new LSMTree(lsmDir, { minBlobSize: 1024 });
        await lsm.open();

        try {
            const expected = new Map();
            for (let s = 1; s <= 3; s++) {
                const val = `sst${s}_${makeHighEntropyString(6000)}`;
                expected.set(`key_${s}`, val);
                await lsm.put(`key_${s}`, val);
                await lsm.checkpoint();
            }

            const blobsBefore = lsm.versionSet.getLiveBlobIdsSortedDesc();
            expect(blobsBefore.length).toBe(3);

            await lsm.compact();

            const blobsAfter = lsm.versionSet.getLiveBlobIdsSortedDesc();
            expect(blobsAfter).toEqual(blobsBefore);
            expect(lsm.sstables.length).toBe(1);
            expect(lsm.getBlobStats().fragmentedBlobIds).toEqual([]);

            for (const [k, v] of expected) {
                expect(await lsm.get(k)).toBe(v);
            }
        } finally {
            await lsm.close();
        }
    });

    test('Compaction immediately retires and unlinks 100%-dead .blob files', async () => {
        const lsmDir = path.join(tempDir, 'dead_blob_gc');
        const lsm = new LSMTree(lsmDir, { minBlobSize: 1024 });
        await lsm.open();

        try {
            for (let i = 0; i < 4; i++) {
                await lsm.put(`dead_${i}`, makeHighEntropyString(8192));
            }
            await lsm.checkpoint();
            const firstBlobIds = lsm.versionSet.getLiveBlobIdsSortedDesc();
            expect(firstBlobIds.length).toBe(1);
            const firstBlobId = firstBlobIds[0];

            // Replace/delete every key referencing blob #1 with small inline values
            for (let i = 0; i < 3; i++) {
                await lsm.put(`dead_${i}`, 'tiny_override');
            }
            await lsm.delete('dead_3');
            await lsm.checkpoint();

            await lsm.compact();

            expect(lsm.versionSet.liveBlobIds.has(firstBlobId)).toBe(false);
            expect(lsm.blobStore.has(firstBlobId)).toBe(false);

            const diskFiles = await fs.readdir(lsmDir);
            expect(diskFiles).not.toContain(formatBlobFilename(firstBlobId));
            expect(await lsm.get('dead_0')).toBe('tiny_override');
            expect(await lsm.get('dead_3')).toBeNull();
        } finally {
            await lsm.close();
        }
    });

    test('Compaction GC rewrites fragmented .blob files, reclaims space, and survives reopen', async () => {
        const lsmDir = path.join(tempDir, 'fragmented_blob_gc');
        const lsm = new LSMTree(lsmDir, {
            minBlobSize: 1024,
            blobGcGarbageRatio: 0.5,
            blobGcMinDeadBytes: 32 * 1024
        });
        await lsm.open();

        try {
            const values = [];
            for (let i = 0; i < 10; i++) {
                const val = `rec_${i}_${makeHighEntropyString(16384)}`;
                values.push(val);
                await lsm.put(`row_${String(i).padStart(2, '0')}`, val);
            }
            await lsm.checkpoint();

            const origBlobId = lsm.versionSet.getLiveBlobIdsSortedDesc()[0];
            const origBlobStat = await fs.stat(path.join(lsmDir, formatBlobFilename(origBlobId)));

            // Overwrite 8 of 10 records inline (>80% of blob file becomes garbage)
            for (let i = 0; i < 8; i++) {
                await lsm.put(`row_${String(i).padStart(2, '0')}`, `inline_${i}`);
            }
            await lsm.checkpoint();

            // First compaction computes exact surviving referencedBlobBytes per blobId.
            await lsm.compact();
            const midStats = lsm.getBlobStats();
            expect(midStats.fragmentedBlobIds).toContain(origBlobId);
            expect(midStats.liveBlobBytes).toBeLessThan(origBlobStat.size - BLOB_HEADER_SIZE);

            // Second compaction sees origBlobId as fragmented (even with 1 SSTable) and rewrites survivors.
            await lsm.compact();

            expect(lsm.versionSet.liveBlobIds.has(origBlobId)).toBe(false);
            const postGcBlobIds = lsm.versionSet.getLiveBlobIdsSortedDesc();
            expect(postGcBlobIds.length).toBe(1);
            const newBlobId = postGcBlobIds[0];
            expect(newBlobId).toBeGreaterThan(origBlobId);

            const newBlobStat = await fs.stat(path.join(lsmDir, formatBlobFilename(newBlobId)));
            expect(newBlobStat.size).toBeLessThan(origBlobStat.size * 0.4);
            expect(lsm.getBlobStats().fragmentedBlobIds).toEqual([]);

            const diskBlobs = (await fs.readdir(lsmDir)).filter(f => parseBlobId(f) !== null);
            expect(diskBlobs).toEqual([formatBlobFilename(newBlobId)]);

            await lsm.close();

            const reopened = new LSMTree(lsmDir, { minBlobSize: 1024 });
            await reopened.open();
            try {
                for (let i = 0; i < 8; i++) {
                    expect(await reopened.get(`row_${String(i).padStart(2, '0')}`)).toBe(`inline_${i}`);
                }
                for (let i = 8; i < 10; i++) {
                    expect(await reopened.get(`row_${String(i).padStart(2, '0')}`)).toBe(values[i]);
                }

                // forceBlobGc rewrites even non-fragmented live blobs on explicit request.
                await reopened.compact({ forceBlobGc: true });
                const forcedIds = reopened.versionSet.getLiveBlobIdsSortedDesc();
                expect(forcedIds.length).toBe(1);
                expect(forcedIds[0]).toBeGreaterThan(newBlobId);
                expect(await reopened.get('row_09')).toBe(values[9]);
            } finally {
                await reopened.close();
            }
        } finally {
            if (!lsm.closed) await lsm.close();
        }
    });

    test('Crash recovery cleans up orphaned .blob and .blob.tmp artifacts while keeping manifested blobs', async () => {
        const lsmDir = path.join(tempDir, 'orphan_blobs');
        const lsm = new LSMTree(lsmDir, { minBlobSize: 1024 });
        await lsm.open();

        const liveVal = makeHighEntropyString(8192);
        await lsm.put('live_key', liveVal);
        await lsm.checkpoint();
        const liveBlobId = lsm.versionSet.getLiveBlobIdsSortedDesc()[0];
        await lsm.close();

        // Simulate interrupted build (.blob.tmp) and un-manifested orphan (.blob)
        const tmpPath = path.join(lsmDir, '999999.blob.tmp');
        const orphanPath = path.join(lsmDir, '000099.blob');
        await fs.writeFile(tmpPath, Buffer.from('partial'));
        const orphanBuilder = new BlobFileBuilder(orphanPath, 99);
        await orphanBuilder.open();
        await orphanBuilder.append(Buffer.from('stale_unreferenced_blob_payload'));
        await orphanBuilder.finish();

        const reopened = new LSMTree(lsmDir, { minBlobSize: 1024 });
        await reopened.open();
        try {
            const diskFiles = await fs.readdir(lsmDir);
            expect(diskFiles).not.toContain('999999.blob.tmp');
            expect(diskFiles).not.toContain('000099.blob');
            expect(diskFiles).toContain(formatBlobFilename(liveBlobId));
            expect(await reopened.get('live_key')).toBe(liveVal);
        } finally {
            await reopened.close();
        }
    });

    test('Active readers pin retired .blob files via ref-counting until scan finishes', async () => {
        const lsmDir = path.join(tempDir, 'refcount_reader');
        const lsm = new LSMTree(lsmDir, { minBlobSize: 1024 });
        await lsm.open();

        try {
            const val1 = `a_${makeHighEntropyString(8192)}`;
            const val2 = `b_${makeHighEntropyString(8192)}`;
            await lsm.put('k1', val1);
            await lsm.put('k2', val2);
            await lsm.checkpoint();

            const origBlobId = lsm.versionSet.getLiveBlobIdsSortedDesc()[0];
            const origBlobPath = path.join(lsmDir, formatBlobFilename(origBlobId));

            const scanIter = lsm.scan();
            const first = await scanIter.next();
            expect(first.done).toBe(false);
            expect(first.value).toEqual({ key: 'k1', value: val1 });

            // Rewrite all blobs in compaction GC while scanIter holds a ref-counted snapshot.
            await lsm.compact({ forceBlobGc: true });
            const newBlobId = lsm.versionSet.getLiveBlobIdsSortedDesc()[0];
            expect(newBlobId).toBeGreaterThan(origBlobId);

            // Original .blob file must remain on disk until the active reader releases its snapshot.
            await expect(fs.stat(origBlobPath)).resolves.toBeDefined();

            const second = await scanIter.next();
            expect(second.done).toBe(false);
            expect(second.value).toEqual({ key: 'k2', value: val2 });

            const end = await scanIter.next();
            expect(end.done).toBe(true);

            // Allow deferred async unlink callback to settle on the event loop.
            await new Promise(resolve => setTimeout(resolve, 50));
            await expect(fs.stat(origBlobPath)).rejects.toThrow(/ENOENT/);
        } finally {
            await lsm.close();
        }
    });
});
