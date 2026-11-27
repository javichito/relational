import { parentPort } from 'worker_threads';
import { SSTable } from './SSTable.js';
import { SSTableBuilder } from './SSTableBuilder.js';
import { BlobFile } from './BlobFile.js';
import { Merger } from './Merger.js';
import { DEFAULT_MIN_BLOB_SIZE } from '../../utils/constants.js';
import { CorruptionError } from './FormatVersion.js';

if (!parentPort) throw new Error('Must be run as a worker');

parentPort.on('message', async (task) => {
    const sstables = [];
    const gcBlobMap = new Map();
    try {
        const {
            files,
            output,
            safeGcTs = null,
            enableValueSeparation = true,
            minBlobSize = DEFAULT_MIN_BLOB_SIZE,
            enableBlobCompression = true,
            compression,
            compressionLevel,
            minCompressionRatio,
            gcBlobFiles = [],
            newBlobId = null,
            newBlobPath = null
        } = task;

        for (let i = 0; i < files.length; i++) {
            const sst = new SSTable(files[i]);
            // eslint-disable-next-line no-await-in-loop
            await sst.open();
            sstables.push(sst);
        }

        for (const gcFile of gcBlobFiles) {
            const blob = new BlobFile(gcFile.filePath, gcFile.id);
            // eslint-disable-next-line no-await-in-loop
            await blob.open();
            gcBlobMap.set(gcFile.id, blob);
        }

        const iterators = [];
        for (let i = 0; i < sstables.length; i++) {
            // Keep BlobRefs unresolved so non-GC blobs undergo zero-copy pointer pass-through.
            iterators.push({
                id: i,
                iter: sstables[i].iterator(null, null, { resolveBlobs: false }),
                next: null
            });
        }

        for (const it of iterators) {
            // eslint-disable-next-line no-await-in-loop
            const res = await it.iter.next();
            if (!res.done) it.next = res.value;
        }

        const mergeIter = (safeGcTs !== null && safeGcTs !== undefined)
            ? Merger.mergeWithGc(iterators, safeGcTs)
            : Merger.merge(iterators);

        const allocateBlobFile = (newBlobId !== null && newBlobPath)
            ? () => ({ id: newBlobId, filePath: newBlobPath })
            : null;

        const buildResult = await SSTableBuilder.build(mergeIter, output, {
            enableValueSeparation,
            minBlobSize,
            enableBlobCompression,
            compression,
            compressionLevel,
            minCompressionRatio,
            allocateBlobFile,
            gcBlobFiles: gcBlobMap
        });

        parentPort.postMessage({
            status: 'done',
            output,
            blobId: buildResult.blobId,
            blobPath: buildResult.blobPath,
            blobSize: buildResult.blobSize,
            referencedBlobBytes: buildResult.referencedBlobBytes
        });
    } catch (err) {
        if (err instanceof CorruptionError) {
            parentPort.postMessage({
                status: 'error',
                error: err.message,
                errorName: 'CorruptionError',
                corruption: {
                    file: err.file,
                    blockOffset: err.blockOffset,
                    expected: err.expected,
                    actual: err.actual,
                    section: err.section
                }
            });
        } else {
            parentPort.postMessage({ status: 'error', error: err.message });
        }
    } finally {
        for (const sst of sstables) {
            // eslint-disable-next-line no-await-in-loop
            await sst.close().catch(() => {});
        }
        for (const blob of gcBlobMap.values()) {
            // eslint-disable-next-line no-await-in-loop
            await blob.close().catch(() => {});
        }
    }
});
