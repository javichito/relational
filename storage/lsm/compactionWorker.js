import fs from 'node:fs/promises';
import path from 'path';
import { parentPort } from 'worker_threads';
import { SSTable } from './SSTable.js';
import { SSTableBuilder } from './SSTableBuilder.js';
import { BlobFile, BlobFileBuilder } from './BlobFile.js';
import { encode as binaryEncode, decode as binaryDecode, isBlobRef } from './BinaryCodec.js';
import { Merger } from './Merger.js';
import { DEFAULT_MIN_BLOB_SIZE } from '../../utils/constants.js';
import { CorruptionError } from './FormatVersion.js';
import { decodeVersionedKey, isMvccTombstone } from './mvccUtils.js';

if (!parentPort) throw new Error('Must be run as a worker');

function isTombstoneValue(value) {
    return (
        value !== null &&
        typeof value === 'object' &&
        (value._type === 'DEL' || isMvccTombstone(value))
    );
}

function estimateEntryBytes(entry) {
    const keyLen = Buffer.byteLength(entry.key);
    let valLen = 8;
    if (entry.value !== undefined) {
        if (isBlobRef(entry.value)) {
            valLen = 25;
        } else {
            valLen = binaryEncode(entry.value).length;
        }
    }
    return 8 + keyLen + valLen;
}

/**
 * Resolve/separate large values through a single shared BlobFileBuilder when
 * splitting a compaction stream across multiple output SSTables.
 */
async function* prepareEntriesForSplit(mergeIter, opts) {
    const {
        enableValueSeparation,
        minBlobSize,
        enableBlobCompression,
        gcBlobMap,
        newBlobId,
        newBlobPath,
        onBlobBuilderCreated
    } = opts;

    let sharedBlobBuilder = null;
    const ensureBlobBuilder = async () => {
        if (sharedBlobBuilder) {
            return sharedBlobBuilder;
        }
        if (newBlobId === null || !newBlobPath) {
            return null;
        }
        const builder = new BlobFileBuilder(newBlobPath, newBlobId, { enableCompression: enableBlobCompression });
        await builder.open();
        sharedBlobBuilder = builder;
        onBlobBuilderCreated(builder);
        return builder;
    };

    for await (const entry of mergeIter) {
        if (entry.value === undefined || isTombstoneValue(entry.value)) {
            yield entry;
            continue;
        }

        if (isBlobRef(entry.value)) {
            if (gcBlobMap.has(entry.value.blobId)) {
                const srcBlob = gcBlobMap.get(entry.value.blobId);
                const rawBuf = await srcBlob.readRaw(entry.value.offset, entry.value.recordLen);
                const builder = (enableValueSeparation && rawBuf.length >= minBlobSize)
                    ? await ensureBlobBuilder()
                    : null;
                if (builder) {
                    const newRef = await builder.append(rawBuf);
                    yield { key: entry.key, value: newRef };
                } else {
                    yield { key: entry.key, value: binaryDecode(rawBuf) };
                }
            } else {
                yield entry;
            }
            continue;
        }

        if (enableValueSeparation && newBlobId !== null && newBlobPath) {
            const rawBuf = binaryEncode(entry.value);
            if (rawBuf.length >= minBlobSize) {
                const builder = await ensureBlobBuilder();
                if (builder) {
                    const blobRef = await builder.append(rawBuf);
                    yield { key: entry.key, value: blobRef };
                    continue;
                }
            }
        }

        yield entry;
    }
}

parentPort.on('message', async (task) => {
    const sstables = [];
    const gcBlobMap = new Map();
    const stagedFiles = [];
    let sharedBlobBuilder = null;
    let finishedBlobMeta = null;

    try {
        const {
            files,
            output = null,
            outputDir = null,
            stagingPrefix = null,
            targetFileSizeBytes = 0,
            isBottomMostLevel = true,
            safeGcTs = null,
            abortedCommitTs = [],
            tombstoneRetentionMs = 0,
            nowMs = Date.now(),
            enableValueSeparation = true,
            minBlobSize = DEFAULT_MIN_BLOB_SIZE,
            enableBlobCompression = true,
            blockSize,
            bloomBitsPerKey,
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
                next: null,
                mtimeMs: sstables[i].mtimeMs
            });
        }

        for (const it of iterators) {
            // eslint-disable-next-line no-await-in-loop
            const res = await it.iter.next();
            if (!res.done) it.next = res.value;
        }

        const abortedSet = Array.isArray(abortedCommitTs) && abortedCommitTs.length > 0
            ? new Set(abortedCommitTs)
            : null;
        const tombstoneStats = { tombstonesDropped: 0, tombstonesPreserved: 0 };
        const rawMergeIter = (safeGcTs !== null && safeGcTs !== undefined)
            ? Merger.mergeWithGc(iterators, safeGcTs, {
                isBottomMostLevel,
                tombstoneRetentionMs,
                nowMs,
                stats: tombstoneStats,
                abortedCommitTs: abortedSet
            })
            : Merger.merge(iterators, {
                dropTombstones: isBottomMostLevel,
                tombstoneRetentionMs,
                nowMs,
                stats: tombstoneStats
            });

        const mergeIter = (abortedSet && (safeGcTs === null || safeGcTs === undefined))
            ? (async function* () {
                for await (const entry of rawMergeIter) {
                    const { txId, isVersioned } = decodeVersionedKey(entry.key);
                    if (isVersioned && abortedSet.has(txId)) {
                        continue;
                    }
                    yield entry;
                }
            })()
            : rawMergeIter;

        const baseBuildOpts = {
            enableValueSeparation,
            minBlobSize,
            enableBlobCompression,
            blockSize,
            bloomBitsPerKey,
            compression,
            compressionLevel,
            minCompressionRatio,
            gcBlobFiles: gcBlobMap
        };

        if (targetFileSizeBytes > 0 && stagingPrefix && outputDir) {
            const outputs = [];
            const aggregatedBlobBytes = Object.create(null);
            let chunk = [];
            let chunkBytes = 0;
            let currentLogicalKey = null;
            let fileIdx = 0;

            const flushChunk = async () => {
                if (chunk.length === 0) return;
                const stagedPath = path.join(outputDir, `${stagingPrefix}_${fileIdx}.sst.staged`);
                stagedFiles.push(stagedPath);
                fileIdx += 1;

                const res = await SSTableBuilder.build(chunk, stagedPath, {
                    ...baseBuildOpts,
                    allocateBlobFile: null
                });
                for (const [bId, bytes] of Object.entries(res.referencedBlobBytes || {})) {
                    aggregatedBlobBytes[bId] = (aggregatedBlobBytes[bId] || 0) + bytes;
                }
                outputs.push({
                    stagedPath,
                    minKey: res.minKey,
                    maxKey: res.maxKey,
                    entryCount: res.entryCount,
                    fileSize: res.fileSize,
                    blobBytes: res.referencedBlobBytes || {}
                });
                chunk = [];
                chunkBytes = 0;
            };

            const stream = prepareEntriesForSplit(mergeIter, {
                enableValueSeparation,
                minBlobSize,
                enableBlobCompression,
                gcBlobMap,
                newBlobId,
                newBlobPath,
                onBlobBuilderCreated: (builder) => {
                    sharedBlobBuilder = builder;
                }
            });

            for await (const entry of stream) {
                const { logicalKey } = decodeVersionedKey(entry.key);
                // Only roll to a new SSTable at logical-key boundaries so MVCC versions never split.
                if (
                    chunkBytes >= targetFileSizeBytes &&
                    currentLogicalKey !== null &&
                    logicalKey !== currentLogicalKey
                ) {
                    await flushChunk();
                }

                currentLogicalKey = logicalKey;
                chunk.push(entry);
                chunkBytes += estimateEntryBytes(entry);
            }
            await flushChunk();

            if (sharedBlobBuilder) {
                finishedBlobMeta = await sharedBlobBuilder.finish();
            }

            parentPort.postMessage({
                status: 'done',
                outputs,
                blobId: finishedBlobMeta ? finishedBlobMeta.id : null,
                blobPath: finishedBlobMeta ? finishedBlobMeta.filePath : null,
                blobSize: finishedBlobMeta ? finishedBlobMeta.fileSize : 0,
                referencedBlobBytes: aggregatedBlobBytes,
                tombstonesDropped: tombstoneStats.tombstonesDropped,
                tombstonesPreserved: tombstoneStats.tombstonesPreserved
            });
            return;
        }

        const allocateBlobFile = (newBlobId !== null && newBlobPath)
            ? () => ({ id: newBlobId, filePath: newBlobPath })
            : null;

        const buildResult = await SSTableBuilder.build(mergeIter, output, {
            ...baseBuildOpts,
            allocateBlobFile
        });

        parentPort.postMessage({
            status: 'done',
            output,
            minKey: buildResult.minKey,
            maxKey: buildResult.maxKey,
            entryCount: buildResult.entryCount,
            fileSize: buildResult.fileSize,
            blobId: buildResult.blobId,
            blobPath: buildResult.blobPath,
            blobSize: buildResult.blobSize,
            referencedBlobBytes: buildResult.referencedBlobBytes,
            tombstonesDropped: tombstoneStats.tombstonesDropped,
            tombstonesPreserved: tombstoneStats.tombstonesPreserved
        });
    } catch (err) {
        for (const staged of stagedFiles) {
            // eslint-disable-next-line no-await-in-loop
            await fs.unlink(staged).catch(() => {});
        }
        if (finishedBlobMeta) {
            await fs.unlink(finishedBlobMeta.filePath).catch(() => {});
        } else if (sharedBlobBuilder) {
            await sharedBlobBuilder.abort().catch(() => {});
        }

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
