import path from 'path';
import { fileURLToPath } from 'url';
import { MemTable } from './MemTable.js';
import { Wal } from './Wal.js';
import { SSTableBuilder } from './SSTableBuilder.js';
import { SSTable } from './SSTable.js';
import { BlockCache } from './BlockCache.js';
import { FdCache } from './FdCache.js';
import { Merger } from './Merger.js';
import { VersionSet, formatSstFilename, parseSstId, fsyncDirectory } from './VersionSet.js';
import { CompactionPolicy } from './Compaction.js';
import { LevelIterator, findFileForKey, findOverlappingFiles } from './LevelIterator.js';
import {
    BlobFile,
    BlobStore,
    BLOB_HEADER_SIZE,
    formatBlobFilename,
    parseBlobId,
    isBlobRef
} from './BlobFile.js';
import { decodeVersionedKey, isMvccTombstone, isVersionVisible, buildVersionScanRange } from './mvccUtils.js';
import { SSTABLE_CURRENT_FORMAT_VERSION, SSTABLE_FLAG_BLOOM_V2, CorruptionError } from './FormatVersion.js';
import { encode as binaryEncode } from './BinaryCodec.js';
import { WriteController, RateLimiter, DEFAULT_MAX_MEMTABLE_COUNT } from './WriteController.js';
import { LSMMetrics } from './Metrics.js';
import { LSMOptions } from './LSMOptions.js';
import { executeCompactionTask } from './compactionWorker.js';
import { defaultRealEnv } from '../../utils/env/index.js';

export { LSMOptions } from './LSMOptions.js';
export const MAX_IMMUTABLE_MEMTABLES = DEFAULT_MAX_MEMTABLE_COUNT;

/**
 * Log-Structured Merge-Tree storage engine with double-buffered immutable memtables,
 * crash-safe LSM_MANIFEST tracking, atomic SSTable creation, WiscKey/TOAST blob separation,
 * and ref-counted compaction.
 */
export class LSMTree {
    /**
     * @param {string} directory - Storage directory for this LSM tree
     * @param {Object|LSMOptions} [options] - Configuration object or `LSMOptions` instance
     * @param {boolean} [options.externalWal=false] - True when managed by UnifiedWal instead of standalone memtable.log
     * @param {number} [options.manifestCompactThreshold] - Optional edit threshold for compacting LSM_MANIFEST
     * @param {(() => number|null)|null} [options.getSafeGcTs=null] - Optional MVCC safe garbage-collection watermark provider
     * @param {number} [options.memtableSize] - Active memtable flush byte threshold
     * @param {number} [options.maxImmutableMemtables] - Maximum queued immutable memtables before write stall
     * @param {number} [options.blockSize] - SSTable data block byte threshold
     * @param {number} [options.bloomFilterBitsPerKey] - Bloom filter bit budget per key in newly written SSTables
     * @param {boolean} [options.syncWrites=true] - Whether standalone WAL flushes call `fsync`
     * @param {boolean} [options.enableValueSeparation=true] - Externalize large values into immutable `.blob` files
     * @param {number} [options.minBlobSize=4096] - Minimum BinaryCodec byte length before separating values into `.blob`
     * @param {boolean} [options.enableBlobCompression=true] - Adaptively deflate separated blob values when beneficial
     * @param {number} [options.blobGcGarbageRatio=0.5] - Dead-byte fraction threshold triggering `.blob` rewrite GC
     * @param {number} [options.blobGcMinDeadBytes=65536] - Minimum dead bytes before `.blob` rewrite GC triggers
     * @param {BlockCache|null} [options.blockCache=null] - Shared LRU block cache instance
     * @param {number} [options.blockCacheSize] - Block cache size in bytes when creating a tree-local cache (0 disables)
     * @param {FdCache|null} [options.fdCache=null] - Shared LRU file-descriptor cache instance
     * @param {number} [options.maxOpenFiles] - Max open SSTable/BlobFile FDs when creating a tree-local FD cache (0 disables)
     * @param {string} [options.compression] - SSTable block compression algorithm (`'none' | 'deflate' | 'zstd'`)
     * @param {number} [options.compressionLevel] - Algorithm-specific block compression level
     * @param {number} [options.minCompressionRatio] - Adaptive compression skip threshold
     * @param {number} [options.maxLevels] - Maximum compaction levels (`L0..L(N-1)`)
     * @param {number} [options.l0CompactionTrigger] - L0 file count threshold triggering compaction (alias: `l0FileLimit`)
     * @param {number} [options.level1MaxBytes] - Target byte limit for L1
     * @param {number} [options.levelSizeMultiplier] - Target size multiplier across adjacent levels (alias: `levelRatio`)
     * @param {number[]|null} [options.maxBytesPerLevel] - Explicit per-level byte targets for L1..L(N-1)
     * @param {number} [options.targetFileSizeBytes] - Target output SSTable file size for L1+
     * @param {number} [options.tombstoneRetentionMs=0] - Minimum tombstone age in ms before bottommost GC drop
     * @param {(() => number)|null} [options.nowFn=null] - Optional clock function (`() => ms`) for retention checks
     * @param {WriteController|Object|null} [options.writeController=null] - Write stall/backpressure controller or options
     * @param {RateLimiter|{ bytesPerSecond: number, burstBytes?: number }|null} [options.rateLimiter=null] - Optional I/O rate limiter
     * @param {number} [options.rateLimitBytesPerSec=0] - I/O rate limit in bytes/sec when `rateLimiter` object is not passed
     * @param {LSMMetrics|null} [options.metrics=null] - Optional LSM telemetry collector
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [options.env] - Runtime environment
     */
    constructor(directory, options = {}) {
        this.directory = directory;
        this.env = options.env || defaultRealEnv;
        this.options = options instanceof LSMOptions ? new LSMOptions(options) : new LSMOptions(options);
        this.useExternalWal = Boolean(options.externalWal);
        /** @type {import('./UnifiedWal.js').UnifiedWal|null} */
        this.externalWal = null;
        /** @type {(() => number|null)|null} */
        this.getSafeGcTs = typeof options.getSafeGcTs === 'function' ? options.getSafeGcTs : null;
        /** @type {((txId: number) => boolean)|null} */
        this.isCommitInvisible = typeof options.isCommitInvisible === 'function' ? options.isCommitInvisible : null;
        /** @type {((txId: number) => boolean)|null} */
        this.isCommitAborted = typeof options.isCommitAborted === 'function' ? options.isCommitAborted : null;
        /** @type {(() => number[])|null} */
        this.getAbortedCommitTs = typeof options.getAbortedCommitTs === 'function' ? options.getAbortedCommitTs : null;
        this.memtableSize = this.options.memtableSize;
        this.blockSize = this.options.blockSize;
        this.bloomFilterBitsPerKey = this.options.bloomFilterBitsPerKey;
        this.syncWrites = this.options.syncWrites;
        this.tombstoneRetentionMs = this.options.tombstoneRetentionMs;
        this._now = typeof options.nowFn === 'function' ? options.nowFn : () => this.env.clock.now();
        this.tombstonesDroppedTotal = 0;
        this.tombstonesPreservedTotal = 0;
        this.lastCompactionTombstonesDropped = 0;
        this.lastCompactionTombstonesPreserved = 0;
        this.compactionsWithTombstoneGc = 0;
        this.enableValueSeparation = this.options.enableValueSeparation;
        this.minBlobSize = this.options.minBlobSize;
        this.enableBlobCompression = this.options.enableBlobCompression;
        this.compressionConfig = {
            compression: this.options.compression,
            compressionLevel: this.options.compressionLevel,
            minCompressionRatio: this.options.minCompressionRatio
        };
        this.compression = this.options.compression;
        this.compressionLevel = this.options.compressionLevel;
        this.minCompressionRatio = this.options.minCompressionRatio;
        this.blobGcGarbageRatio = this.options.blobGcGarbageRatio;
        this.blobGcMinDeadBytes = this.options.blobGcMinDeadBytes;
        if (options.blockCache !== undefined) {
            this.blockCache = options.blockCache;
            this._ownsBlockCache = false;
        } else {
            const cacheBytes = this.options.blockCacheSize;
            this.blockCache = cacheBytes > 0 ? new BlockCache(cacheBytes) : null;
            this._ownsBlockCache = Boolean(this.blockCache);
        }
        if (options.fdCache !== undefined) {
            this.fdCache = options.fdCache;
            this._ownsFdCache = false;
        } else {
            const maxOpen = this.options.maxOpenFiles;
            this.fdCache = maxOpen > 0 ? new FdCache(maxOpen, { env: this.env }) : null;
            this._ownsFdCache = Boolean(this.fdCache);
        }
        this._standaloneWal = this.useExternalWal
            ? null
            : new Wal(directory, 'memtable.log', { syncWrites: this.syncWrites, env: this.env });
        this.activeMemtable = this._createActiveMemtable();
        /** @type {MemTable[]} Ordered oldest (index 0) to newest (last) */
        this.immutableMemtables = [];
        this._writeCapacityWaiters = [];
        /** @type {WriteController} */
        this.writeController = options.writeController instanceof WriteController
            ? options.writeController
            : new WriteController({
                ...(options.writeController || {}),
                maxMemtableCount: this.options.maxImmutableMemtables,
                l0SlowdownTrigger: this.options.l0SlowdownTrigger,
                l0StopTrigger: this.options.l0StopTrigger,
                softPendingCompactionLimit: this.options.softPendingCompactionLimit,
                hardPendingCompactionLimit: this.options.hardPendingCompactionLimit,
                nowFn: options.writeController?.nowFn ?? (() => this.env.clock.now()),
                sleepFn: options.writeController?.sleepFn ?? ((ms) => this.env.clock.sleep(ms))
            });
        /** @type {RateLimiter|null} */
        this.rateLimiter = null;
        if (options.rateLimiter instanceof RateLimiter) {
            this.rateLimiter = options.rateLimiter;
        } else if (options.rateLimiter && options.rateLimiter.bytesPerSecond > 0) {
            this.rateLimiter = new RateLimiter(options.rateLimiter.bytesPerSecond, {
                nowFn: () => this.env.clock.now(),
                sleepFn: (ms) => this.env.clock.sleep(ms),
                ...options.rateLimiter
            });
        } else if (this.options.rateLimitBytesPerSec > 0) {
            this.rateLimiter = new RateLimiter(this.options.rateLimitBytesPerSec, {
                nowFn: () => this.env.clock.now(),
                sleepFn: (ms) => this.env.clock.sleep(ms)
            });
        }
        /** @type {LSMMetrics} */
        this.metrics = options.metrics instanceof LSMMetrics ? options.metrics : new LSMMetrics();
        this.metrics.setGaugeSync(() => this._syncMetricsGauges());
        /** @type {SSTable[]} Ordered newest (index 0) to oldest (last) */
        this.sstables = [];
        this.compactionPolicy = new CompactionPolicy({
            maxLevels: this.options.maxLevels,
            l0CompactionTrigger: this.options.l0FileLimit,
            level1MaxBytes: this.options.level1MaxBytes,
            levelSizeMultiplier: this.options.levelRatio,
            targetFileSizeBytes: this.options.targetFileSizeBytes,
            maxBytesPerLevel: this.options.maxBytesPerLevel
        });
        /** @type {SSTable[][]} L0 (newest->oldest) and L1..L(N-1) (ascending non-overlapping minKey) */
        this.levels = Array.from({ length: this.compactionPolicy.maxLevels }, () => []);
        this.blobStore = new BlobStore({ fdCache: this.fdCache, env: this.env });
        /** @type {Map<number, number>} Tracks known live record bytes per blobId for GC fragmentation scoring. */
        this._blobLiveBytes = new Map();
        this.versionSet = new VersionSet(directory, {
            compactThreshold: options.manifestCompactThreshold,
            env: this.env
        });
        this.compactionMaxConsecutiveFailures = (
            Number.isInteger(options.compactionMaxConsecutiveFailures) &&
            options.compactionMaxConsecutiveFailures > 0
        ) ? options.compactionMaxConsecutiveFailures : 5;
        this.compactionBackoffBaseMs = (
            Number.isFinite(options.compactionBackoffBaseMs) &&
            options.compactionBackoffBaseMs >= 0
        ) ? options.compactionBackoffBaseMs : 50;
        this.compactionBackoffMaxMs = (
            Number.isFinite(options.compactionBackoffMaxMs) &&
            options.compactionBackoffMaxMs >= 0
        ) ? options.compactionBackoffMaxMs : 5000;
        this.flushing = false;
        this._flushingMemtable = null;
        this.compacting = false;
        this._retiringBlobs = false;
        this.activeWorker = null;
        this._flushLoopPromise = null;
        this._compactionPromise = null;
        this._compactionConsecutiveFailures = 0;
        this._lastCompactionError = null;
        this._compactionNextRetryAt = 0;
        this._compactionBackoffTimer = null;
        this._compactionBackoffPromise = null;
        this._resolveCompactionBackoff = null;
        /** @type {Set<{ sst: SSTable, promise: Promise<void> }>} */
        this._pendingDeletions = new Set();
        this._inFlightWrites = 0;
        this.replayedLocalWalPath = null;
        this.closed = false;
    }

    /**
     * Backward-compatible alias for the active mutable memtable.
     * @returns {MemTable}
     */
    get memtable() {
        return this.activeMemtable;
    }

    /**
     * Next numeric SSTable ID to allocate.
     * @returns {number}
     */
    get nextSstId() {
        return this.versionSet.nextSstId;
    }

    /**
     * @param {number} value
     */
    set nextSstId(value) {
        this.versionSet.nextSstId = value;
    }

    _createActiveMemtable() {
        const opts = {
            stampTombstoneTimestamp: this.tombstoneRetentionMs > 0,
            nowFn: this._now,
            env: this.env
        };
        if (this.useExternalWal || !this._standaloneWal) {
            return new MemTable(this.directory, { ...opts, disableWal: true });
        }
        return new MemTable(this.directory, { ...opts, wal: this._standaloneWal });
    }

    /**
     * Configure or clear the MVCC safe GC watermark provider used during compaction.
     * @param {(() => number|null)|null} provider
     */
    setSafeGcTsProvider(provider) {
        this.getSafeGcTs = typeof provider === 'function' ? provider : null;
    }

    /**
     * Configure or clear the aborted/invisible commit providers used to hide in-flight or aborted
     * staged commits and purge aborted entries during memtable flush and SSTable compaction.
     * @param {((txId: number) => boolean)|null} isCommitAbortedProvider
     * @param {(() => number[])|null} [getAbortedCommitTsProvider=null]
     * @param {((txId: number) => boolean)|null} [isCommitInvisibleProvider=null]
     */
    setIsCommitAbortedProvider(isCommitAbortedProvider, getAbortedCommitTsProvider = null, isCommitInvisibleProvider = null) {
        this.isCommitAborted = typeof isCommitAbortedProvider === 'function' ? isCommitAbortedProvider : null;
        this.getAbortedCommitTs = typeof getAbortedCommitTsProvider === 'function' ? getAbortedCommitTsProvider : null;
        this.isCommitInvisible = typeof isCommitInvisibleProvider === 'function' ? isCommitInvisibleProvider : null;
    }

    /**
     * Attach or detach a UnifiedWal coordinator for this LSM tree.
     * When attached, standalone `memtable.log` writes are disabled while preserving any
     * pre-registration local WAL entries until the affected memtable flushes to an SSTable.
     * @param {import('./UnifiedWal.js').UnifiedWal|null} unifiedWal
     */
    setExternalWal(unifiedWal) {
        if (!unifiedWal) {
            this.externalWal = null;
            return;
        }

        this.externalWal = unifiedWal;
        this.useExternalWal = true;

        if (this._standaloneWal) {
            const oldWal = this._standaloneWal;
            this._standaloneWal = null;

            if (!this.activeMemtable.isEmpty() || this.immutableMemtables.length === 0) {
                this.activeMemtable.disableLocalWal(oldWal);
                for (const imm of this.immutableMemtables) {
                    imm.disableLocalWal();
                }
            } else {
                this.activeMemtable.disableLocalWal();
                for (let i = 0; i < this.immutableMemtables.length - 1; i++) {
                    this.immutableMemtables[i].disableLocalWal();
                }
                // Retain the local WAL on the newest immutable memtable so it is only truncated
                // after all previously written memtables have flushed to SSTables.
                this.immutableMemtables[this.immutableMemtables.length - 1].disableLocalWal(oldWal);
            }
        } else {
            this.activeMemtable.disableLocalWal();
            for (const imm of this.immutableMemtables) {
                imm.disableLocalWal();
            }
        }
    }

    /**
     * Return snapshot statistics from the attached `BlockCache`, or `null` when caching is disabled.
     * @returns {{ hits: number, misses: number, evictions: number, hitRate: number, sizeBytes: number, capacityBytes: number, blockCount: number }|null}
     */
    getBlockCacheStats() {
        return this.blockCache ? this.blockCache.getStats() : null;
    }

    /**
     * Return snapshot statistics from the attached `FdCache`, or `null` when FD caching is disabled.
     * @returns {{ maxOpenFiles: number, openCount: number, pinnedCount: number, hits: number, misses: number, evictions: number, opens: number, closes: number }|null}
     */
    getFdCacheStats() {
        return this.fdCache ? this.fdCache.getStats() : null;
    }

    /**
     * Return the current number of L0 SSTables awaiting compaction.
     * @returns {number}
     */
    getL0FileCount() {
        return this.levels[0].length;
    }

    /**
     * Estimate excess bytes across L0..L(N-2) awaiting leveled compaction.
     * @returns {number}
     */
    getPendingCompactionBytes() {
        return this.compactionPolicy.getPendingCompactionBytes(this.levels);
    }

    /**
     * Return per-level file counts, total bytes, and target capacities.
     * @returns {Array<{ level: number, fileCount: number, bytes: number, maxBytes: number }>}
     */
    getLevelStats() {
        return this.levels.map((files, level) => ({
            level,
            fileCount: files.length,
            bytes: this.compactionPolicy.getLevelBytes(files),
            maxBytes: this.compactionPolicy.maxBytesForLevel(level)
        }));
    }

    /**
     * Return the current number of queued immutable memtables awaiting flush.
     * @returns {number}
     */
    getMemtableCount() {
        return this.immutableMemtables.length;
    }

    /**
     * Return snapshot write stall counters and live backpressure state from `WriteController`.
     * @returns {Object}
     */
    getWriteControllerStats() {
        this.writeController.checkWriteAllowed(this);
        return this.writeController.getStats(this);
    }

    /**
     * Return combined storage telemetry including write stalls, level backlog, and rate limiter stats.
     * @returns {Object}
     */
    getStats() {
        return {
            ...this.getWriteControllerStats(),
            rateLimiter: this.rateLimiter ? this.rateLimiter.getStats() : null
        };
    }

    /**
     * Return the resolved, validated `LSMOptions` configuration for this LSM tree.
     * @returns {LSMOptions}
     */
    getOptions() {
        return this.options;
    }

    /**
     * Return the `LSMMetrics` telemetry collector attached to this LSM tree.
     * @returns {LSMMetrics}
     */
    getMetrics() {
        return this.metrics;
    }

    _syncMetricsGauges() {
        let memtableBytes = this.activeMemtable?.size || 0;
        for (const imm of this.immutableMemtables) {
            memtableBytes += imm.size || 0;
        }
        this.metrics.setGauge('lsm_memtable_size_bytes', memtableBytes);
        this.metrics.setGauge('lsm_immutable_memtable_count', this.immutableMemtables.length);
        this.metrics.setGauge('lsm_l0_file_count', this.levels[0].length);
        for (let lvl = 0; lvl < this.levels.length; lvl++) {
            this.metrics.setGauge(
                'lsm_level_bytes',
                this.compactionPolicy.getLevelBytes(this.levels[lvl]),
                { level: String(lvl) }
            );
        }
        this.metrics.setGauge('lsm_pending_compaction_bytes', this.getPendingCompactionBytes());
        this.metrics.setGauge('lsm_block_cache_size_bytes', this.blockCache ? this.blockCache.size : 0);
        const stallState = this.writeController.checkWriteAllowed(this).state;
        this.metrics.setGauge('lsm_write_stall_active', stallState !== 'NORMAL' ? 1 : 0);
    }

    /**
     * Return cumulative and most-recent compaction tombstone garbage-collection statistics.
     * @returns {{ tombstonesDroppedTotal: number, tombstonesPreservedTotal: number, lastCompactionTombstonesDropped: number, lastCompactionTombstonesPreserved: number, compactionsCompleted: number, tombstoneRetentionMs: number }}
     */
    getTombstoneGcStats() {
        return {
            tombstonesDroppedTotal: this.tombstonesDroppedTotal,
            tombstonesPreservedTotal: this.tombstonesPreservedTotal,
            lastCompactionTombstonesDropped: this.lastCompactionTombstonesDropped,
            lastCompactionTombstonesPreserved: this.lastCompactionTombstonesPreserved,
            compactionsCompleted: this.compactionsWithTombstoneGc,
            tombstoneRetentionMs: this.tombstoneRetentionMs
        };
    }

    _sortLevels() {
        this.levels[0].sort((a, b) => b.id - a.id);
        for (let lvl = 1; lvl < this.levels.length; lvl++) {
            this.levels[lvl].sort((a, b) => {
                if (a.minKey !== null && b.minKey !== null && a.minKey !== b.minKey) {
                    return a.minKey < b.minKey ? -1 : 1;
                }
                return b.id - a.id;
            });
        }
    }

    _rebuildSstablesView() {
        const all = [];
        for (let lvl = 0; lvl < this.levels.length; lvl++) {
            for (const sst of this.levels[lvl]) {
                all.push(sst);
            }
        }
        this.sstables = all;
    }

    /**
     * Return current out-of-line blob storage utilization and GC candidacy metrics.
     * @returns {{ liveBlobCount: number, totalBlobBytes: number, liveBlobBytes: number, fragmentedBlobIds: number[] }}
     */
    getBlobStats() {
        const liveBlobs = this.blobStore.getAll();
        let totalBlobBytes = 0;
        let liveBlobBytes = 0;

        for (const blob of liveBlobs) {
            totalBlobBytes += blob.fileSize;
            const known = this._blobLiveBytes.get(blob.id);
            liveBlobBytes += known !== undefined ? known : Math.max(0, blob.fileSize - BLOB_HEADER_SIZE);
        }

        return {
            liveBlobCount: liveBlobs.length,
            totalBlobBytes,
            liveBlobBytes,
            fragmentedBlobIds: this._getFragmentedBlobIds()
        };
    }

    async _resolveValue(value, blobSnapshot = null) {
        if (isBlobRef(value)) {
            return await this.blobStore.readValue(value, blobSnapshot);
        }
        return value;
    }

    _getFragmentedBlobIds(candidateBlobIds = null) {
        const ids = candidateBlobIds ?? this.versionSet.liveBlobIds;
        const fragmented = [];

        for (const id of ids) {
            const blobFile = this.blobStore.get(id);
            if (!blobFile) continue;

            const dataBytes = Math.max(0, blobFile.fileSize - BLOB_HEADER_SIZE);
            const liveBytes = this._blobLiveBytes.get(id);
            if (liveBytes === undefined || dataBytes <= 0) continue;

            const deadBytes = Math.max(0, dataBytes - liveBytes);
            if (deadBytes >= this.blobGcMinDeadBytes && (deadBytes / dataBytes) >= this.blobGcGarbageRatio) {
                fragmented.push(id);
            }
        }

        return fragmented.sort((a, b) => a - b);
    }

    _getUnreferencedLiveBlobIds() {
        const unreferenced = [];
        for (const id of this.versionSet.liveBlobIds) {
            const liveBytes = this._blobLiveBytes.get(id) ?? 0;
            if (liveBytes === 0) {
                unreferenced.push(id);
            }
        }
        return unreferenced.sort((a, b) => a - b);
    }

    async _computeSstBlobBytes(sst) {
        const counts = Object.create(null);
        for await (const entry of sst.iterator(null, null, { resolveBlobs: false })) {
            if (isBlobRef(entry.value)) {
                counts[entry.value.blobId] = (counts[entry.value.blobId] || 0) + entry.value.recordLen;
            }
        }
        return counts;
    }

    _recomputeBlobLiveBytes() {
        this._blobLiveBytes.clear();
        for (const blobId of this.versionSet.liveBlobIds) {
            this._blobLiveBytes.set(blobId, 0);
        }
        for (const sst of this.sstables) {
            if (!sst.blobBytes) continue;
            for (const [bIdStr, bytes] of Object.entries(sst.blobBytes)) {
                const bId = Number(bIdStr);
                if (Number.isSafeInteger(bId) && bId > 0 && bytes > 0 && this.versionSet.liveBlobIds.has(bId)) {
                    this._blobLiveBytes.set(bId, (this._blobLiveBytes.get(bId) || 0) + bytes);
                }
            }
        }
    }

    _pickBlobGcCompaction() {
        const fragmentedIds = this._getFragmentedBlobIds();
        if (fragmentedIds.length === 0 || this.sstables.length === 0) {
            return null;
        }

        // Prioritize the fragmented blob with the highest dead-byte footprint.
        let targetBlobId = null;
        let maxDeadBytes = -1;
        for (const id of fragmentedIds) {
            const blobFile = this.blobStore.get(id);
            if (!blobFile) continue;
            const dataBytes = Math.max(0, blobFile.fileSize - BLOB_HEADER_SIZE);
            const liveBytes = this._blobLiveBytes.get(id) ?? 0;
            const deadBytes = Math.max(0, dataBytes - liveBytes);
            if (deadBytes > maxDeadBytes) {
                maxDeadBytes = deadBytes;
                targetBlobId = id;
            }
        }
        if (targetBlobId === null) {
            return null;
        }

        const l0Refs = (this.levels[0] || []).some((sst) => (sst.blobBytes?.[targetBlobId] || 0) > 0);
        if (l0Refs && this.levels.length > 1) {
            const inputsSrc = [...this.levels[0]];
            let minKey = null;
            let maxKey = null;
            for (const f of inputsSrc) {
                if (f.minKey !== null && (minKey === null || f.minKey < minKey)) minKey = f.minKey;
                if (f.maxKey !== null && (maxKey === null || f.maxKey > maxKey)) maxKey = f.maxKey;
            }
            const inputsDst = (this.levels[1] || []).filter(
                (f) => minKey === null || maxKey === null || f.minKey === null || f.maxKey === null ||
                    !(f.maxKey < minKey || f.minKey > maxKey)
            );
            let isBottomMostLevel = true;
            for (let lower = 2; lower < this.levels.length; lower++) {
                const lowerFiles = this.levels[lower] || [];
                for (const lf of lowerFiles) {
                    if (
                        minKey === null || maxKey === null || lf.minKey === null || lf.maxKey === null ||
                        !(lf.maxKey < minKey || lf.minKey > maxKey)
                    ) {
                        isBottomMostLevel = false;
                        break;
                    }
                }
                if (!isBottomMostLevel) break;
            }
            return {
                srcLevel: 0,
                dstLevel: 1,
                inputsSrc,
                inputsDst,
                minKey,
                maxKey,
                isBottomMostLevel,
                isTrivialMove: false
            };
        }

        for (let lvl = 1; lvl < this.levels.length; lvl++) {
            const candidates = (this.levels[lvl] || []).filter(
                (sst) => (sst.blobBytes?.[targetBlobId] || 0) > 0
            );
            if (candidates.length === 0) continue;

            const isBottomLevel = lvl === this.levels.length - 1;
            const dstLevel = isBottomLevel ? lvl : lvl + 1;
            const dstFiles = isBottomLevel ? [] : (this.levels[dstLevel] || []);

            let chosen = candidates[0];
            let chosenOverlap = Infinity;
            for (const c of candidates) {
                let overlapBytes = 0;
                for (const d of dstFiles) {
                    if (
                        c.minKey === null || c.maxKey === null || d.minKey === null || d.maxKey === null ||
                        !(d.maxKey < c.minKey || d.minKey > c.maxKey)
                    ) {
                        overlapBytes += d.fileSize ?? 0;
                    }
                }
                if (overlapBytes < chosenOverlap || (overlapBytes === chosenOverlap && c.id < chosen.id)) {
                    chosenOverlap = overlapBytes;
                    chosen = c;
                }
            }

            const minKey = chosen.minKey;
            const maxKey = chosen.maxKey;
            const inputsDst = isBottomLevel
                ? []
                : dstFiles.filter(
                    (d) => minKey === null || maxKey === null || d.minKey === null || d.maxKey === null ||
                        !(d.maxKey < minKey || d.minKey > maxKey)
                );

            let isBottomMostLevel = true;
            for (let lower = dstLevel + 1; lower < this.levels.length; lower++) {
                const lowerFiles = this.levels[lower] || [];
                for (const lf of lowerFiles) {
                    if (
                        minKey === null || maxKey === null || lf.minKey === null || lf.maxKey === null ||
                        !(lf.maxKey < minKey || lf.minKey > maxKey)
                    ) {
                        isBottomMostLevel = false;
                        break;
                    }
                }
                if (!isBottomMostLevel) break;
            }

            return {
                srcLevel: lvl,
                dstLevel,
                inputsSrc: [chosen],
                inputsDst,
                minKey,
                maxKey,
                isBottomMostLevel,
                isTrivialMove: false
            };
        }

        return null;
    }

    async _retireUnreferencedBlobs() {
        // Never retire blobs while a flush or compaction may be publishing `versionSet.liveBlobIds`
        // before updating `_blobLiveBytes` and `blobStore`.
        if (
            this.closed ||
            this.flushing ||
            this.compacting ||
            this._flushLoopPromise ||
            this._compactionPromise ||
            this._retiringBlobs
        ) {
            return false;
        }
        const unreferenced = this._getUnreferencedLiveBlobIds();
        if (unreferenced.length === 0) {
            return false;
        }
        this._retiringBlobs = true;
        try {
            await this.versionSet.recordCompaction([], [], [], unreferenced, []);
            for (const id of unreferenced) {
                this._blobLiveBytes.delete(id);
            }
            await this.blobStore.retireBlobs(unreferenced);
            return true;
        } finally {
            this._retiringBlobs = false;
        }
    }

    /**
     * Open the LSM directory, replay `LSM_MANIFEST`, clean up orphaned/temp files,
     * open live `.blob` and `.sst` files, and replay standalone WAL if enabled.
     */
    async open() {
        await this.env.fs.mkdir(this.directory, { recursive: true });
        // Persist the LSM directory entry in its parent so newly created table/index LSMs survive power loss.
        await fsyncDirectory(path.dirname(this.directory), this.env);
        this.closed = false;

        try {
            await this.versionSet.open();

            const dirEntries = await this.env.fs.readdir(this.directory);
            const diskSstFiles = new Map();
            const diskBlobFiles = new Map();

            for (const file of dirEntries) {
                if (file.endsWith('.sst.tmp') || file.endsWith('.sst.staged') || file.endsWith('.blob.tmp')) {
                    // Clean up partial SSTable or BlobFile artifacts left behind by an interrupted build
                    // eslint-disable-next-line no-await-in-loop
                    await this.env.fs.unlink(path.join(this.directory, file)).catch(() => {});
                    continue;
                }
                const sstId = parseSstId(file);
                if (sstId !== null) {
                    diskSstFiles.set(sstId, file);
                    continue;
                }
                const blobId = parseBlobId(file);
                if (blobId !== null) {
                    diskBlobFiles.set(blobId, file);
                }
            }

            this.levels = Array.from({ length: this.compactionPolicy.maxLevels }, () => []);
            this.sstables = [];

            if (this.versionSet.hasManifest) {
                const liveBlobIds = this.versionSet.getLiveBlobIdsSortedDesc();
                const liveBlobIdSet = new Set(liveBlobIds);

                for (const blobId of liveBlobIds) {
                    const blobFilename = diskBlobFiles.get(blobId) ?? formatBlobFilename(blobId);
                    // eslint-disable-next-line no-await-in-loop
                    await this.blobStore.openBlob(path.join(this.directory, blobFilename), blobId);
                }

                // Unlink any `.blob` file not present in LSM_MANIFEST (orphaned flush or retired GC file)
                for (const [blobId, blobFilename] of diskBlobFiles) {
                    if (!liveBlobIdSet.has(blobId)) {
                        // eslint-disable-next-line no-await-in-loop
                        await this.env.fs.unlink(path.join(this.directory, blobFilename)).catch(() => {});
                    }
                }

                const liveIds = this.versionSet.getLiveIdsSortedDesc();
                const liveIdSet = new Set(liveIds);

                for (const id of liveIds) {
                    const filename = diskSstFiles.get(id) ?? formatSstFilename(id);
                    const meta = this.versionSet.getFileMeta(id);
                    const sst = new SSTable(
                        path.join(this.directory, filename),
                        id,
                        this.blobStore,
                        this.blockCache,
                        meta,
                        this.metrics,
                        this.fdCache,
                        this.env
                    );
                    // eslint-disable-next-line no-await-in-loop
                    await sst.open();
                    const lvl = Math.min(this.compactionPolicy.maxLevels - 1, Math.max(0, sst.level));
                    sst.level = lvl;
                    this.levels[lvl].push(sst);
                }
                this._sortLevels();
                this._rebuildSstablesView();

                // Unlink any `.sst` file not present in LSM_MANIFEST (orphaned flush or pre-crash compacted file)
                for (const [id, filename] of diskSstFiles) {
                    if (!liveIdSet.has(id)) {
                        // eslint-disable-next-line no-await-in-loop
                        await this.env.fs.unlink(path.join(this.directory, filename)).catch(() => {});
                    }
                }

                for (const sst of this.sstables) {
                    if (sst.blobBytes === null) {
                        if (this.versionSet.liveBlobIds.size > 0) {
                            // eslint-disable-next-line no-await-in-loop
                            sst.blobBytes = await this._computeSstBlobBytes(sst);
                        } else {
                            sst.blobBytes = {};
                        }
                        const fm = this.versionSet.getFileMeta(sst.id);
                        if (fm) {
                            fm.blobBytes = sst.blobBytes;
                        }
                    }
                }
                this._recomputeBlobLiveBytes();
            } else {
                // Backward compatibility: adopt pre-existing `.blob` and `.sst` files sorted numerically descending
                const sortedBlobs = [...diskBlobFiles.entries()].sort((a, b) => b[0] - a[0]);
                const adoptedBlobIds = [];
                for (const [blobId, blobFilename] of sortedBlobs) {
                    // eslint-disable-next-line no-await-in-loop
                    await this.blobStore.openBlob(path.join(this.directory, blobFilename), blobId);
                    adoptedBlobIds.push(blobId);
                }

                const sortedEntries = [...diskSstFiles.entries()].sort((a, b) => b[0] - a[0]);
                const adoptedIds = [];
                const adoptedMeta = [];

                for (const [id, filename] of sortedEntries) {
                    const sst = new SSTable(
                        path.join(this.directory, filename),
                        id,
                        this.blobStore,
                        this.blockCache,
                        { level: 0 },
                        this.metrics,
                        this.fdCache,
                        this.env
                    );
                    // eslint-disable-next-line no-await-in-loop
                    await sst.open();
                    if (adoptedBlobIds.length > 0) {
                        // eslint-disable-next-line no-await-in-loop
                        sst.blobBytes = await this._computeSstBlobBytes(sst);
                    } else {
                        sst.blobBytes = {};
                    }
                    this.levels[0].push(sst);
                    adoptedIds.push(id);
                    adoptedMeta.push({
                        id,
                        level: 0,
                        fileSize: sst.fileSize,
                        minKey: sst.minKey,
                        maxKey: sst.maxKey,
                        blobBytes: sst.blobBytes
                    });
                }
                this._sortLevels();
                this._rebuildSstablesView();

                if (adoptedIds.length > 0 || adoptedBlobIds.length > 0) {
                    await this.versionSet.adoptLegacyFiles(adoptedIds, adoptedBlobIds, adoptedMeta);
                }
                this._recomputeBlobLiveBytes();
            }

            if (!this.useExternalWal && this._standaloneWal) {
                await this._standaloneWal.open();
                await this.activeMemtable.init();
                this.replayedLocalWalPath = path.resolve(this._standaloneWal.path);
            }
        } catch (err) {
            await this.close().catch(() => {});
            throw err;
        }
    }

    async _awaitCapacityWaiter(bgPromise = null) {
        let resolveWaiter;
        const waiterPromise = new Promise((resolve) => {
            resolveWaiter = resolve;
            this._writeCapacityWaiters.push(resolve);
        });
        if (bgPromise) {
            await Promise.race([waiterPromise, bgPromise]);
        } else {
            await waiterPromise;
        }
        const idx = this._writeCapacityWaiters.indexOf(resolveWaiter);
        if (idx !== -1) {
            this._writeCapacityWaiters.splice(idx, 1);
        }
    }

    _notifyWriteCapacityWaiters() {
        if (this._writeCapacityWaiters.length === 0) {
            return;
        }
        const waiters = this._writeCapacityWaiters;
        this._writeCapacityWaiters = [];
        for (const resolve of waiters) {
            resolve();
        }
    }

    async _waitForImmutableCapacity() {
        while (!this.closed && this.immutableMemtables.length >= this.writeController.maxMemtableCount) {
            if (!this._flushLoopPromise) {
                // eslint-disable-next-line no-await-in-loop
                await this._ensureFlushLoop();
            } else {
                // eslint-disable-next-line no-await-in-loop
                await this._awaitCapacityWaiter(this._flushLoopPromise);
            }
        }
    }

    _clearCompactionBackoffTimer() {
        if (this._compactionBackoffTimer) {
            this.env.clock.clearTimeout(this._compactionBackoffTimer);
            this._compactionBackoffTimer = null;
        }
        if (this._resolveCompactionBackoff) {
            const resolve = this._resolveCompactionBackoff;
            this._resolveCompactionBackoff = null;
            this._compactionBackoffPromise = null;
            resolve();
        }
    }

    _waitForCompactionBackoff(delayMs, retriggerOnFire = false) {
        if (this._compactionBackoffPromise) {
            return this._compactionBackoffPromise;
        }
        const waitMs = Math.max(1, delayMs);
        this._compactionBackoffPromise = new Promise((resolve) => {
            this._resolveCompactionBackoff = resolve;
            this._compactionBackoffTimer = this.env.clock.setTimeout(() => {
                this._compactionBackoffTimer = null;
                this._compactionBackoffPromise = null;
                this._resolveCompactionBackoff = null;
                resolve();
                if (retriggerOnFire && !this.closed) {
                    this.triggerCompaction();
                }
            }, waitMs);
            this._compactionBackoffTimer.unref?.();
        });
        return this._compactionBackoffPromise;
    }

    _buildL0StopFallbackJob() {
        if (this.levels[0].length === 0 || this.levels.length <= 1) {
            return null;
        }
        const inputsSrc = [...this.levels[0]];
        let minKey = null;
        let maxKey = null;
        for (const f of inputsSrc) {
            if (f.minKey !== null && (minKey === null || f.minKey < minKey)) minKey = f.minKey;
            if (f.maxKey !== null && (maxKey === null || f.maxKey > maxKey)) maxKey = f.maxKey;
        }
        const inputsDst = (this.levels[1] || []).filter(
            (f) => minKey === null || maxKey === null || f.minKey === null || f.maxKey === null ||
                !(f.maxKey < minKey || f.minKey > maxKey)
        );
        let isBottomMostLevel = true;
        for (let lower = 2; lower < this.levels.length; lower++) {
            if (this.levels[lower].length > 0) {
                isBottomMostLevel = false;
                break;
            }
        }
        return {
            srcLevel: 0,
            dstLevel: 1,
            inputsSrc,
            inputsDst,
            minKey,
            maxKey,
            isBottomMostLevel,
            isTrivialMove: false
        };
    }

    _hasCompactionWork(reason) {
        if (this.compactionPolicy.pickCompaction(this.levels) !== null) {
            return true;
        }
        if (this._getFragmentedBlobIds().length > 0 && this.sstables.length >= 1) {
            return true;
        }
        if (reason === 'L0_STOP' && this.levels[0].length > 0 && this.levels.length > 1) {
            return true;
        }
        return false;
    }

    _ensureCompactionForStall(reason) {
        if (this.closed) {
            return null;
        }
        if (this._compactionPromise) {
            return this._compactionPromise;
        }
        if (
            this._compactionConsecutiveFailures >= this.compactionMaxConsecutiveFailures &&
            this._lastCompactionError
        ) {
            throw this._lastCompactionError;
        }
        if (!this._hasCompactionWork(reason)) {
            return null;
        }
        if (this._compactionConsecutiveFailures > 0) {
            const remainingMs = this._compactionNextRetryAt - this.env.clock.now();
            if (remainingMs > 0) {
                return this._waitForCompactionBackoff(remainingMs, false);
            }
        }
        this.triggerCompaction({ ignoreBackoff: true });
        if (this._compactionPromise) {
            return this._compactionPromise;
        }
        if (reason === 'L0_STOP') {
            const job = this._buildL0StopFallbackJob();
            if (job) {
                this._runCompactionJob({ mode: 'LEVELED', job, allowRetrigger: true }).catch((err) => {
                    console.error('Background compaction error:', err);
                });
                return this._compactionPromise;
            }
        }
        return null;
    }

    /**
     * Enforce write controller limits (hard stops and slowdowns) and optional I/O rate limiting
     * before accepting incoming mutations.
     * @param {number} [estimatedBytes=0] - Estimated byte payload for rate limiter accounting
     */
    async waitForWriteCapacity(estimatedBytes = 0) {
        while (!this.closed) {
            const check = this.writeController.checkWriteAllowed(this);

            if (!check.allowed) {
                const start = this.writeController._now();
                let bgPromise = null;
                if (check.reason === 'MEMTABLE_STOP') {
                    bgPromise = this._ensureFlushLoop();
                } else {
                    bgPromise = this._ensureCompactionForStall(check.reason);
                    if (!bgPromise) {
                        this.writeController.recordStall(check.category, 0, true);
                        this.metrics.incrementCounter('lsm_write_stall_count');
                        break;
                    }
                }
                // eslint-disable-next-line no-await-in-loop
                await this._awaitCapacityWaiter(bgPromise);
                this.writeController.recordStall(
                    check.category,
                    this.writeController._now() - start,
                    true
                );
                this.metrics.incrementCounter('lsm_write_stall_count');
                continue;
            }

            if (check.waitMs > 0) {
                const start = this.writeController._now();
                // eslint-disable-next-line no-await-in-loop
                await this.writeController._sleep(check.waitMs);
                this.writeController.recordStall(
                    check.category,
                    this.writeController._now() - start,
                    false
                );
                this.metrics.incrementCounter('lsm_write_stall_count');
            }
            break;
        }

        if (!this.closed && this.rateLimiter && estimatedBytes > 0) {
            await this.rateLimiter.request(estimatedBytes);
        }
    }

    /**
     * Synchronously freeze the active memtable (if non-empty), enqueue it as immutable,
     * and swap in a fresh mutable active memtable so concurrent writes never race with flushing.
     * @returns {MemTable|null} The frozen memtable, or null if active memtable was empty
     */
    freezeActiveMemtable() {
        if (this.activeMemtable.isEmpty()) {
            return null;
        }
        const frozen = this.activeMemtable;
        frozen.freeze();
        this.immutableMemtables.push(frozen);
        this.activeMemtable = this._createActiveMemtable();
        return frozen;
    }

    /**
     * Synchronously apply entries already durably written to an external UnifiedWal.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     */
    applyExternalBatchSync(entries) {
        this.activeMemtable.applyBatch(entries);
        if (entries && entries.length > 0) {
            this.metrics.incrementCounter('lsm_batch_total');
            let puts = 0;
            let dels = 0;
            for (const entry of entries) {
                if (entry.type === 'del') {
                    dels += 1;
                } else {
                    puts += 1;
                }
            }
            if (puts > 0) this.metrics.incrementCounter('lsm_put_total', puts);
            if (dels > 0) this.metrics.incrementCounter('lsm_delete_total', dels);
        }
    }

    /**
     * Synchronously remove exact staged entries from `activeMemtable` and any non-flushing
     * `immutableMemtables` when an external `UnifiedWal` durability wait fails.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     * @returns {{ removedCount: number, allRemoved: boolean }}
     */
    rollbackExternalBatchSync(entries) {
        if (!entries || entries.length === 0) {
            return { removedCount: 0, allRemoved: true };
        }
        const uniqueKeys = new Set(entries.map((entry) => entry.key));
        let removedCount = this.activeMemtable.rollbackBatch(entries);
        let removedImmutable = false;

        for (let i = this.immutableMemtables.length - 1; i >= 0; i--) {
            const imm = this.immutableMemtables[i];
            // Never mutate a frozen memtable while SSTableBuilder is iterating it;
            // abortedCommitTs filtering ensures flushing/flushed entries stay invisible.
            if (imm === this._flushingMemtable) {
                continue;
            }
            removedCount += imm.rollbackBatch(entries, { allowFrozen: true });
            if (imm.isEmpty() && !imm.pendingLocalWal) {
                this.immutableMemtables.splice(i, 1);
                removedImmutable = true;
            }
        }
        if (removedImmutable) {
            this._notifyWriteCapacityWaiters();
        }

        return {
            removedCount,
            allRemoved: removedCount >= uniqueKeys.size
        };
    }

    _estimateEntriesBytes(entries) {
        let total = 0;
        for (const entry of entries) {
            total += Buffer.byteLength(entry.key);
            if (entry.type === 'put' && entry.value !== undefined) {
                total += binaryEncode(entry.value).length;
            } else {
                total += 8;
            }
        }
        return total;
    }

    /**
     * Insert or update a key/value pair.
     * @param {string} key
     * @param {any} value
     */
    async put(key, value) {
        const start = this.env.clock.hrtimeMs();
        try {
            const estimatedBytes = this.rateLimiter
                ? Buffer.byteLength(key) + (value !== undefined ? binaryEncode(value).length : 0)
                : 0;
            await this.waitForWriteCapacity(estimatedBytes);
            this._inFlightWrites += 1;
            try {
                // Log to standalone WAL before mutating activeMemtable so a concurrent freeze
                // cannot invalidate the target memtable while awaiting disk sync.
                if (!this.useExternalWal && this._standaloneWal) {
                    await this._standaloneWal.append({ type: 'put', key, value });
                }
                this.activeMemtable.applyPut(key, value);
            } finally {
                this._inFlightWrites -= 1;
            }
            await this.checkFlush();
        } finally {
            this.metrics.incrementCounter('lsm_put_total');
            this.metrics.recordLatency('lsm_put_latency_ms', this.env.clock.hrtimeMs() - start);
        }
    }

    /**
     * Write a delete tombstone for `key`.
     * @param {string} key
     */
    async delete(key) {
        try {
            const estimatedBytes = this.rateLimiter ? (Buffer.byteLength(key) + 8) : 0;
            await this.waitForWriteCapacity(estimatedBytes);
            this._inFlightWrites += 1;
            try {
                if (!this.useExternalWal && this._standaloneWal) {
                    await this._standaloneWal.append({ type: 'del', key, value: null });
                }
                this.activeMemtable.applyDelete(key);
            } finally {
                this._inFlightWrites -= 1;
            }
            await this.checkFlush();
        } finally {
            this.metrics.incrementCounter('lsm_delete_total');
        }
    }

    /**
     * Apply an atomic batch of put/del entries.
     * @param {Array<{ type: 'put'|'del', key: string, value?: any }>} entries
     */
    async batch(entries) {
        if (!entries || entries.length === 0) return;
        const start = this.env.clock.hrtimeMs();
        try {
            const estimatedBytes = this.rateLimiter ? this._estimateEntriesBytes(entries) : 0;
            await this.waitForWriteCapacity(estimatedBytes);
            this._inFlightWrites += 1;
            try {
                if (!this.useExternalWal && this._standaloneWal) {
                    await this._standaloneWal.appendBatch(entries);
                }
                this.activeMemtable.applyBatch(entries);
            } finally {
                this._inFlightWrites -= 1;
            }
            await this.checkFlush();
        } finally {
            this.metrics.incrementCounter('lsm_batch_total');
            let puts = 0;
            let dels = 0;
            for (const entry of entries) {
                if (entry.type === 'del') {
                    dels += 1;
                } else {
                    puts += 1;
                }
            }
            if (puts > 0) this.metrics.incrementCounter('lsm_put_total', puts);
            if (dels > 0) this.metrics.incrementCounter('lsm_delete_total', dels);
            this.metrics.recordLatency('lsm_put_latency_ms', this.env.clock.hrtimeMs() - start);
        }
    }

    /**
     * Point-lookup a key across activeMemtable, immutableMemtables (newest to oldest),
     * and ref-counted SSTables (newest to oldest).
     * @param {string} key
     * @returns {Promise<any>} The stored value, or null if absent or deleted
     */
    async get(key) {
        const start = this.env.clock.hrtimeMs();
        try {
            const activeVal = this.activeMemtable.get(key);
            if (activeVal !== undefined) {
                if (activeVal && activeVal._type === 'DEL') return null;
                return activeVal;
            }

            for (let i = this.immutableMemtables.length - 1; i >= 0; i--) {
                const immVal = this.immutableMemtables[i].get(key);
                if (immVal !== undefined) {
                    if (immVal && immVal._type === 'DEL') return null;
                    return immVal;
                }
            }

            // Snapshot candidate SSTables using key ranges: all overlapping L0 files plus
            // at most one binary-searched SSTable per non-overlapping L1+ level.
            const candidates = [];
            for (const sst of this.levels[0]) {
                if (
                    sst.minKey === null ||
                    sst.maxKey === null ||
                    (key >= sst.minKey && key <= sst.maxKey)
                ) {
                    candidates.push(sst);
                }
            }
            for (let lvl = 1; lvl < this.levels.length; lvl++) {
                const match = findFileForKey(this.levels[lvl], key);
                if (match) {
                    candidates.push(match);
                }
            }

            const blobSnapshot = this.blobStore.acquireAll();
            for (const sst of candidates) {
                sst.acquire();
            }

            try {
                for (const sst of candidates) {
                    // eslint-disable-next-line no-await-in-loop
                    const val = await sst.get(key, { resolveBlobs: true, blobSnapshot });
                    if (val !== undefined) {
                        if (val && val._type === 'DEL') return null;
                        return val;
                    }
                }
                return null;
            } finally {
                for (const sst of candidates) {
                    sst.release();
                }
                this.blobStore.releaseAll(blobSnapshot);
            }
        } finally {
            this.metrics.incrementCounter('lsm_get_total');
            this.metrics.recordLatency('lsm_get_latency_ms', this.env.clock.hrtimeMs() - start);
        }
    }

    /**
     * Freeze the active memtable and flush to disk if its approximate size exceeds the threshold.
     */
    async checkFlush() {
        if (this.activeMemtable.size < this.memtableSize) {
            return;
        }
        if (this.immutableMemtables.length >= this.writeController.maxMemtableCount) {
            await this._waitForImmutableCapacity();
        }
        if (this.activeMemtable.size >= this.memtableSize) {
            this.freezeActiveMemtable();
        }
        if (this.immutableMemtables.length > 0) {
            await this._ensureFlushLoop();
        }
    }

    _ensureFlushLoop() {
        if (this._flushLoopPromise) {
            return this._flushLoopPromise;
        }

        this.flushing = true;
        this._flushLoopPromise = (async () => {
            try {
                while (this.immutableMemtables.length > 0) {
                    // Always flush oldest immutable memtable first so higher SSTable IDs remain strictly newer
                    const target = this.immutableMemtables[0];
                    // eslint-disable-next-line no-await-in-loop
                    await this._flushSingleImmutable(target);
                }
            } finally {
                this.flushing = false;
                this._flushLoopPromise = null;
                this._notifyWriteCapacityWaiters();
            }

            if (this.immutableMemtables.length > 0) {
                return this._ensureFlushLoop();
            }
        })();

        return this._flushLoopPromise;
    }

    *_iterateMemtableForFlush(frozenMemtable) {
        if (!this.isCommitAborted) {
            yield* frozenMemtable.iterator();
            return;
        }
        for (const entry of frozenMemtable.iterator()) {
            const { txId, isVersioned } = decodeVersionedKey(entry.key);
            if (isVersioned && this.isCommitAborted(txId)) {
                continue;
            }
            yield entry;
        }
    }

    async _flushSingleImmutable(frozenMemtable) {
        const flushStart = this.env.clock.hrtimeMs();
        this._flushingMemtable = frozenMemtable;
        try {
            const id = this.versionSet.allocateId();
            const filename = formatSstFilename(id);
            const sstPath = path.join(this.directory, filename);

            const allocateBlobFile = () => {
                const blobId = this.versionSet.allocateBlobId();
                const blobPath = path.join(this.directory, formatBlobFilename(blobId));
                return { id: blobId, filePath: blobPath };
            };

            const buildResult = (await SSTableBuilder.build(this._iterateMemtableForFlush(frozenMemtable), sstPath, {
                enableValueSeparation: this.enableValueSeparation,
                minBlobSize: this.minBlobSize,
                enableBlobCompression: this.enableBlobCompression,
                blockSize: this.blockSize,
                bloomBitsPerKey: this.bloomFilterBitsPerKey,
                compression: this.compressionConfig.compression,
                compressionLevel: this.compressionConfig.compressionLevel,
                minCompressionRatio: this.compressionConfig.minCompressionRatio,
                allocateBlobFile,
                env: this.env
            })) || {};

            if ((buildResult.entryCount ?? 0) === 0) {
                if (buildResult.blobPath) {
                    await this.env.fs.unlink(buildResult.blobPath).catch(() => {});
                }
                await this.env.fs.unlink(sstPath).catch(() => {});
                const idx = this.immutableMemtables.indexOf(frozenMemtable);
                if (idx !== -1) {
                    this.immutableMemtables.splice(idx, 1);
                }
                this._notifyWriteCapacityWaiters();
                if (frozenMemtable.pendingLocalWal) {
                    await frozenMemtable.truncateAndClosePendingLocalWal();
                } else if (!this.useExternalWal && this._standaloneWal) {
                    await this._maybeTruncateStandaloneWal();
                }
                return;
            }

            const blobId = buildResult.blobId ?? null;
            const blobPath = buildResult.blobPath ?? null;
            let newBlob = null;
            let sst = null;

            try {
                if (blobId !== null && blobPath) {
                    newBlob = new BlobFile(blobPath, blobId, this.fdCache, { env: this.env });
                    await newBlob.open();
                }

                const sstMeta = {
                    id,
                    level: 0,
                    fileSize: buildResult.fileSize ?? 0,
                    minKey: buildResult.minKey ?? null,
                    maxKey: buildResult.maxKey ?? null,
                    blobBytes: buildResult.referencedBlobBytes ? { ...buildResult.referencedBlobBytes } : {}
                };
                sst = new SSTable(sstPath, id, this.blobStore, this.blockCache, sstMeta, this.metrics, this.fdCache, this.env);
                await sst.open();
                sstMeta.fileSize = sst.fileSize;
                sstMeta.minKey = sst.minKey;
                sstMeta.maxKey = sst.maxKey;

                await this.versionSet.recordAdd(id, blobId, sstMeta);
            } catch (err) {
                if (sst) {
                    await sst.close().catch(() => {});
                }
                if (newBlob) {
                    await newBlob.close().catch(() => {});
                }
                if (blobPath) {
                    await this.env.fs.unlink(blobPath).catch(() => {});
                }
                await this.env.fs.unlink(sstPath).catch(() => {});
                throw err;
            }

            // Register `.blob` handle before publishing SSTable so concurrent readers never see dangling pointers.
            if (newBlob) {
                this.blobStore.register(newBlob);
                const liveBytes = sst.blobBytes?.[blobId] ?? Math.max(0, newBlob.fileSize - BLOB_HEADER_SIZE);
                this._blobLiveBytes.set(blobId, liveBytes);
            }

            // Publish SSTable before removing the frozen memtable so concurrent reads never see a gap
            this.levels[0].unshift(sst);
            if (this.levels[0].length > 1 && this.levels[0][0].id < this.levels[0][1].id) {
                this.levels[0].sort((a, b) => b.id - a.id);
            }
            this._rebuildSstablesView();

            const idx = this.immutableMemtables.indexOf(frozenMemtable);
            if (idx !== -1) {
                this.immutableMemtables.splice(idx, 1);
            }
            this._notifyWriteCapacityWaiters();

            this.metrics.incrementCounter('lsm_flush_count');
            const flushedBytes = sst.fileSize + (newBlob ? newBlob.fileSize : 0);
            if (flushedBytes > 0) {
                this.metrics.incrementCounter('lsm_flush_bytes_written', flushedBytes);
            }
            this.metrics.recordLatency('lsm_flush_duration_ms', this.env.clock.hrtimeMs() - flushStart);

            if (this.rateLimiter && (buildResult.fileSize ?? 0) > 0) {
                await this.rateLimiter.request(buildResult.fileSize);
            }

            if (frozenMemtable.pendingLocalWal) {
                await frozenMemtable.truncateAndClosePendingLocalWal();
            } else if (!this.useExternalWal && this._standaloneWal) {
                await this._maybeTruncateStandaloneWal();
            }

            this.triggerCompaction();
        } finally {
            if (this._flushingMemtable === frozenMemtable) {
                this._flushingMemtable = null;
            }
        }
    }

    async _maybeTruncateStandaloneWal() {
        if (this.useExternalWal || !this._standaloneWal) {
            return;
        }
        // Only truncate standalone memtable.log when zero unflushed entries exist anywhere
        await this._standaloneWal.truncateIf(
            () => this.immutableMemtables.length === 0 && this.activeMemtable.isEmpty() && this._inFlightWrites === 0
        );
    }

    /**
     * Flush only this LSM tree's active and immutable memtables to SSTables.
     * Never truncates an external UnifiedWal.
     */
    async flushLocal() {
        if (this.immutableMemtables.length >= this.writeController.maxMemtableCount) {
            await this._waitForImmutableCapacity();
        }
        this.freezeActiveMemtable();
        if (this.immutableMemtables.length > 0) {
            await this._ensureFlushLoop();
        }
        if (this.activeMemtable.isEmpty() && this.immutableMemtables.length === 0) {
            if (this.activeMemtable.pendingLocalWal) {
                await this.activeMemtable.truncateAndClosePendingLocalWal();
            } else {
                await this._maybeTruncateStandaloneWal();
            }
        }
    }

    /**
     * Force a checkpoint. When managed by an open UnifiedWal, delegates to `checkpointAll()`
     * so all registered LSMs flush before `unified.log` is truncated.
     */
    async checkpoint() {
        if (this.externalWal && this.externalWal.state === 'OPEN') {
            await this.externalWal.checkpointAll();
            return;
        }
        await this.flushLocal();
    }

    /**
     * Flush this individual LSM's memtables to disk (used by UnifiedWal coordination).
     */
    async flush() {
        await this.flushLocal();
    }

    /**
     * Trigger asynchronous background leveled compaction (including targeted blob-GC under leveled compaction).
     * @param {Object} [options={}]
     * @param {boolean} [options.ignoreBackoff=false] - Bypass retry delay check when driven by write-stall loop
     */
    triggerCompaction(options = {}) {
        const ignoreBackoff = Boolean(options?.ignoreBackoff);
        if (this.closed || this.compacting || this._retiringBlobs) {
            return;
        }
        if (!ignoreBackoff && this._compactionConsecutiveFailures > 0) {
            if (this._compactionConsecutiveFailures >= this.compactionMaxConsecutiveFailures) {
                return;
            }
            const remainingMs = this._compactionNextRetryAt - this.env.clock.now();
            if (remainingMs > 0) {
                this._waitForCompactionBackoff(remainingMs, true);
                return;
            }
        }
        const job = this.compactionPolicy.pickCompaction(this.levels) ?? this._pickBlobGcCompaction();
        if (job) {
            this._runCompactionJob({ mode: 'LEVELED', job, allowRetrigger: true }).catch((err) => {
                console.error('Background compaction error:', err);
            });
            return;
        }
        if (this._getUnreferencedLiveBlobIds().length > 0) {
            this._retireUnreferencedBlobs().catch((err) => {
                console.error('Background blob GC retirement error:', err);
            });
        }
    }

    /**
     * Execute one pending leveled compaction step (L0 -> L1 or Ln -> Ln+1, or blob-GC compaction),
     * returning `true` if a compaction ran or `false` when all levels and blobs are within budget.
     * @returns {Promise<boolean>}
     */
    async compactLevel() {
        if (this.closed) {
            throw new Error('Cannot compact a closed LSMTree');
        }
        while (this._compactionPromise || this._flushLoopPromise) {
            if (this._compactionPromise) {
                // eslint-disable-next-line no-await-in-loop
                await this._compactionPromise;
            }
            if (this._flushLoopPromise) {
                // eslint-disable-next-line no-await-in-loop
                await this._flushLoopPromise;
            }
        }
        await this._retireUnreferencedBlobs();
        // A background compaction may have started while awaiting flush drain or blob retirement.
        while (this._compactionPromise || this._flushLoopPromise) {
            if (this._compactionPromise) {
                // eslint-disable-next-line no-await-in-loop
                await this._compactionPromise;
            }
            if (this._flushLoopPromise) {
                // eslint-disable-next-line no-await-in-loop
                await this._flushLoopPromise;
            }
        }
        if (this.closed) {
            return false;
        }
        const job = this.compactionPolicy.pickCompaction(this.levels) ?? this._pickBlobGcCompaction();
        if (!job) {
            return false;
        }
        await this._runCompactionJob({ mode: 'LEVELED', job, allowRetrigger: false });
        return true;
    }

    /**
     * Run compaction across the LSM tree.
     * By default runs a full major compaction merging all live SSTables to L1 (reclaiming
     * bottommost tombstones and fragmented `.blob` files). Pass `{ leveled: true }` to drain
     * all pending leveled compaction steps (L0..L6) instead.
     * @param {Object} [options]
     * @param {boolean} [options.forceBlobGc=false] - Force rewriting all live `.blob` files even below fragmentation thresholds
     * @param {boolean} [options.leveled=false] - Run pending leveled compaction steps instead of single-file major compaction
     * @param {boolean} [options.forceTombstoneGc=false] - Force single-SSTable major compaction to reclaim expired tombstones
     */
    async compact(options = {}) {
        const { forceBlobGc = false, leveled = false, forceTombstoneGc = false } = options;
        if (this.closed) {
            throw new Error('Cannot compact a closed LSMTree');
        }
        while (this._compactionPromise) {
            // eslint-disable-next-line no-await-in-loop
            await this._compactionPromise;
        }
        if (leveled) {
            // eslint-disable-next-line no-await-in-loop
            while (!this.closed && await this.compactLevel()) {
                // Drain cascading level transitions sequentially
            }
            return;
        }
        const hasFragmentedBlobs = forceBlobGc || this._getFragmentedBlobIds().length > 0;
        const hasLegacySstables = this.sstables.some(
            (t) =>
                (t.formatVersion ?? 1) < SSTABLE_CURRENT_FORMAT_VERSION ||
                (t.formatFlags & SSTABLE_FLAG_BLOOM_V2) === 0
        );
        const hasAbortedCommits = Boolean(this.getAbortedCommitTs && this.getAbortedCommitTs().length > 0);
        const minTables = (
            this.getSafeGcTs ||
            hasAbortedCommits ||
            hasFragmentedBlobs ||
            hasLegacySstables ||
            this.tombstoneRetentionMs > 0 ||
            forceTombstoneGc
        ) ? 1 : 2;
        if (this.sstables.length < minTables) {
            return;
        }
        await this._runCompactionJob({ mode: 'MAJOR', minTables, allowRetrigger: false, forceBlobGc });
    }

    _runCompactionJob({ mode, job = null, minTables = 1, allowRetrigger = false, forceBlobGc = false }) {
        this.compacting = true;

        this._compactionPromise = (async () => {
            const compactionStart = this.env.clock.hrtimeMs();
            let shouldRetrigger = false;

            try {
                // Drain any in-flight flush before snapshotting SSTables and live blobs
                // so post-compaction flushes always carry strictly higher IDs and never collide.
                while (this._flushLoopPromise) {
                    // eslint-disable-next-line no-await-in-loop
                    await this._flushLoopPromise;
                }

                if (this.closed) {
                    return;
                }

                let activeJob = job;
                if (mode === 'LEVELED') {
                    // Re-evaluate after flush drain so any newly arrived L0 files are accounted for.
                    activeJob = this.compactionPolicy.pickCompaction(this.levels) ?? activeJob;
                    if (!activeJob || activeJob.inputsSrc.length === 0) {
                        return;
                    }
                    // Trivial move: promote a single non-overlapping SSTable down one level without rewriting
                    // unless it references a fragmented blob file that needs GC.
                    const fragmentedSetForMove = new Set(this._getFragmentedBlobIds());
                    const movedReferencesFragmentedBlob = activeJob.isTrivialMove && activeJob.inputsSrc[0]?.blobBytes &&
                        Object.entries(activeJob.inputsSrc[0].blobBytes).some(
                            ([bIdStr, bytes]) => bytes > 0 && fragmentedSetForMove.has(Number(bIdStr))
                        );
                    if (activeJob.isTrivialMove && !movedReferencesFragmentedBlob) {
                        const moved = activeJob.inputsSrc[0];
                        const movedMeta = {
                            id: moved.id,
                            level: activeJob.dstLevel,
                            fileSize: moved.fileSize,
                            minKey: moved.minKey,
                            maxKey: moved.maxKey,
                            blobBytes: moved.blobBytes ?? {}
                        };
                        await this.versionSet.recordCompaction([moved.id], [moved.id], [], [], [movedMeta]);

                        this.levels[activeJob.srcLevel] = this.levels[activeJob.srcLevel].filter(t => t !== moved);
                        moved.level = activeJob.dstLevel;
                        this.levels[activeJob.dstLevel].push(moved);
                        this._sortLevels();
                        this._rebuildSstablesView();
                        this.lastCompactionTombstonesDropped = 0;
                        this.lastCompactionTombstonesPreserved = 0;
                        this.compactionsWithTombstoneGc += 1;
                        this.metrics.incrementCounter('lsm_compaction_count');
                        this.metrics.recordLatency('lsm_compaction_duration_ms', this.env.clock.hrtimeMs() - compactionStart);

                        this._compactionConsecutiveFailures = 0;
                        this._lastCompactionError = null;
                        this._compactionNextRetryAt = 0;
                        this._clearCompactionBackoffTimer();

                        shouldRetrigger = allowRetrigger && !this.closed && (
                            this.compactionPolicy.pickCompaction(this.levels) !== null ||
                            this._getFragmentedBlobIds().length > 0 ||
                            this._getUnreferencedLiveBlobIds().length > 0
                        );
                        return;
                    }
                } else if (this.sstables.length < minTables) {
                    return;
                }

                const isLeveled = mode === 'LEVELED';
                const dstLevel = isLeveled
                    ? activeJob.dstLevel
                    : Math.min(1, this.compactionPolicy.maxLevels - 1);
                const isBottomMostLevel = isLeveled ? activeJob.isBottomMostLevel : true;
                const tablesToCompact = isLeveled
                    ? [...activeJob.inputsSrc, ...activeJob.inputsDst]
                    : [...this.sstables];
                const files = tablesToCompact.map(t => t.filePath);
                const deletedIds = tablesToCompact.map(t => t.id);

                const preCompactionBlobIds = new Set(this.versionSet.liveBlobIds);
                const fragmentedSet = new Set(
                    forceBlobGc ? preCompactionBlobIds : this._getFragmentedBlobIds(preCompactionBlobIds)
                );
                const inputReferencedBlobIds = new Set();
                for (const sst of tablesToCompact) {
                    if (sst.blobBytes) {
                        for (const [bIdStr, bytes] of Object.entries(sst.blobBytes)) {
                            if (bytes > 0) {
                                inputReferencedBlobIds.add(Number(bIdStr));
                            }
                        }
                    }
                }
                const gcBlobIds = isLeveled
                    ? [...inputReferencedBlobIds].filter((bId) => preCompactionBlobIds.has(bId) && fragmentedSet.has(bId))
                    : (forceBlobGc ? [...preCompactionBlobIds] : this._getFragmentedBlobIds(preCompactionBlobIds));
                const gcBlobFiles = gcBlobIds
                    .map((blobId) => {
                        const blobFile = this.blobStore.get(blobId);
                        return blobFile ? { id: blobId, filePath: blobFile.filePath } : null;
                    })
                    .filter(Boolean);

                const compactionBlobId = (this.enableValueSeparation && gcBlobFiles.length > 0)
                    ? this.versionSet.allocateBlobId()
                    : null;
                const compactionBlobPath = compactionBlobId !== null
                    ? path.join(this.directory, formatBlobFilename(compactionBlobId))
                    : null;

                const singleId = isLeveled ? null : this.versionSet.allocateId();
                const singleOutput = singleId !== null
                    ? path.join(this.directory, formatSstFilename(singleId))
                    : null;
                const stagingPrefix = isLeveled
                    ? `compact_${this.env.clock.now()}_${this.env.rng.randomBytes(3).toString('hex')}`
                    : null;
                const safeGcTs = this.getSafeGcTs ? this.getSafeGcTs() : null;
                const abortedCommitTs = this.getAbortedCommitTs ? this.getAbortedCommitTs() : [];

                const workerResult = await this._runCompactionWorker({
                    files,
                    output: singleOutput,
                    outputDir: this.directory,
                    stagingPrefix,
                    targetFileSizeBytes: isLeveled ? this.compactionPolicy.targetFileSizeBytes : 0,
                    isBottomMostLevel,
                    safeGcTs,
                    abortedCommitTs,
                    tombstoneRetentionMs: this.tombstoneRetentionMs,
                    nowMs: this._now(),
                    enableValueSeparation: this.enableValueSeparation,
                    minBlobSize: this.minBlobSize,
                    enableBlobCompression: this.enableBlobCompression,
                    blockSize: this.blockSize,
                    bloomBitsPerKey: this.bloomFilterBitsPerKey,
                    compression: this.compressionConfig.compression,
                    compressionLevel: this.compressionConfig.compressionLevel,
                    minCompressionRatio: this.compressionConfig.minCompressionRatio,
                    gcBlobFiles,
                    newBlobId: compactionBlobId,
                    newBlobPath: compactionBlobPath
                });

                const cleanupProducedArtifacts = async (producedFiles, openedSsts, newBlob) => {
                    for (const s of openedSsts) {
                        // eslint-disable-next-line no-await-in-loop
                        await s.close().catch(() => {});
                    }
                    if (newBlob) {
                        await newBlob.close().catch(() => {});
                    }
                    for (const f of producedFiles) {
                        // eslint-disable-next-line no-await-in-loop
                        await this.env.fs.unlink(f).catch(() => {});
                    }
                    if (workerResult?.blobPath) {
                        await this.env.fs.unlink(workerResult.blobPath).catch(() => {});
                    }
                };

                if (this.closed) {
                    const leftovers = [];
                    if (singleOutput) leftovers.push(singleOutput);
                    if (Array.isArray(workerResult?.outputs)) {
                        for (const o of workerResult.outputs) {
                            leftovers.push(o.stagedPath);
                        }
                    }
                    await cleanupProducedArtifacts(leftovers, [], null);
                    return;
                }

                // Finalize produced SSTable paths & metadata
                const finalizedOutputs = [];
                if (Array.isArray(workerResult?.outputs)) {
                    for (const out of workerResult.outputs) {
                        const newId = this.versionSet.allocateId();
                        const finalPath = path.join(this.directory, formatSstFilename(newId));
                        // eslint-disable-next-line no-await-in-loop
                        await this.env.fs.rename(out.stagedPath, finalPath);
                        finalizedOutputs.push({
                            id: newId,
                            filePath: finalPath,
                            meta: {
                                id: newId,
                                level: dstLevel,
                                fileSize: out.fileSize ?? 0,
                                minKey: out.minKey ?? null,
                                maxKey: out.maxKey ?? null,
                                blobBytes: out.blobBytes ? { ...out.blobBytes } : {}
                            }
                        });
                    }
                    if (finalizedOutputs.length > 0) {
                        await fsyncDirectory(this.directory, this.env);
                    }
                } else if (workerResult?.entryCount === 0) {
                    // Drop empty SSTable produced when bottommost GC reclaims every remaining tombstone
                    if (singleOutput) {
                        await this.env.fs.unlink(singleOutput).catch(() => {});
                    }
                } else {
                    finalizedOutputs.push({
                        id: singleId,
                        filePath: singleOutput,
                        meta: {
                            id: singleId,
                            level: dstLevel,
                            fileSize: workerResult?.fileSize ?? 0,
                            minKey: workerResult?.minKey ?? null,
                            maxKey: workerResult?.maxKey ?? null,
                            blobBytes: workerResult?.referencedBlobBytes
                                ? { ...workerResult.referencedBlobBytes }
                                : {}
                        }
                    });
                }

                let newBlob = null;
                const newSsts = [];
                const finalFilePaths = finalizedOutputs.map(o => o.filePath);

                try {
                    if (workerResult?.blobId !== null && workerResult?.blobId !== undefined && workerResult?.blobPath) {
                        newBlob = new BlobFile(workerResult.blobPath, workerResult.blobId, this.fdCache, { env: this.env });
                        await newBlob.open();
                    }
                    for (const out of finalizedOutputs) {
                        const sst = new SSTable(
                            out.filePath,
                            out.id,
                            this.blobStore,
                            this.blockCache,
                            out.meta,
                            this.metrics,
                            this.fdCache,
                            this.env
                        );
                        // eslint-disable-next-line no-await-in-loop
                        await sst.open();
                        out.meta.fileSize = sst.fileSize;
                        out.meta.minKey = sst.minKey;
                        out.meta.maxKey = sst.maxKey;
                        newSsts.push(sst);
                    }
                } catch (err) {
                    await cleanupProducedArtifacts(finalFilePaths, newSsts, newBlob);
                    throw err;
                }

                const compactedSet = new Set(tablesToCompact);
                const survivingBlobBytes = new Map();
                for (const sst of this.sstables) {
                    if (compactedSet.has(sst) || !sst.blobBytes) continue;
                    for (const [bIdStr, bytes] of Object.entries(sst.blobBytes)) {
                        const bId = Number(bIdStr);
                        if (Number.isSafeInteger(bId) && bId > 0 && bytes > 0) {
                            survivingBlobBytes.set(bId, (survivingBlobBytes.get(bId) || 0) + bytes);
                        }
                    }
                }
                for (const newSst of newSsts) {
                    if (!newSst.blobBytes) continue;
                    for (const [bIdStr, bytes] of Object.entries(newSst.blobBytes)) {
                        const bId = Number(bIdStr);
                        if (Number.isSafeInteger(bId) && bId > 0 && bytes > 0) {
                            survivingBlobBytes.set(bId, (survivingBlobBytes.get(bId) || 0) + bytes);
                        }
                    }
                }

                const addedBlobIds = workerResult?.blobId !== null && workerResult?.blobId !== undefined
                    ? [workerResult.blobId]
                    : [];
                const deletedBlobIds = [];
                for (const blobId of preCompactionBlobIds) {
                    if ((survivingBlobBytes.get(blobId) || 0) === 0) {
                        deletedBlobIds.push(blobId);
                    }
                }

                const addedIds = finalizedOutputs.map(o => o.id);
                const addedMeta = finalizedOutputs.map(o => o.meta);

                try {
                    // Persist COMPACT edit in LSM_MANIFEST before retiring or unlinking old SSTables/BlobFiles
                    await this.versionSet.recordCompaction(
                        addedIds,
                        deletedIds,
                        addedBlobIds,
                        deletedBlobIds,
                        addedMeta
                    );
                } catch (err) {
                    await cleanupProducedArtifacts(finalFilePaths, newSsts, newBlob);
                    throw err;
                }

                if (newBlob) {
                    this.blobStore.register(newBlob);
                }

                for (let lvl = 0; lvl < this.levels.length; lvl++) {
                    this.levels[lvl] = this.levels[lvl].filter(t => !compactedSet.has(t));
                }
                for (const newSst of newSsts) {
                    this.levels[dstLevel].push(newSst);
                }
                this._sortLevels();
                this._rebuildSstablesView();
                this._recomputeBlobLiveBytes();

                const tombstonesDropped = workerResult?.tombstonesDropped ?? 0;
                const tombstonesPreserved = workerResult?.tombstonesPreserved ?? 0;
                this.tombstonesDroppedTotal += tombstonesDropped;
                this.tombstonesPreservedTotal += tombstonesPreserved;
                this.lastCompactionTombstonesDropped = tombstonesDropped;
                this.lastCompactionTombstonesPreserved = tombstonesPreserved;
                this.compactionsWithTombstoneGc += 1;

                let compactionBytes = workerResult?.blobSize ?? 0;
                for (const out of finalizedOutputs) {
                    compactionBytes += out.meta?.fileSize ?? 0;
                }
                this.metrics.incrementCounter('lsm_compaction_count');
                if (compactionBytes > 0) {
                    this.metrics.incrementCounter('lsm_compaction_bytes_written', compactionBytes);
                }
                if (tombstonesDropped > 0) {
                    this.metrics.incrementCounter('lsm_tombstones_dropped_total', tombstonesDropped);
                }
                this.metrics.recordLatency('lsm_compaction_duration_ms', this.env.clock.hrtimeMs() - compactionStart);

                if (this.rateLimiter && !this.closed && compactionBytes > 0) {
                    await this.rateLimiter.request(compactionBytes);
                }

                // Retire old SSTables and unreferenced BlobFiles via ref-counting so active readers never hit EBADF
                const immediateCleanups = [];
                for (const oldSst of tablesToCompact) {
                    const deletionPromise = oldSst.markForDeletion();
                    if (oldSst.refCount === 0) {
                        immediateCleanups.push(deletionPromise);
                    } else {
                        const entry = { sst: oldSst, promise: deletionPromise };
                        this._pendingDeletions.add(entry);
                        deletionPromise.finally(() => {
                            this._pendingDeletions.delete(entry);
                        });
                    }
                }
                if (deletedBlobIds.length > 0) {
                    immediateCleanups.push(this.blobStore.retireBlobs(deletedBlobIds));
                }
                if (immediateCleanups.length > 0) {
                    await Promise.all(immediateCleanups);
                }

                this._compactionConsecutiveFailures = 0;
                this._lastCompactionError = null;
                this._compactionNextRetryAt = 0;
                this._clearCompactionBackoffTimer();

                shouldRetrigger = allowRetrigger && !this.closed && (
                    this.compactionPolicy.pickCompaction(this.levels) !== null ||
                    this._getFragmentedBlobIds().length > 0 ||
                    this._getUnreferencedLiveBlobIds().length > 0
                );
            } catch (err) {
                if (!this.closed) {
                    this._compactionConsecutiveFailures += 1;
                    this._lastCompactionError = err;
                    const delayMs = Math.min(
                        this.compactionBackoffMaxMs,
                        this.compactionBackoffBaseMs * (2 ** (this._compactionConsecutiveFailures - 1))
                    );
                    this._compactionNextRetryAt = this.env.clock.now() + delayMs;
                }
                throw err;
            } finally {
                this.compacting = false;
                this.activeWorker = null;
                this._compactionPromise = null;
                this._notifyWriteCapacityWaiters();
            }

            if (shouldRetrigger) {
                this.triggerCompaction();
            }
        })();

        return this._compactionPromise;
    }

    async _runCompactionWorker(taskPayload) {
        if (this.env.isSimulated) {
            return executeCompactionTask(taskPayload, this.env);
        }

        let Worker;
        try {
            ({ Worker } = await import('worker_threads'));
        } catch (err) {
            throw new Error(`Failed to load worker_threads for compaction: ${err.message}`);
        }

        const __dirname = path.dirname(fileURLToPath(import.meta.url));
        const workerPath = path.join(__dirname, 'compactionWorker.js');

        return new Promise((resolve, reject) => {
            let worker;
            try {
                worker = new Worker(workerPath);
            } catch (err) {
                reject(err);
                return;
            }

            this.activeWorker = worker;
            let settled = false;

            const finish = (err, result = null) => {
                if (settled) return;
                settled = true;
                if (this.activeWorker === worker) {
                    this.activeWorker = null;
                }
                worker.terminate().catch(() => {}).finally(() => {
                    if (err) {
                        reject(err);
                    } else {
                        resolve(result);
                    }
                });
            };

            worker.on('message', (msg) => {
                if (msg && msg.status === 'done') {
                    finish(null, msg);
                } else if (msg?.errorName === 'CorruptionError' && msg.corruption) {
                    const c = msg.corruption;
                    console.error(
                        `[LSMTree] Compaction aborted due to SSTable corruption in ${c.file} ` +
                        `(${c.section} at offset ${c.blockOffset}): ${msg.error}. ` +
                        'Manual recovery required: restore from backup or isolate corrupted SSTable.'
                    );
                    const err = new CorruptionError(c.file, c.blockOffset, c.expected, c.actual, c.section);
                    err.message = msg.error;
                    finish(err);
                } else {
                    finish(new Error(msg?.error || 'Compaction worker failed'));
                }
            });

            worker.on('error', (err) => {
                finish(err);
            });

            worker.on('exit', (code) => {
                if (!settled && code !== 0) {
                    finish(new Error(`Compaction worker exited unexpectedly with code ${code}`));
                } else if (!settled) {
                    finish(new Error('Compaction worker exited before reporting completion'));
                }
            });

            worker.postMessage(taskPayload);
        });
    }

    /**
     * Merge-scan raw entries in `[startKey, endKey)` across activeMemtable, immutableMemtables
     * (newest to oldest), and ref-counted SSTables (newest to oldest) without MVCC decoding.
     * Used by DROP TABLE/SCHEMA cleanup and as the substrate for MVCC versioned scans.
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     * @param {Object} [options]
     * @param {boolean} [options.resolveBlobs=true] - Dereference out-of-line BlobRefs into values
     * @yields {{ key: string, value: any }}
     */
    async *scanRaw(startKey, endKey, options = {}) {
        const { resolveBlobs = true, reverse = false } = options;

        // Snapshot all storage layers and acquire overlapping SSTable/BlobFile refs synchronously before any await
        // so concurrent flushes or compactions cannot cause visibility gaps or EBADF.
        const activeSnapshot = this.activeMemtable;
        const immutableSnapshot = [...this.immutableMemtables];
        const l0Overlapping = [];
        for (const sst of this.levels[0]) {
            if (startKey && sst.maxKey !== null && sst.maxKey < startKey) continue;
            if (endKey && sst.minKey !== null && sst.minKey >= endKey) continue;
            l0Overlapping.push(sst);
        }

        const levelSlices = [];
        const acquiredSsts = [...l0Overlapping];
        for (let lvl = 1; lvl < this.levels.length; lvl++) {
            const slice = findOverlappingFiles(this.levels[lvl], startKey, endKey);
            if (slice.length > 0) {
                levelSlices.push(slice);
                for (const sst of slice) {
                    acquiredSsts.push(sst);
                }
            }
        }

        const blobSnapshot = resolveBlobs ? this.blobStore.acquireAll() : null;
        for (const sst of acquiredSsts) {
            sst.acquire();
        }

        try {
            const iterators = [];
            let priority = 0;

            iterators.push({
                id: priority++,
                iter: reverse ? activeSnapshot.reverseIterator(startKey, endKey) : activeSnapshot.iterator(startKey, endKey),
                next: null
            });

            for (let i = immutableSnapshot.length - 1; i >= 0; i--) {
                iterators.push({
                    id: priority++,
                    iter: reverse ? immutableSnapshot[i].reverseIterator(startKey, endKey) : immutableSnapshot[i].iterator(startKey, endKey),
                    next: null
                });
            }

            for (const sst of l0Overlapping) {
                iterators.push({
                    id: priority++,
                    iter: reverse ? sst.reverseIterator(startKey, endKey, { resolveBlobs, blobSnapshot }) : sst.iterator(startKey, endKey, { resolveBlobs, blobSnapshot }),
                    next: null
                });
            }

            for (const slice of levelSlices) {
                iterators.push({
                    id: priority++,
                    iter: reverse ? LevelIterator.reverseIterate(slice, startKey, endKey, { resolveBlobs, blobSnapshot }) : LevelIterator.iterate(slice, startKey, endKey, { resolveBlobs, blobSnapshot }),
                    next: null
                });
            }

            for (const it of iterators) {
                // eslint-disable-next-line no-await-in-loop
                const res = await it.iter.next();
                if (!res.done) it.next = res.value;
            }

            yield* (reverse ? Merger.mergeReverse(iterators) : Merger.merge(iterators));
        } finally {
            for (const sst of acquiredSsts) {
                sst.release();
            }
            this.blobStore.releaseAll(blobSnapshot);
        }
    }

    /**
     * Merge-scan `[startKey, endKey)` across activeMemtable, immutableMemtables (newest to oldest),
     * and ref-counted SSTables (newest to oldest).
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     * @yields {{ key: string, value: any }}
     */
    async *scan(startKey, endKey) {
        yield* this.scanRaw(startKey, endKey);
    }

    /**
     * MVCC point-lookup for `logicalKey` visible at `readTs`.
     * Scans only the tight range `[logicalKey, logicalKey + "\x01")` so lookup stays O(log N) per level.
     * Defers BlobRef dereferencing until the single winning visible version is selected so
     * shadowed MVCC history incurs zero blob reads.
     * Returns `{ value, txId }` for the newest version with `txId <= readTs`, or `null` if absent
     * or if the newest visible version is an MVCC tombstone.
     * @param {string} logicalKey - Unversioned logical key
     * @param {number} [readTs=Infinity] - Snapshot read timestamp
     * @returns {Promise<{ value: any, txId: number }|null>}
     */
    async getVersionedWithMeta(logicalKey, readTs = Infinity) {
        const start = this.env.clock.hrtimeMs();
        const { startKey, endKey } = buildVersionScanRange(logicalKey);
        const blobSnapshot = this.blobStore.acquireAll();
        const invisibleCommits = this.isCommitInvisible || this.isCommitAborted;
        let legacyEntry = null;

        try {
            for await (const entry of this.scanRaw(startKey, endKey, { resolveBlobs: false })) {
                const { logicalKey: entryLogicalKey, txId, isVersioned } = decodeVersionedKey(entry.key);
                if (entryLogicalKey !== logicalKey) {
                    continue;
                }

                if (!isVersioned) {
                    // Legacy unversioned entries carry txId = 0 and sort ahead of versioned entries;
                    // retain as fallback until we verify no newer visible version shadows it.
                    if (isVersionVisible(0, readTs, invisibleCommits)) {
                        legacyEntry = { value: entry.value, txId: 0 };
                    }
                } else if (isVersionVisible(txId, readTs, invisibleCommits)) {
                    // Versioned keys sort strictly newest-first, so the first visible match is authoritative
                    if (isMvccTombstone(entry.value)) {
                        return null;
                    }
                    const resolvedValue = await this._resolveValue(entry.value, blobSnapshot);
                    return { value: resolvedValue, txId };
                }
            }

            if (legacyEntry && !isMvccTombstone(legacyEntry.value)) {
                const resolvedValue = await this._resolveValue(legacyEntry.value, blobSnapshot);
                return { value: resolvedValue, txId: 0 };
            }
            return null;
        } finally {
            this.blobStore.releaseAll(blobSnapshot);
            this.metrics.incrementCounter('lsm_get_total');
            this.metrics.recordLatency('lsm_get_latency_ms', this.env.clock.hrtimeMs() - start);
        }
    }

    /**
     * MVCC point-lookup returning only the visible value at `readTs`, or `null` if absent/deleted.
     * @param {string} logicalKey - Unversioned logical key
     * @param {number} [readTs=Infinity] - Snapshot read timestamp
     * @returns {Promise<any>}
     */
    async getVersioned(logicalKey, readTs = Infinity) {
        const result = await this.getVersionedWithMeta(logicalKey, readTs);
        return result ? result.value : null;
    }

    /**
     * Single-pass MVCC merge-scan over `[startKey, endKey)` visible at `readTs`.
     * Defers BlobRef dereferencing until each key's winning visible version is chosen.
     * Yields `{ key: logicalKey, value, txId }` in strictly ascending `logicalKey` order
     * (or descending order when `options.reverse` is true) for each key whose newest visible
     * version (`txId <= readTs`) is not an MVCC tombstone.
     * @param {string|null} [startKey]
     * @param {string|null} [endKey]
     * @param {number} [readTs=Infinity] - Snapshot read timestamp
     * @param {Object} [options={}]
     * @param {boolean} [options.reverse=false] - Scan in reverse key order
     * @yields {{ key: string, value: any, txId: number }}
     */
    async *scanVersioned(startKey, endKey, readTs = Infinity, options = {}) {
        const reverse = Boolean(options?.reverse);
        const blobSnapshot = this.blobStore.acquireAll();
        const invisibleCommits = this.isCommitInvisible || this.isCommitAborted;
        let currentLogicalKey = null;
        let legacyEntry = null;
        let selectedEntry = null;

        const resolveCurrent = async () => {
            const winner = selectedEntry ?? legacyEntry;
            if (winner && !isMvccTombstone(winner.value)) {
                const value = await this._resolveValue(winner.value, blobSnapshot);
                return { key: currentLogicalKey, value, txId: winner.txId };
            }
            return null;
        };

        try {
            for await (const entry of this.scanRaw(startKey, endKey, { resolveBlobs: false, reverse })) {
                const { logicalKey, txId, isVersioned } = decodeVersionedKey(entry.key);

                if (logicalKey !== currentLogicalKey) {
                    if (currentLogicalKey !== null) {
                        const resolved = await resolveCurrent();
                        if (resolved) yield resolved;
                    }
                    currentLogicalKey = logicalKey;
                    legacyEntry = null;
                    selectedEntry = null;
                }

                if (!isVersioned) {
                    if (isVersionVisible(0, readTs, invisibleCommits)) {
                        legacyEntry = { value: entry.value, txId: 0 };
                    }
                } else if (reverse) {
                    // Reverse scan visits versions oldest-to-newest, so overwrite with the latest visible version.
                    if (isVersionVisible(txId, readTs, invisibleCommits)) {
                        selectedEntry = { value: entry.value, txId };
                    }
                } else if (selectedEntry === null && isVersionVisible(txId, readTs, invisibleCommits)) {
                    selectedEntry = { value: entry.value, txId };
                }
            }

            if (currentLogicalKey !== null) {
                const resolved = await resolveCurrent();
                if (resolved) yield resolved;
            }
        } finally {
            this.blobStore.releaseAll(blobSnapshot);
        }
    }

    /**
     * Close all file handles, stop background compaction, and release manifest resources.
     */
    async close() {
        this.closed = true;
        this._clearCompactionBackoffTimer();
        this._notifyWriteCapacityWaiters();

        if (this.activeWorker) {
            await this.activeWorker.terminate().catch(() => {});
            this.activeWorker = null;
        }
        if (this._compactionPromise) {
            await this._compactionPromise.catch(() => {});
        }
        if (this._flushLoopPromise) {
            await this._flushLoopPromise.catch(() => {});
        }

        const readyDeletions = [...this._pendingDeletions].filter(e => e.sst.refCount === 0);
        if (readyDeletions.length > 0) {
            await Promise.allSettled(readyDeletions.map(e => e.promise));
        }

        await this.activeMemtable.close();
        for (const imm of this.immutableMemtables) {
            // eslint-disable-next-line no-await-in-loop
            await imm.close();
        }
        if (this._standaloneWal) {
            await this._standaloneWal.close();
            this._standaloneWal = null;
        }

        for (const sst of this.sstables) {
            // eslint-disable-next-line no-await-in-loop
            await sst.close();
        }
        this.sstables = [];
        this.levels = Array.from({ length: this.compactionPolicy.maxLevels }, () => []);

        for (const entry of this._pendingDeletions) {
            // eslint-disable-next-line no-await-in-loop
            await entry.sst.close().catch(() => {});
        }
        this._pendingDeletions.clear();

        await this.blobStore.close();
        this._blobLiveBytes.clear();
        if (this._ownsBlockCache && this.blockCache) {
            this.blockCache.clear();
        }
        if (this._ownsFdCache && this.fdCache) {
            await this.fdCache.closeAll();
        }

        await this.versionSet.close();
    }
}
