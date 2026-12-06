import { DEFAULT_BLOCK_SIZE, MIN_BLOCK_SIZE, MAX_BLOCK_SIZE } from './SSTableBuilder.js';
import { DEFAULT_BLOOM_BITS_PER_KEY } from './BloomFilter.js';
import { DEFAULT_BLOCK_CACHE_BYTES } from './BlockCache.js';
import { DEFAULT_MAX_OPEN_FILES } from './FdCache.js';
import { normalizeCompressionConfig } from './BlockCompression.js';
import {
    DEFAULT_MAX_LEVELS,
    DEFAULT_L0_COMPACTION_TRIGGER,
    DEFAULT_LEVEL1_MAX_BYTES,
    DEFAULT_LEVEL_SIZE_MULTIPLIER,
    DEFAULT_TARGET_FILE_SIZE_BYTES
} from './Compaction.js';
import {
    DEFAULT_MAX_MEMTABLE_COUNT,
    DEFAULT_L0_SLOWDOWN_TRIGGER,
    DEFAULT_L0_STOP_TRIGGER,
    DEFAULT_SOFT_PENDING_COMPACTION_LIMIT,
    DEFAULT_HARD_PENDING_COMPACTION_LIMIT
} from './WriteController.js';
import { DEFAULT_MIN_BLOB_SIZE } from '../../utils/constants.js';

export const DEFAULT_MEMTABLE_SIZE = 4 * 1024 * 1024; // 4 MB
export const MIN_MEMTABLE_SIZE = 1024; // 1 KB lower bound keeps small test flushes bounded
export const DEFAULT_BLOOM_FILTER_BITS_PER_KEY = DEFAULT_BLOOM_BITS_PER_KEY;
export const MIN_BLOOM_FILTER_BITS_PER_KEY = 1;
export const MAX_BLOOM_FILTER_BITS_PER_KEY = 64;
export const DEFAULT_SYNC_WRITES = true;
export const DEFAULT_BLOB_GC_GARBAGE_RATIO = 0.5;
export const DEFAULT_BLOB_GC_MIN_DEAD_BYTES = 64 * 1024;

function assertSafeIntegerInRange(value, name, min, max = Number.MAX_SAFE_INTEGER) {
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
        const boundDesc = max === Number.MAX_SAFE_INTEGER ? `>= ${min}` : `in [${min}, ${max}]`;
        throw new RangeError(`Invalid ${name} value "${value}": expected safe integer ${boundDesc}`);
    }
}

function assertFiniteInRange(value, name, min, max = Infinity, { inclusiveMin = true } = {}) {
    const minOk = inclusiveMin ? value >= min : value > min;
    if (typeof value !== 'number' || !Number.isFinite(value) || !minOk || value > max) {
        const left = inclusiveMin ? '[' : '(';
        const boundDesc = max === Infinity
            ? `${inclusiveMin ? '>=' : '>'} ${min}`
            : `in ${left}${min}, ${max}]`;
        throw new RangeError(`Invalid ${name} value "${value}": expected finite number ${boundDesc}`);
    }
}

function assertBoolean(value, name) {
    if (typeof value !== 'boolean') {
        throw new TypeError(`Invalid ${name} value "${value}": expected a boolean`);
    }
}

const RAW_PRESETS = Object.freeze({
    default: Object.freeze({}),
    bulkLoad: Object.freeze({
        memtableSize: 64 * 1024 * 1024,
        maxImmutableMemtables: 6,
        l0FileLimit: 12,
        l0SlowdownTrigger: 20,
        l0StopTrigger: 36,
        compression: 'none',
        syncWrites: false
    }),
    analytics: Object.freeze({
        blockCacheSize: 512 * 1024 * 1024,
        bloomFilterBitsPerKey: 15,
        compression: 'zstd',
        blockSize: 32 * 1024
    }),
    embedded: Object.freeze({
        memtableSize: 1 * 1024 * 1024,
        maxImmutableMemtables: 2,
        blockCacheSize: 8 * 1024 * 1024,
        blockSize: 4 * 1024
    })
});

/**
 * Validated, immutable configuration container for `LSMTree` instances and workload presets.
 * Preserves backward compatibility with legacy flat options passed directly to `new LSMTree()`.
 */
export class LSMOptions {
    /**
     * Named workload presets for common deployment profiles (`default`, `bulkLoad`, `analytics`, `embedded`).
     * @returns {Readonly<{ default: Object, bulkLoad: Object, analytics: Object, embedded: Object }>}
     */
    static get presets() {
        return RAW_PRESETS;
    }

    /**
     * Construct a validated `LSMOptions` instance from an options object or existing `LSMOptions`.
     * @param {Object|LSMOptions} [options={}] - LSM configuration fields and/or legacy aliases
     */
    constructor(options = {}) {
        if (options !== null && options !== undefined && typeof options !== 'object') {
            throw new TypeError('LSMOptions expects an options object');
        }
        const src = options || {};

        const wcOpt = (src.writeController && typeof src.writeController === 'object')
            ? src.writeController
            : null;
        const rlOpt = (src.rateLimiter && typeof src.rateLimiter === 'object')
            ? src.rateLimiter
            : null;

        const memtableSize = src.memtableSize ?? DEFAULT_MEMTABLE_SIZE;
        assertSafeIntegerInRange(memtableSize, 'memtableSize', MIN_MEMTABLE_SIZE);

        const maxImmutableMemtables =
            src.maxImmutableMemtables ??
            src.maxMemtableCount ??
            wcOpt?.maxMemtableCount ??
            DEFAULT_MAX_MEMTABLE_COUNT;
        assertSafeIntegerInRange(maxImmutableMemtables, 'maxImmutableMemtables', 1);

        const blockSize = src.blockSize ?? DEFAULT_BLOCK_SIZE;
        assertSafeIntegerInRange(blockSize, 'blockSize', MIN_BLOCK_SIZE, MAX_BLOCK_SIZE);

        const compressionConfig = normalizeCompressionConfig({
            compression: src.compression,
            compressionLevel: src.compressionLevel,
            minCompressionRatio: src.minCompressionRatio
        });

        const bloomFilterBitsPerKey =
            src.bloomFilterBitsPerKey ??
            src.bloomBitsPerKey ??
            DEFAULT_BLOOM_FILTER_BITS_PER_KEY;
        assertFiniteInRange(
            bloomFilterBitsPerKey,
            'bloomFilterBitsPerKey',
            MIN_BLOOM_FILTER_BITS_PER_KEY,
            MAX_BLOOM_FILTER_BITS_PER_KEY
        );

        const maxLevels = src.maxLevels ?? DEFAULT_MAX_LEVELS;
        assertSafeIntegerInRange(maxLevels, 'maxLevels', 2);

        const levelRatio = src.levelRatio ?? src.levelSizeMultiplier ?? DEFAULT_LEVEL_SIZE_MULTIPLIER;
        assertFiniteInRange(levelRatio, 'levelRatio', 2);

        const l0FileLimit = src.l0FileLimit ?? src.l0CompactionTrigger ?? DEFAULT_L0_COMPACTION_TRIGGER;
        assertSafeIntegerInRange(l0FileLimit, 'l0FileLimit', 1);

        const level1MaxBytes = src.level1MaxBytes ?? DEFAULT_LEVEL1_MAX_BYTES;
        assertFiniteInRange(level1MaxBytes, 'level1MaxBytes', 0, Infinity, { inclusiveMin: false });

        const targetFileSizeBytes = src.targetFileSizeBytes ?? DEFAULT_TARGET_FILE_SIZE_BYTES;
        assertFiniteInRange(targetFileSizeBytes, 'targetFileSizeBytes', 0, Infinity, { inclusiveMin: false });

        let maxBytesPerLevel = null;
        if (src.maxBytesPerLevel !== undefined && src.maxBytesPerLevel !== null) {
            if (!Array.isArray(src.maxBytesPerLevel) || src.maxBytesPerLevel.length === 0) {
                throw new RangeError(
                    'Invalid maxBytesPerLevel: expected a non-empty array of finite positive numbers'
                );
            }
            for (let i = 0; i < src.maxBytesPerLevel.length; i++) {
                assertFiniteInRange(
                    src.maxBytesPerLevel[i],
                    `maxBytesPerLevel[${i}]`,
                    0,
                    Infinity,
                    { inclusiveMin: false }
                );
            }
            maxBytesPerLevel = Object.freeze([...src.maxBytesPerLevel]);
        }

        const l0SlowdownTrigger =
            src.l0SlowdownTrigger ??
            wcOpt?.l0SlowdownTrigger ??
            DEFAULT_L0_SLOWDOWN_TRIGGER;
        assertSafeIntegerInRange(l0SlowdownTrigger, 'l0SlowdownTrigger', 1);

        const l0StopTrigger =
            src.l0StopTrigger ??
            wcOpt?.l0StopTrigger ??
            Math.max(DEFAULT_L0_STOP_TRIGGER, l0SlowdownTrigger);
        assertSafeIntegerInRange(l0StopTrigger, 'l0StopTrigger', 1);
        if (l0StopTrigger < l0SlowdownTrigger) {
            throw new RangeError(
                `l0StopTrigger (${l0StopTrigger}) must be >= l0SlowdownTrigger (${l0SlowdownTrigger})`
            );
        }

        const softPendingCompactionLimit =
            src.softPendingCompactionLimit ??
            wcOpt?.softPendingCompactionLimit ??
            wcOpt?.softLimit ??
            DEFAULT_SOFT_PENDING_COMPACTION_LIMIT;
        assertFiniteInRange(softPendingCompactionLimit, 'softPendingCompactionLimit', 1);

        const hardPendingCompactionLimit =
            src.hardPendingCompactionLimit ??
            wcOpt?.hardPendingCompactionLimit ??
            wcOpt?.hardLimit ??
            Math.max(DEFAULT_HARD_PENDING_COMPACTION_LIMIT, softPendingCompactionLimit);
        assertFiniteInRange(hardPendingCompactionLimit, 'hardPendingCompactionLimit', 1);
        if (hardPendingCompactionLimit < softPendingCompactionLimit) {
            throw new RangeError(
                `hardPendingCompactionLimit (${hardPendingCompactionLimit}) must be >= softPendingCompactionLimit (${softPendingCompactionLimit})`
            );
        }

        const blockCacheSize = src.blockCacheSize ?? DEFAULT_BLOCK_CACHE_BYTES;
        assertSafeIntegerInRange(blockCacheSize, 'blockCacheSize', 0);

        const maxOpenFiles = src.maxOpenFiles ?? DEFAULT_MAX_OPEN_FILES;
        assertSafeIntegerInRange(maxOpenFiles, 'maxOpenFiles', 0);

        const rateLimitBytesPerSec =
            src.rateLimitBytesPerSec ??
            rlOpt?.bytesPerSecond ??
            0;
        assertFiniteInRange(rateLimitBytesPerSec, 'rateLimitBytesPerSec', 0);

        const tombstoneRetentionMs = src.tombstoneRetentionMs ?? 0;
        assertFiniteInRange(tombstoneRetentionMs, 'tombstoneRetentionMs', 0);

        const syncWrites = src.syncWrites ?? DEFAULT_SYNC_WRITES;
        assertBoolean(syncWrites, 'syncWrites');

        const enableValueSeparation = src.enableValueSeparation ?? true;
        assertBoolean(enableValueSeparation, 'enableValueSeparation');

        const minBlobSize = src.minBlobSize ?? DEFAULT_MIN_BLOB_SIZE;
        assertSafeIntegerInRange(minBlobSize, 'minBlobSize', 1);

        const enableBlobCompression = src.enableBlobCompression ?? true;
        assertBoolean(enableBlobCompression, 'enableBlobCompression');

        const blobGcGarbageRatio = src.blobGcGarbageRatio ?? DEFAULT_BLOB_GC_GARBAGE_RATIO;
        assertFiniteInRange(blobGcGarbageRatio, 'blobGcGarbageRatio', 0, 1, { inclusiveMin: false });

        const blobGcMinDeadBytes = src.blobGcMinDeadBytes ?? DEFAULT_BLOB_GC_MIN_DEAD_BYTES;
        assertFiniteInRange(blobGcMinDeadBytes, 'blobGcMinDeadBytes', 0);

        /** @type {number} */
        this.memtableSize = memtableSize;
        /** @type {number} */
        this.maxImmutableMemtables = maxImmutableMemtables;
        /** @type {number} */
        this.blockSize = blockSize;
        /** @type {'none'|'deflate'|'zstd'} */
        this.compression = compressionConfig.compression;
        /** @type {number} */
        this.compressionLevel = compressionConfig.compressionLevel;
        /** @type {number} */
        this.minCompressionRatio = compressionConfig.minCompressionRatio;
        /** @type {number} */
        this.bloomFilterBitsPerKey = bloomFilterBitsPerKey;
        /** @type {number} */
        this.maxLevels = maxLevels;
        /** @type {number} */
        this.levelRatio = levelRatio;
        /** @type {number} */
        this.l0FileLimit = l0FileLimit;
        /** @type {number} */
        this.level1MaxBytes = level1MaxBytes;
        /** @type {number} */
        this.targetFileSizeBytes = targetFileSizeBytes;
        /** @type {readonly number[]|null} */
        this.maxBytesPerLevel = maxBytesPerLevel;
        /** @type {number} */
        this.l0SlowdownTrigger = l0SlowdownTrigger;
        /** @type {number} */
        this.l0StopTrigger = l0StopTrigger;
        /** @type {number} */
        this.softPendingCompactionLimit = softPendingCompactionLimit;
        /** @type {number} */
        this.hardPendingCompactionLimit = hardPendingCompactionLimit;
        /** @type {number} */
        this.blockCacheSize = blockCacheSize;
        /** @type {number} */
        this.maxOpenFiles = maxOpenFiles;
        /** @type {number} */
        this.rateLimitBytesPerSec = rateLimitBytesPerSec;
        /** @type {number} */
        this.tombstoneRetentionMs = tombstoneRetentionMs;
        /** @type {boolean} */
        this.syncWrites = syncWrites;
        /** @type {boolean} */
        this.enableValueSeparation = enableValueSeparation;
        /** @type {number} */
        this.minBlobSize = minBlobSize;
        /** @type {boolean} */
        this.enableBlobCompression = enableBlobCompression;
        /** @type {number} */
        this.blobGcGarbageRatio = blobGcGarbageRatio;
        /** @type {number} */
        this.blobGcMinDeadBytes = blobGcMinDeadBytes;

        Object.freeze(this);
    }

    /**
     * Return a new `LSMOptions` instance populated with all engine default values.
     * @returns {LSMOptions}
     */
    static defaults() {
        return new LSMOptions();
    }

    /**
     * Instantiate `LSMOptions` from a named workload preset with optional field overrides.
     * @param {'default'|'bulkLoad'|'analytics'|'embedded'} presetName - Named preset key
     * @param {Object} [overrides={}] - Explicit fields overriding preset defaults
     * @returns {LSMOptions}
     */
    static fromPreset(presetName, overrides = {}) {
        if (typeof presetName !== 'string' || !Object.hasOwn(RAW_PRESETS, presetName)) {
            const available = Object.keys(RAW_PRESETS).join(', ');
            throw new Error(`Unknown LSMOptions preset "${presetName}": expected one of ${available}`);
        }
        return new LSMOptions({
            ...RAW_PRESETS[presetName],
            ...(overrides || {})
        });
    }

    /**
     * Return a plain JSON-serializable snapshot of all resolved options.
     * @returns {Object}
     */
    toJSON() {
        return {
            memtableSize: this.memtableSize,
            maxImmutableMemtables: this.maxImmutableMemtables,
            blockSize: this.blockSize,
            compression: this.compression,
            compressionLevel: this.compressionLevel,
            minCompressionRatio: this.minCompressionRatio,
            bloomFilterBitsPerKey: this.bloomFilterBitsPerKey,
            maxLevels: this.maxLevels,
            levelRatio: this.levelRatio,
            l0FileLimit: this.l0FileLimit,
            level1MaxBytes: this.level1MaxBytes,
            targetFileSizeBytes: this.targetFileSizeBytes,
            maxBytesPerLevel: this.maxBytesPerLevel ? [...this.maxBytesPerLevel] : null,
            l0SlowdownTrigger: this.l0SlowdownTrigger,
            l0StopTrigger: this.l0StopTrigger,
            softPendingCompactionLimit: this.softPendingCompactionLimit,
            hardPendingCompactionLimit: this.hardPendingCompactionLimit,
            blockCacheSize: this.blockCacheSize,
            maxOpenFiles: this.maxOpenFiles,
            rateLimitBytesPerSec: this.rateLimitBytesPerSec,
            tombstoneRetentionMs: this.tombstoneRetentionMs,
            syncWrites: this.syncWrites,
            enableValueSeparation: this.enableValueSeparation,
            minBlobSize: this.minBlobSize,
            enableBlobCompression: this.enableBlobCompression,
            blobGcGarbageRatio: this.blobGcGarbageRatio,
            blobGcMinDeadBytes: this.blobGcMinDeadBytes
        };
    }
}
