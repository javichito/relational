import { SSTABLE_CURRENT_FORMAT_VERSION, SSTABLE_FLAG_BLOOM_V2 } from './FormatVersion.js';
import { rangesOverlap } from './LevelIterator.js';

export const DEFAULT_MAX_LEVELS = 7;
export const DEFAULT_L0_COMPACTION_TRIGGER = 4; // Compacts when L0 exceeds 4 files (i.e. >= 5)
export const DEFAULT_LEVEL1_MAX_BYTES = 10 * 1024 * 1024; // 10 MB
export const DEFAULT_LEVEL_SIZE_MULTIPLIER = 10;
export const DEFAULT_TARGET_FILE_SIZE_BYTES = 2 * 1024 * 1024; // 2 MB per L1+ SSTable

/**
 * Compute the inclusive `[minKey, maxKey]` bounding box across a list of SSTables.
 * @param {Array<{ minKey: string|null, maxKey: string|null }>} files
 * @returns {{ minKey: string|null, maxKey: string|null }}
 */
export function computeKeyBounds(files) {
    let minKey = null;
    let maxKey = null;
    for (const file of files) {
        if (file.minKey !== null && (minKey === null || file.minKey < minKey)) {
            minKey = file.minKey;
        }
        if (file.maxKey !== null && (maxKey === null || file.maxKey > maxKey)) {
            maxKey = file.maxKey;
        }
    }
    return { minKey, maxKey };
}

/**
 * Check whether an SSTable requires rewriting to reach the current on-disk format & Bloom version.
 * @param {{ formatVersion?: number|null, formatFlags?: number }} sst
 * @returns {boolean}
 */
export function needsFormatUpgrade(sst) {
    return (
        (sst.formatVersion ?? 1) < SSTABLE_CURRENT_FORMAT_VERSION ||
        ((sst.formatFlags ?? 0) & SSTABLE_FLAG_BLOOM_V2) === 0
    );
}

/**
 * RocksDB-style leveled compaction picker balancing write amplification,
 * space amplification, and L0 read amplification across L0..L(maxLevels - 1).
 */
export class CompactionPolicy {
    /**
     * @param {Object} [options={}]
     * @param {number} [options.maxLevels=DEFAULT_MAX_LEVELS] - Number of levels (L0..L(N-1))
     * @param {number} [options.l0CompactionTrigger=DEFAULT_L0_COMPACTION_TRIGGER] - Compact L0 when file count exceeds this limit
     * @param {number} [options.level1MaxBytes=DEFAULT_LEVEL1_MAX_BYTES] - Target byte limit for L1
     * @param {number} [options.levelSizeMultiplier=DEFAULT_LEVEL_SIZE_MULTIPLIER] - Fanout ratio between adjacent levels
     * @param {number} [options.targetFileSizeBytes=DEFAULT_TARGET_FILE_SIZE_BYTES] - Target output SSTable size in L1+
     * @param {number[]|null} [options.maxBytesPerLevel=null] - Explicit per-level byte targets for L1, L2, ... (levels beyond the array extrapolate by levelSizeMultiplier)
     */
    constructor(options = {}) {
        const maxLevels = options.maxLevels ?? DEFAULT_MAX_LEVELS;
        if (!Number.isInteger(maxLevels) || maxLevels < 2) {
            throw new Error(`Invalid maxLevels "${maxLevels}": expected integer >= 2`);
        }
        const l0Trigger = options.l0CompactionTrigger ?? DEFAULT_L0_COMPACTION_TRIGGER;
        if (!Number.isInteger(l0Trigger) || l0Trigger < 1) {
            throw new Error(`Invalid l0CompactionTrigger "${l0Trigger}": expected integer >= 1`);
        }
        const level1MaxBytes = options.level1MaxBytes ?? DEFAULT_LEVEL1_MAX_BYTES;
        if (!Number.isFinite(level1MaxBytes) || level1MaxBytes <= 0) {
            throw new Error(`Invalid level1MaxBytes "${level1MaxBytes}": expected positive number`);
        }
        const multiplier = options.levelSizeMultiplier ?? DEFAULT_LEVEL_SIZE_MULTIPLIER;
        if (!Number.isFinite(multiplier) || multiplier < 2) {
            throw new Error(`Invalid levelSizeMultiplier "${multiplier}": expected number >= 2`);
        }
        const targetFileSizeBytes = options.targetFileSizeBytes ?? DEFAULT_TARGET_FILE_SIZE_BYTES;
        if (!Number.isFinite(targetFileSizeBytes) || targetFileSizeBytes <= 0) {
            throw new Error(`Invalid targetFileSizeBytes "${targetFileSizeBytes}": expected positive number`);
        }

        let maxBytesPerLevel = null;
        if (options.maxBytesPerLevel !== undefined && options.maxBytesPerLevel !== null) {
            if (!Array.isArray(options.maxBytesPerLevel) || options.maxBytesPerLevel.length === 0) {
                throw new RangeError(
                    'Invalid maxBytesPerLevel: expected a non-empty array of positive numbers'
                );
            }
            for (let i = 0; i < options.maxBytesPerLevel.length; i++) {
                const val = options.maxBytesPerLevel[i];
                if (typeof val !== 'number' || !Number.isFinite(val) || val <= 0) {
                    throw new RangeError(
                        `Invalid maxBytesPerLevel[${i}] "${val}": expected a finite positive number`
                    );
                }
            }
            maxBytesPerLevel = [...options.maxBytesPerLevel];
        }

        this.maxLevels = maxLevels;
        this.l0CompactionTrigger = l0Trigger;
        this.level1MaxBytes = level1MaxBytes;
        this.levelSizeMultiplier = multiplier;
        this.targetFileSizeBytes = targetFileSizeBytes;
        this.maxBytesPerLevel = maxBytesPerLevel;
    }

    /**
     * Target byte capacity for `level` (`level >= 1`).
     * @param {number} level
     * @returns {number}
     */
    maxBytesForLevel(level) {
        if (level <= 0) {
            return Infinity;
        }
        if (this.maxBytesPerLevel) {
            const idx = level - 1;
            if (idx < this.maxBytesPerLevel.length) {
                return this.maxBytesPerLevel[idx];
            }
            const last = this.maxBytesPerLevel[this.maxBytesPerLevel.length - 1];
            return last * (this.levelSizeMultiplier ** (level - this.maxBytesPerLevel.length));
        }
        return this.level1MaxBytes * (this.levelSizeMultiplier ** (level - 1));
    }

    /**
     * Sum on-disk file bytes for a single level.
     * @param {Array<{ fileSize?: number }>} levelFiles
     * @returns {number}
     */
    getLevelBytes(levelFiles) {
        let total = 0;
        for (const f of levelFiles) {
            total += f.fileSize ?? 0;
        }
        return total;
    }

    /**
     * Estimate total excess bytes awaiting leveled compaction across L0..L(maxLevels - 2).
     * @param {Array<Array<{ fileSize?: number }>>} levels
     * @returns {number}
     */
    getPendingCompactionBytes(levels) {
        let pending = 0;
        const l0 = levels[0] || [];
        if (l0.length > this.l0CompactionTrigger) {
            pending += this.getLevelBytes(l0);
        }
        for (let level = 1; level < this.maxLevels - 1; level++) {
            const bytes = this.getLevelBytes(levels[level] || []);
            const target = this.maxBytesForLevel(level);
            if (bytes > target) {
                pending += bytes - target;
            }
        }
        return pending;
    }

    /**
     * Select the highest-priority compaction job across all levels, or `null` if every level
     * is within budget.
     * @param {Array<Array<import('./SSTable.js').SSTable>>} levels
     * @returns {{
     *   srcLevel: number,
     *   dstLevel: number,
     *   inputsSrc: Array<import('./SSTable.js').SSTable>,
     *   inputsDst: Array<import('./SSTable.js').SSTable>,
     *   minKey: string|null,
     *   maxKey: string|null,
     *   isBottomMostLevel: boolean,
     *   isTrivialMove: boolean
     * }|null}
     */
    pickCompaction(levels) {
        let bestLevel = -1;
        let bestScore = 0;

        const l0 = levels[0] || [];
        if (l0.length > this.l0CompactionTrigger) {
            bestLevel = 0;
            bestScore = l0.length / this.l0CompactionTrigger;
        }

        for (let level = 1; level < this.maxLevels - 1; level++) {
            const levelFiles = levels[level] || [];
            if (levelFiles.length === 0) continue;
            const levelBytes = this.getLevelBytes(levelFiles);
            const targetBytes = this.maxBytesForLevel(level);
            if (levelBytes > targetBytes) {
                const score = levelBytes / targetBytes;
                if (score > bestScore) {
                    bestScore = score;
                    bestLevel = level;
                }
            }
        }

        if (bestLevel === -1) {
            return null;
        }

        const dstLevel = bestLevel + 1;
        const dstFiles = levels[dstLevel] || [];
        let inputsSrc;

        if (bestLevel === 0) {
            // Compact all L0 files together so newer overlapping L0 versions are never left behind
            // while an older L0 version moves below them into L1.
            inputsSrc = [...l0];
        } else {
            // Pick the L_src SSTable with minimal overlapping byte footprint in L_dst.
            const srcFiles = levels[bestLevel] || [];
            let chosen = srcFiles[0];
            let chosenOverlapBytes = Infinity;

            for (const candidate of srcFiles) {
                let overlapBytes = 0;
                for (const dstFile of dstFiles) {
                    if (rangesOverlap(candidate.minKey, candidate.maxKey, dstFile.minKey, dstFile.maxKey)) {
                        overlapBytes += dstFile.fileSize ?? 0;
                    }
                }
                if (
                    overlapBytes < chosenOverlapBytes ||
                    (overlapBytes === chosenOverlapBytes && candidate.id < chosen.id)
                ) {
                    chosenOverlapBytes = overlapBytes;
                    chosen = candidate;
                }
            }
            inputsSrc = [chosen];
        }

        const { minKey, maxKey } = computeKeyBounds(inputsSrc);
        const inputsDst = dstFiles.filter((dstFile) =>
            rangesOverlap(minKey, maxKey, dstFile.minKey, dstFile.maxKey)
        );

        let isBottomMostLevel = true;
        for (let lower = dstLevel + 1; lower < this.maxLevels; lower++) {
            const lowerFiles = levels[lower] || [];
            for (const lowerFile of lowerFiles) {
                if (rangesOverlap(minKey, maxKey, lowerFile.minKey, lowerFile.maxKey)) {
                    isBottomMostLevel = false;
                    break;
                }
            }
            if (!isBottomMostLevel) break;
        }

        const isTrivialMove = (
            bestLevel >= 1 &&
            inputsSrc.length === 1 &&
            inputsDst.length === 0 &&
            !isBottomMostLevel &&
            !needsFormatUpgrade(inputsSrc[0])
        );

        return {
            srcLevel: bestLevel,
            dstLevel,
            inputsSrc,
            inputsDst,
            minKey,
            maxKey,
            isBottomMostLevel,
            isTrivialMove
        };
    }
}
