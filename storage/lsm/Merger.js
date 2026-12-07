import { decodeVersionedKey, isMvccTombstone } from './mvccUtils.js';

function isPhysicalTombstone(value) {
    return value !== null && typeof value === 'object' && value._type === 'DEL';
}

function resolveTombstoneDeletedAt(value, sourceMtimeMs) {
    if (typeof value?.deletedAt === 'number' && Number.isFinite(value.deletedAt)) {
        return value.deletedAt;
    }
    if (typeof sourceMtimeMs === 'number' && Number.isFinite(sourceMtimeMs)) {
        return sourceMtimeMs;
    }
    return null;
}

function isTombstoneExpired(value, sourceMtimeMs, tombstoneRetentionMs, nowMs) {
    if (!(tombstoneRetentionMs > 0)) {
        return true;
    }
    const deletedAt = resolveTombstoneDeletedAt(value, sourceMtimeMs);
    if (deletedAt === null) {
        return true;
    }
    return (nowMs - deletedAt) >= tombstoneRetentionMs;
}

/**
 * Persist inferred SSTable `mtimeMs` onto un-timestamped tombstones when retaining them across
 * compactions so re-compaction cannot reset a tombstone's expiration clock to the new file's mtime.
 */
function preserveTombstoneValue(value, sourceMtimeMs, tombstoneRetentionMs) {
    if (!(tombstoneRetentionMs > 0) || value === null || typeof value !== 'object') {
        return value;
    }
    if (typeof value.deletedAt === 'number' && Number.isFinite(value.deletedAt)) {
        return value;
    }
    if (typeof sourceMtimeMs === 'number' && Number.isFinite(sourceMtimeMs)) {
        return { ...value, deletedAt: sourceMtimeMs };
    }
    return value;
}

/**
 * K-way merge iterator utilities for LSM-tree scans and MVCC-aware compaction.
 */
export class Merger {
    /**
     * K-way merge across sorted iterators ordered by freshness (`id` ascending = freshest).
     * Deduplicates identical raw keys and optionally drops physical delete tombstones (`_type === 'DEL'`).
     * Non-bottommost compactions must preserve tombstones (`dropTombstones = false`) so deletes still
     * mask older versions stored in deeper SSTable levels.
     * @param {Array<{ id: number, iter: AsyncIterator|Iterator, next: Object|null, mtimeMs?: number|null }>} iterators
     * @param {Object} [options={}]
     * @param {boolean} [options.dropTombstones=true] - Drop physical `{ _type: 'DEL' }` tombstones
     * @param {number} [options.tombstoneRetentionMs=0] - Minimum age (ms) before dropping a bottommost tombstone
     * @param {number} [options.nowMs=Date.now()] - Reference timestamp used for retention checks
     * @param {{ tombstonesDropped: number, tombstonesPreserved: number }|null} [options.stats=null] - Optional GC counters
     * @param {boolean} [options.includeSourceMtime=false] - Attach source SSTable `mtimeMs` for downstream MVCC retention checks
     * @yields {{ key: string, value: any, sourceMtimeMs?: number|null }}
     */
    static async *merge(iterators, options = {}) {
        yield* Merger._mergeDirectional(iterators, options, false);
    }

    /**
     * Reverse K-way merge across descending-sorted iterators ordered by freshness (`id` ascending = freshest).
     * @param {Array<{ id: number, iter: AsyncIterator|Iterator, next: Object|null, mtimeMs?: number|null }>} iterators
     * @param {Object} [options={}]
     * @yields {{ key: string, value: any, sourceMtimeMs?: number|null }}
     */
    static async *mergeReverse(iterators, options = {}) {
        yield* Merger._mergeDirectional(iterators, options, true);
    }

    static async *_mergeDirectional(iterators, options = {}, reverse = false) {
        const dropTombstones = options?.dropTombstones !== false;
        const tombstoneRetentionMs = options?.tombstoneRetentionMs ?? 0;
        const nowMs = options?.nowMs ?? Date.now();
        const stats = options?.stats ?? null;
        const includeSourceMtime = Boolean(options?.includeSourceMtime);

        while (true) {
            let bestKey = null;
            let candidates = [];

            for (const it of iterators) {
                if (it.next) {
                    const isBetter = bestKey === null || (reverse ? it.next.key > bestKey : it.next.key < bestKey);
                    if (isBetter) {
                        bestKey = it.next.key;
                        candidates = [it];
                    } else if (it.next.key === bestKey) {
                        candidates.push(it);
                    }
                }
            }

            if (bestKey === null) break;

            candidates.sort((a, b) => a.id - b.id);

            const winner = candidates[0];
            const value = winner.next.value;
            const sourceMtimeMs = winner.mtimeMs ?? null;

            // Advance all sources holding bestKey so older levels stay shadowed
            for (const it of candidates) {
                // eslint-disable-next-line no-await-in-loop
                const res = await it.iter.next();
                it.next = res.done ? null : res.value;
            }

            if (value !== undefined && value !== null) {
                if (isPhysicalTombstone(value)) {
                    if (dropTombstones && isTombstoneExpired(value, sourceMtimeMs, tombstoneRetentionMs, nowMs)) {
                        if (stats) stats.tombstonesDropped += 1;
                    } else {
                        if (stats) stats.tombstonesPreserved += 1;
                        const outValue = preserveTombstoneValue(value, sourceMtimeMs, tombstoneRetentionMs);
                        yield includeSourceMtime
                            ? { key: bestKey, value: outValue, sourceMtimeMs }
                            : { key: bestKey, value: outValue };
                    }
                } else {
                    yield includeSourceMtime
                        ? { key: bestKey, value, sourceMtimeMs }
                        : { key: bestKey, value };
                }
            }
        }
    }

    /**
     * K-way merge with MVCC garbage collection for leveled or bottommost compaction.
     * For each logical key:
     * - Retains every version with `txId > safeGcTs` (potentially needed by active or newer snapshots).
     * - Retains at most the single newest version with `txId <= safeGcTs` (`v_floor`), dropping all
     *   older shadowed versions.
     * - Drops `v_floor` as well when it is an MVCC tombstone (`{ _mvccDel: true }`) ONLY at the
     *   bottommost level (`isBottomMostLevel === true`) and past `tombstoneRetentionMs`, since deeper
     *   levels may otherwise resurrect older versions.
     * Preserves strictly ascending raw key order required by SSTableBuilder.
     * @param {Array<{ id: number, iter: AsyncIterator|Iterator, next: Object|null, mtimeMs?: number|null }>} iterators
     * @param {number} safeGcTs - Minimum readTs across active snapshots and lastCommittedTs
     * @param {Object} [options={}]
     * @param {boolean} [options.isBottomMostLevel=true] - Whether no deeper overlapping SSTables exist
     * @param {number} [options.tombstoneRetentionMs=0] - Minimum age (ms) before dropping a bottommost tombstone
     * @param {number} [options.nowMs=Date.now()] - Reference timestamp used for retention checks
     * @param {{ tombstonesDropped: number, tombstonesPreserved: number }|null} [options.stats=null] - Optional GC counters
     * @param {Set<number>|null} [options.abortedCommitTs=null] - Aborted commit timestamps to drop unconditionally
     * @yields {{ key: string, value: any }}
     */
    static async *mergeWithGc(iterators, safeGcTs, options = {}) {
        const isBottomMostLevel = options?.isBottomMostLevel !== false;
        const tombstoneRetentionMs = options?.tombstoneRetentionMs ?? 0;
        const nowMs = options?.nowMs ?? Date.now();
        const stats = options?.stats ?? null;
        const abortedCommitTs = options?.abortedCommitTs instanceof Set && options.abortedCommitTs.size > 0
            ? options.abortedCommitTs
            : null;

        let currentLogicalKey = null;
        let legacyEntry = null;
        let aboveFloor = [];
        let floorVersioned = null;

        const emitMvccEntry = (entry) => {
            if (!isMvccTombstone(entry.value)) {
                return { key: entry.key, value: entry.value };
            }
            if (stats) stats.tombstonesPreserved += 1;
            const outValue = preserveTombstoneValue(entry.value, entry.sourceMtimeMs, tombstoneRetentionMs);
            return { key: entry.key, value: outValue };
        };

        const flushGroup = function* () {
            if (currentLogicalKey === null) {
                return;
            }

            // Legacy unversioned key (txId = 0) sorts strictly before `<logicalKey>\x00<hex>`,
            // so if kept it must be emitted before any versioned entries for the same logical key.
            if (legacyEntry !== null && 0 > safeGcTs) {
                yield emitMvccEntry(legacyEntry);
                for (const entry of aboveFloor) {
                    yield emitMvccEntry(entry);
                }
                return;
            }

            const floorEntry = floorVersioned ?? legacyEntry;
            const floorIsMvccTomb = floorEntry !== null && isMvccTombstone(floorEntry.value);
            const dropFloor =
                floorIsMvccTomb &&
                isBottomMostLevel &&
                isTombstoneExpired(floorEntry.value, floorEntry.sourceMtimeMs, tombstoneRetentionMs, nowMs);

            if (dropFloor && stats) {
                stats.tombstonesDropped += 1;
            }

            const keepFloor = floorEntry !== null && !dropFloor;

            if (keepFloor && floorEntry === legacyEntry) {
                yield emitMvccEntry(floorEntry);
            }

            for (const entry of aboveFloor) {
                yield emitMvccEntry(entry);
            }

            if (keepFloor && floorEntry !== legacyEntry) {
                yield emitMvccEntry(floorEntry);
            }
        };

        for await (const entry of Merger.merge(iterators, {
            dropTombstones: isBottomMostLevel,
            tombstoneRetentionMs,
            nowMs,
            stats,
            includeSourceMtime: true
        })) {
            const { logicalKey, txId, isVersioned } = decodeVersionedKey(entry.key);
            if (isVersioned && abortedCommitTs && abortedCommitTs.has(txId)) {
                continue;
            }

            if (logicalKey !== currentLogicalKey) {
                yield* flushGroup();
                currentLogicalKey = logicalKey;
                legacyEntry = null;
                aboveFloor = [];
                floorVersioned = null;
            }

            if (!isVersioned) {
                legacyEntry = entry;
            } else if (txId > safeGcTs) {
                aboveFloor.push(entry);
            } else if (floorVersioned === null) {
                // Versioned keys arrive newest-first, so the first entry <= safeGcTs is v_floor
                floorVersioned = entry;
            } else if (isMvccTombstone(entry.value) && stats) {
                // Superseded MVCC tombstone below safeGcTs is reclaimed regardless of level
                stats.tombstonesDropped += 1;
            }
        }

        yield* flushGroup();
    }
}
