import { decodeVersionedKey, isMvccTombstone } from './mvccUtils.js';

/**
 * K-way merge iterator utilities for LSM-tree scans and MVCC-aware compaction.
 */
export class Merger {
    /**
     * K-way merge across sorted iterators ordered by freshness (`id` ascending = freshest).
     * Deduplicates identical raw keys and optionally drops physical delete tombstones (`_type === 'DEL'`).
     * Non-bottommost compactions must preserve tombstones (`dropTombstones = false`) so deletes still
     * mask older versions stored in deeper SSTable levels.
     * @param {Array<{ id: number, iter: AsyncIterator|Iterator, next: Object|null }>} iterators
     * @param {Object} [options={}]
     * @param {boolean} [options.dropTombstones=true] - Drop physical `{ _type: 'DEL' }` tombstones
     * @yields {{ key: string, value: any }}
     */
    static async *merge(iterators, options = {}) {
        const dropTombstones = options?.dropTombstones !== false;
        while (true) {
            let minKey = null;
            let candidates = [];

            for (const it of iterators) {
                if (it.next) {
                    if (minKey === null || it.next.key < minKey) {
                        minKey = it.next.key;
                        candidates = [it];
                    } else if (it.next.key === minKey) {
                        candidates.push(it);
                    }
                }
            }

            if (minKey === null) break;

            candidates.sort((a, b) => a.id - b.id);

            const winner = candidates[0];
            const value = winner.next.value;

            // Advance all sources holding minKey so older levels stay shadowed
            for (const it of candidates) {
                // eslint-disable-next-line no-await-in-loop
                const res = await it.iter.next();
                it.next = res.done ? null : res.value;
            }

            if (value !== undefined && value !== null && (!dropTombstones || value._type !== 'DEL')) {
                yield { key: minKey, value };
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
     *   bottommost level (`isBottomMostLevel === true`), since deeper levels may otherwise resurrect older versions.
     * Preserves strictly ascending raw key order required by SSTableBuilder.
     * @param {Array<{ id: number, iter: AsyncIterator|Iterator, next: Object|null }>} iterators
     * @param {number} safeGcTs - Minimum readTs across active snapshots and lastCommittedTs
     * @param {Object} [options={}]
     * @param {boolean} [options.isBottomMostLevel=true] - Whether no deeper overlapping SSTables exist
     * @yields {{ key: string, value: any }}
     */
    static async *mergeWithGc(iterators, safeGcTs, options = {}) {
        const isBottomMostLevel = options?.isBottomMostLevel !== false;
        let currentLogicalKey = null;
        let legacyEntry = null;
        let aboveFloor = [];
        let floorVersioned = null;

        const flushGroup = function* () {
            if (currentLogicalKey === null) {
                return;
            }

            // Legacy unversioned key (txId = 0) sorts strictly before `<logicalKey>\x00<hex>`,
            // so if kept it must be emitted before any versioned entries for the same logical key.
            if (legacyEntry !== null && 0 > safeGcTs) {
                yield { key: legacyEntry.key, value: legacyEntry.value };
                for (const entry of aboveFloor) {
                    yield { key: entry.key, value: entry.value };
                }
                return;
            }

            const floorEntry = floorVersioned ?? legacyEntry;
            const keepFloor = floorEntry !== null && (!isBottomMostLevel || !isMvccTombstone(floorEntry.value));

            if (keepFloor && floorEntry === legacyEntry) {
                yield { key: floorEntry.key, value: floorEntry.value };
            }

            for (const entry of aboveFloor) {
                yield { key: entry.key, value: entry.value };
            }

            if (keepFloor && floorEntry !== legacyEntry) {
                yield { key: floorEntry.key, value: floorEntry.value };
            }
        };

        for await (const entry of Merger.merge(iterators, { dropTombstones: isBottomMostLevel })) {
            const { logicalKey, txId, isVersioned } = decodeVersionedKey(entry.key);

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
            }
        }

        yield* flushGroup();
    }
}
