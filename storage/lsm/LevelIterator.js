/**
 * Test whether two inclusive key intervals `[aMin, aMax]` and `[bMin, bMax]` overlap.
 * Returns `false` if either interval has null bounds (e.g., an empty table).
 * @param {string|null} aMin
 * @param {string|null} aMax
 * @param {string|null} bMin
 * @param {string|null} bMax
 * @returns {boolean}
 */
export function rangesOverlap(aMin, aMax, bMin, bMax) {
    if (aMin === null || aMax === null || bMin === null || bMax === null) {
        return false;
    }
    return aMin <= bMax && bMin <= aMax;
}

/**
 * Binary-search a non-overlapping sorted level (`L1+`) for the unique SSTable
 * whose `[minKey, maxKey]` interval could contain `key`.
 * Returns `null` when `key` falls outside or between SSTable key ranges.
 * @param {Array<{ minKey: string|null, maxKey: string|null }>} levelFiles - Sorted ascending by `minKey`
 * @param {string} key
 * @returns {any|null}
 */
export function findFileForKey(levelFiles, key) {
    if (!levelFiles || levelFiles.length === 0) {
        return null;
    }

    let low = 0;
    let high = levelFiles.length - 1;
    let candidateIdx = -1;

    // Locate the rightmost SSTable whose minKey <= key, then verify key <= maxKey.
    while (low <= high) {
        const mid = (low + high) >>> 1;
        const file = levelFiles[mid];
        if (file.minKey !== null && file.minKey <= key) {
            candidateIdx = mid;
            low = mid + 1;
        } else {
            high = mid - 1;
        }
    }

    if (candidateIdx === -1) {
        return null;
    }

    const candidate = levelFiles[candidateIdx];
    if (candidate.maxKey !== null && key <= candidate.maxKey) {
        return candidate;
    }
    return null;
}

/**
 * Binary-search a non-overlapping sorted level (`L1+`) to return the contiguous slice
 * of SSTables intersecting `[startKey, endKey)`. Handles open (`null`/`undefined`) bounds.
 * @param {Array<{ minKey: string|null, maxKey: string|null }>} levelFiles - Sorted ascending by `minKey`
 * @param {string|null} [startKey=null]
 * @param {string|null} [endKey=null]
 * @returns {Array<any>}
 */
export function findOverlappingFiles(levelFiles, startKey = null, endKey = null) {
    if (!levelFiles || levelFiles.length === 0) {
        return [];
    }

    let firstIdx = 0;
    if (startKey !== null && startKey !== undefined) {
        let low = 0;
        let high = levelFiles.length - 1;
        firstIdx = levelFiles.length;
        while (low <= high) {
            const mid = (low + high) >>> 1;
            const file = levelFiles[mid];
            if (file.maxKey !== null && file.maxKey >= startKey) {
                firstIdx = mid;
                high = mid - 1;
            } else {
                low = mid + 1;
            }
        }
    }

    if (firstIdx >= levelFiles.length) {
        return [];
    }

    let lastIdx = levelFiles.length - 1;
    if (endKey !== null && endKey !== undefined) {
        let low = firstIdx;
        let high = levelFiles.length - 1;
        lastIdx = firstIdx - 1;
        while (low <= high) {
            const mid = (low + high) >>> 1;
            const file = levelFiles[mid];
            // Exclusive endKey: files with minKey >= endKey cannot yield any key < endKey.
            if (file.minKey !== null && file.minKey < endKey) {
                lastIdx = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
    }

    if (lastIdx < firstIdx) {
        return [];
    }
    return levelFiles.slice(firstIdx, lastIdx + 1);
}

/**
 * Streams keys across a non-overlapping sorted slice of L1+ SSTables using a single
 * open file iterator at a time instead of opening K separate merge streams per level.
 */
export class LevelIterator {
    /**
     * Yield entries in `[startKey, endKey)` across non-overlapping `levelFiles`.
     * @param {Array<import('./SSTable.js').SSTable>} levelFiles - Non-overlapping SSTables sorted ascending by `minKey`
     * @param {string|null} [startKey=null]
     * @param {string|null} [endKey=null]
     * @param {Object} [options={}]
     * @param {boolean} [options.resolveBlobs=true]
     * @param {Map<number, import('./BlobFile.js').BlobFile>|null} [options.blobSnapshot=null]
     * @yields {{ key: string, value: any }}
     */
    static async *iterate(levelFiles, startKey = null, endKey = null, options = {}) {
        const overlapping = findOverlappingFiles(levelFiles, startKey, endKey);
        for (const sst of overlapping) {
            yield* sst.iterator(startKey, endKey, options);
        }
    }

    /**
     * Yield entries in `[startKey, endKey)` in reverse key order across non-overlapping `levelFiles`.
     * @param {Array<import('./SSTable.js').SSTable>} levelFiles - Non-overlapping SSTables sorted ascending by `minKey`
     * @param {string|null} [startKey=null]
     * @param {string|null} [endKey=null]
     * @param {Object} [options={}]
     * @param {boolean} [options.resolveBlobs=true]
     * @param {Map<number, import('./BlobFile.js').BlobFile>|null} [options.blobSnapshot=null]
     * @yields {{ key: string, value: any }}
     */
    static async *reverseIterate(levelFiles, startKey = null, endKey = null, options = {}) {
        const overlapping = findOverlappingFiles(levelFiles, startKey, endKey);
        for (let i = overlapping.length - 1; i >= 0; i--) {
            yield* overlapping[i].reverseIterator(startKey, endKey, options);
        }
    }
}
