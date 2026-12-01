/**
 * MVCC key encoding, decoding, and tombstone helpers for LSM-tree storage.
 *
 * Key layout: `<logicalKey>\x00<invertedHexTs>`
 * - `\x00` (code 0) is strictly smaller than every character in SQL primary/index keys,
 *   ensuring all versions of key `K1` sort strictly before any key `K2 > K1` (even when `K1`
 *   is a prefix of `K2`).
 * - `<invertedHexTs>` is `(MVCC_MAX_TS - ts)` zero-padded to 14 lowercase hex digits so higher
 *   commit timestamps sort lexicographically first.
 * - Legacy unversioned keys (no `\x00` suffix) are treated as `txId = 0` and sort immediately
 *   before `<logicalKey>\x00<newest>`.
 */

export const MVCC_SEPARATOR = '\x00';
export const MVCC_RANGE_END_SUFFIX = '\x01';
export const MVCC_MAX_TS = Number.MAX_SAFE_INTEGER;
export const MVCC_TS_HEX_LEN = 14;
export const MVCC_TOMBSTONE = Object.freeze({ _mvccDel: true });

const HEX_TS_RE = /^[0-9a-f]{14}$/;

/**
 * Encode a logical LSM key and non-negative commit timestamp into a versioned raw key.
 * Higher timestamps produce lexicographically smaller suffixes so newest versions scan first.
 * @param {string} logicalKey - Unversioned logical key (must not contain NUL bytes)
 * @param {number} ts - Non-negative safe integer commit timestamp
 * @returns {string} Versioned raw LSM key
 */
export function encodeVersionedKey(logicalKey, ts) {
    if (!Number.isSafeInteger(ts) || ts < 0 || ts > MVCC_MAX_TS) {
        throw new Error(`Invalid MVCC timestamp: ${ts}`);
    }
    const inverted = MVCC_MAX_TS - ts;
    const hex = inverted.toString(16).padStart(MVCC_TS_HEX_LEN, '0');
    return `${logicalKey}${MVCC_SEPARATOR}${hex}`;
}

/**
 * Decode a raw LSM key into its logical key and commit timestamp.
 * Legacy unversioned keys (without a valid `\x00<14-hex>` suffix) decode with `txId: 0`.
 * @param {string} rawKey - Raw LSM key
 * @returns {{ logicalKey: string, txId: number, isVersioned: boolean }}
 */
export function decodeVersionedKey(rawKey) {
    const sepIdx = rawKey.lastIndexOf(MVCC_SEPARATOR);
    if (sepIdx === -1) {
        return { logicalKey: rawKey, txId: 0, isVersioned: false };
    }

    const suffix = rawKey.slice(sepIdx + 1);
    if (suffix.length !== MVCC_TS_HEX_LEN || !HEX_TS_RE.test(suffix)) {
        return { logicalKey: rawKey, txId: 0, isVersioned: false };
    }

    const inverted = Number.parseInt(suffix, 16);
    const txId = MVCC_MAX_TS - inverted;
    if (!Number.isSafeInteger(txId) || txId < 0) {
        return { logicalKey: rawKey, txId: 0, isVersioned: false };
    }

    return {
        logicalKey: rawKey.slice(0, sepIdx),
        txId,
        isVersioned: true
    };
}

/**
 * Determine whether an MVCC version written at `txId` is visible to a snapshot at `readTs`,
 * excluding any commit timestamp known to be in-flight or aborted during durability/replication.
 * @param {number} txId - Version commit timestamp (`0` for legacy unversioned entries)
 * @param {number} readTs - Snapshot read timestamp
 * @param {((txId: number) => boolean)|Set<number>|null} [invisibleCommits=null] - Predicate or Set of invisible commits
 * @returns {boolean}
 */
export function isVersionVisible(txId, readTs, invisibleCommits = null) {
    if (txId > readTs) {
        return false;
    }
    if (txId > 0 && invisibleCommits) {
        if (typeof invisibleCommits === 'function') {
            if (invisibleCommits(txId)) {
                return false;
            }
        } else if (typeof invisibleCommits.has === 'function' && invisibleCommits.has(txId)) {
            return false;
        }
    }
    return true;
}

/**
 * Check whether an LSM value represents an MVCC delete tombstone.
 * Works for both plain objects and null-prototype objects decoded by BinaryCodec.
 * @param {any} value - Decoded LSM value
 * @returns {boolean}
 */
export function isMvccTombstone(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value) && value._mvccDel === true;
}

/**
 * Build the tight half-open raw scan range `[startKey, endKey)` covering a single logical key's
 * legacy unversioned entry (if any) and all MVCC versioned entries, without matching other keys.
 * @param {string} logicalKey - Unversioned logical key
 * @returns {{ startKey: string, endKey: string }}
 */
export function buildVersionScanRange(logicalKey) {
    return {
        startKey: logicalKey,
        endKey: `${logicalKey}${MVCC_RANGE_END_SUFFIX}`
    };
}
