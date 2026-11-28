export const BLOOM_MAGIC = Buffer.from('BLMF', 'ascii');
export const BLOOM_HEADER_SIZE = 8; // [Magic:4 "BLMF"][Version:1][Hashes:1][Reserved:2]
export const BLOOM_VERSION_V1 = 1;
export const BLOOM_VERSION_V2 = 2;
export const DEFAULT_BLOOM_BITS_PER_KEY = 10;
export const MIN_BLOOM_BITS = 64; // Minimum 8-byte bit array guarantees 16+ byte v2 payload
export const DEFAULT_BLOOM_HASHES = 7;

const MURMUR_SEED_1 = 0x9747b28c;
const MURMUR_SEED_2 = 0xc6a4a793;

// Legacy FNV-1a preserved read-only for backward compatibility with v1/v2 SSTable Bloom filters.
function fnv1a(str, seed = 0x811c9dc5) {
    let hval = seed;
    for (let i = 0; i < str.length; i++) {
        hval ^= str.charCodeAt(i);
        hval += (hval << 1) + (hval << 4) + (hval << 7) + (hval << 8) + (hval << 24);
    }
    return hval >>> 0;
}

/**
 * Compute unsigned MurmurHash3 x86 32-bit digest over raw UTF-8 bytes.
 * @param {Buffer} buf - Input key buffer
 * @param {number} [seed=0] - Unsigned 32-bit seed
 * @returns {number} Unsigned 32-bit hash
 */
export function murmur3_32(buf, seed = 0) {
    const len = buf.length;
    const nblocks = len >>> 2;
    let h1 = seed >>> 0;

    const c1 = 0xcc9e2d51;
    const c2 = 0x1b873593;

    for (let i = 0; i < nblocks; i++) {
        const offset = i << 2;
        let k1 =
            (buf[offset] & 0xff) |
            ((buf[offset + 1] & 0xff) << 8) |
            ((buf[offset + 2] & 0xff) << 16) |
            ((buf[offset + 3] & 0xff) << 24);

        k1 = Math.imul(k1, c1);
        k1 = (k1 << 15) | (k1 >>> 17);
        k1 = Math.imul(k1, c2);

        h1 ^= k1;
        h1 = (h1 << 13) | (h1 >>> 19);
        h1 = (Math.imul(h1, 5) + 0xe6546b64) >>> 0;
    }

    const tailIdx = nblocks << 2;
    let k1 = 0;
    const rem = len & 3;
    if (rem === 3) k1 ^= (buf[tailIdx + 2] & 0xff) << 16;
    if (rem >= 2) k1 ^= (buf[tailIdx + 1] & 0xff) << 8;
    if (rem >= 1) {
        k1 ^= buf[tailIdx] & 0xff;
        k1 = Math.imul(k1, c1);
        k1 = (k1 << 15) | (k1 >>> 17);
        k1 = Math.imul(k1, c2);
        h1 ^= k1;
    }

    h1 ^= len;
    h1 ^= h1 >>> 16;
    h1 = Math.imul(h1, 0x85ebca6b);
    h1 ^= h1 >>> 13;
    h1 = Math.imul(h1, 0xc2b2ae35);
    h1 ^= h1 >>> 16;

    return h1 >>> 0;
}

/**
 * Space-efficient probabilistic Bloom filter using MurmurHash3 enhanced double hashing (v2)
 * with full backward compatibility for legacy FNV-1a raw filters (v1).
 */
export class BloomFilter {
    /**
     * @param {number} [size=4096] - Bit array capacity in bits (rounded up to full bytes)
     * @param {number|null} [hashes=null] - Probe count `k` (defaults to 7 for v2, 3 for legacy v1)
     * @param {Object} [options={}]
     * @param {number} [options.version=BLOOM_VERSION_V2] - Bloom filter format version (`1` or `2`)
     */
    constructor(size = 4096, hashes = null, options = {}) {
        const version = options.version ?? BLOOM_VERSION_V2;
        if (version !== BLOOM_VERSION_V1 && version !== BLOOM_VERSION_V2) {
            throw new Error(`Unsupported BloomFilter version ${version}`);
        }
        const defaultHashes = version === BLOOM_VERSION_V1 ? 3 : DEFAULT_BLOOM_HASHES;
        const resolvedHashes = hashes ?? defaultHashes;
        if (!Number.isInteger(resolvedHashes) || resolvedHashes < 1 || resolvedHashes > 255) {
            throw new Error(`Invalid BloomFilter hash count ${resolvedHashes}`);
        }

        const byteCount = Math.max(1, Math.ceil(Math.max(1, size) / 8));
        this.version = version;
        this.hashes = resolvedHashes;
        this.bitArray = new Uint8Array(byteCount);
        this.size = byteCount * 8;
    }

    /**
     * Compute optimal hash probe count `k = round(ln(2) * (m / n))` clamped to `[1, 16]`.
     * @param {number} bitCount - Total filter bits `m`
     * @param {number} itemCount - Expected number of keys `n`
     * @returns {number}
     */
    static optimalHashCount(bitCount, itemCount) {
        const safeItems = Math.max(1, itemCount);
        return Math.max(1, Math.min(16, Math.round(Math.LN2 * (bitCount / safeItems))));
    }

    /**
     * Create a dynamically sized v2 Bloom filter tuned for `itemCount` keys at `bitsPerKey`.
     * @param {number} itemCount - Exact or expected number of inserted keys
     * @param {number} [bitsPerKey=DEFAULT_BLOOM_BITS_PER_KEY] - Target bit budget per key
     * @returns {BloomFilter}
     */
    static forExpectedItems(itemCount, bitsPerKey = DEFAULT_BLOOM_BITS_PER_KEY) {
        const safeItems = Math.max(1, itemCount);
        const safeBitsPerKey = Number.isFinite(bitsPerKey) && bitsPerKey > 0 ? bitsPerKey : DEFAULT_BLOOM_BITS_PER_KEY;
        const rawBits = Math.max(MIN_BLOOM_BITS, Math.ceil(safeItems * safeBitsPerKey));
        const bitCount = Math.ceil(rawBits / 8) * 8;
        const hashes = BloomFilter.optimalHashCount(bitCount, safeItems);
        return new BloomFilter(bitCount, hashes, { version: BLOOM_VERSION_V2 });
    }

    /**
     * Compute independent 32-bit Murmur3 hash pair `(h1, h2)` once per key.
     * @param {string|Buffer} key
     * @returns {[number, number]}
     */
    static hashKey(key) {
        const buf = Buffer.isBuffer(key) ? key : Buffer.from(String(key), 'utf8');
        const h1 = murmur3_32(buf, MURMUR_SEED_1);
        const h2 = murmur3_32(buf, MURMUR_SEED_2);
        return [h1, h2];
    }

    /**
     * Insert a key into the filter using precomputed Murmur3 `(h1, h2)` hashes via
     * Kirsch–Mitzenmacher enhanced double hashing: `g_i(x) = h1 + i*h2 + i^2 mod m`.
     * @param {number} h1
     * @param {number} h2
     */
    addPrehashed(h1, h2) {
        for (let i = 0; i < this.hashes; i++) {
            const combined = (h1 + Math.imul(i, h2) + Math.imul(i, i)) >>> 0;
            const bitPos = combined % this.size;
            this.bitArray[bitPos >>> 3] |= (1 << (bitPos & 7));
        }
    }

    /**
     * Record a key in the Bloom filter.
     * @param {string} key
     */
    add(key) {
        if (this.version === BLOOM_VERSION_V1) {
            for (let i = 0; i < this.hashes; i++) {
                const h = fnv1a(key, i + 0x1234) % this.size;
                this.bitArray[h >>> 3] |= (1 << (h & 7));
            }
            return;
        }
        const [h1, h2] = BloomFilter.hashKey(key);
        this.addPrehashed(h1, h2);
    }

    /**
     * Return `false` if the key is definitely absent, or `true` if it may be present.
     * @param {string} key
     * @returns {boolean}
     */
    mightContain(key) {
        if (this.version === BLOOM_VERSION_V1) {
            for (let i = 0; i < this.hashes; i++) {
                const h = fnv1a(key, i + 0x1234) % this.size;
                if (!(this.bitArray[h >>> 3] & (1 << (h & 7)))) {
                    return false;
                }
            }
            return true;
        }

        const [h1, h2] = BloomFilter.hashKey(key);
        for (let i = 0; i < this.hashes; i++) {
            const combined = (h1 + Math.imul(i, h2) + Math.imul(i, i)) >>> 0;
            const bitPos = combined % this.size;
            if (!(this.bitArray[bitPos >>> 3] & (1 << (bitPos & 7)))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Serialize the Bloom filter bytes for persistence in an SSTable.
     * Version 2 includes a self-describing 8-byte `"BLMF"` header; v1 emits raw bit bytes.
     * @returns {Buffer}
     */
    serialize() {
        if (this.version === BLOOM_VERSION_V1) {
            return Buffer.from(this.bitArray);
        }

        const out = Buffer.allocUnsafe(BLOOM_HEADER_SIZE + this.bitArray.length);
        BLOOM_MAGIC.copy(out, 0);
        out.writeUInt8(BLOOM_VERSION_V2, 4);
        out.writeUInt8(this.hashes, 5);
        out.writeUInt16BE(0, 6);
        Buffer.from(this.bitArray).copy(out, BLOOM_HEADER_SIZE);
        return out;
    }

    /**
     * Deserialize a serialized Bloom filter buffer, dispatching between legacy v1 raw bytes
     * and self-describing v2 `"BLMF"` payloads.
     * @param {Buffer} buffer
     * @param {number|Object|null} [optionsOrHashes=null] - Legacy hash count or `{ version, hashes }`
     * @returns {BloomFilter}
     */
    static deserialize(buffer, optionsOrHashes = null) {
        const opts = typeof optionsOrHashes === 'number'
            ? { hashes: optionsOrHashes }
            : (optionsOrHashes || {});

        if (opts.version === BLOOM_VERSION_V1) {
            const hashes = opts.hashes ?? 3;
            const filter = new BloomFilter(buffer.length * 8, hashes, { version: BLOOM_VERSION_V1 });
            filter.bitArray = new Uint8Array(buffer);
            return filter;
        }

        const hasV2Magic = buffer.length >= BLOOM_HEADER_SIZE && buffer.subarray(0, 4).equals(BLOOM_MAGIC);
        if (opts.version === BLOOM_VERSION_V2 || hasV2Magic) {
            if (!hasV2Magic || buffer.length <= BLOOM_HEADER_SIZE) {
                throw new Error('Corrupt v2 BloomFilter payload: missing or truncated BLMF header');
            }
            const headerVersion = buffer.readUInt8(4);
            if (headerVersion !== BLOOM_VERSION_V2) {
                throw new Error(`Unsupported BloomFilter payload version ${headerVersion}`);
            }
            const hashes = buffer.readUInt8(5);
            const bitBytes = buffer.subarray(BLOOM_HEADER_SIZE);
            const filter = new BloomFilter(bitBytes.length * 8, hashes, { version: BLOOM_VERSION_V2 });
            filter.bitArray = new Uint8Array(bitBytes);
            return filter;
        }

        const hashes = opts.hashes ?? 3;
        const filter = new BloomFilter(buffer.length * 8, hashes, { version: BLOOM_VERSION_V1 });
        filter.bitArray = new Uint8Array(buffer);
        return filter;
    }
}
