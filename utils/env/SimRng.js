import crypto from 'node:crypto';

const MASK_64 = 0xffffffffffffffffn;
const SPLITMIX_INCREMENT = 0x9e3779b97f4a7c15n;
const SPLITMIX_MUL1 = 0xbf58476d1ce4e5b9n;
const SPLITMIX_MUL2 = 0x94d049bb133111ebn;
const FLOAT_SCALE = 9007199254740992; // 2^53 for exact IEEE-754 mantissa scaling

/**
 * Rotate a 64-bit unsigned BigInt left by `k` bits.
 * @param {bigint} value - Unsigned 64-bit integer
 * @param {bigint} k - Shift amount in bits
 * @returns {bigint}
 */
function rotl64(value, k) {
    return ((value << k) | (value >> (64n - k))) & MASK_64;
}

/**
 * Advance a SplitMix64 state word to produce well-mixed 64-bit seed words for xoshiro256**.
 * @param {bigint} state - Current 64-bit SplitMix64 state
 * @returns {{ nextState: bigint, output: bigint }}
 */
function splitMix64(state) {
    const nextState = (state + SPLITMIX_INCREMENT) & MASK_64;
    let z = nextState;
    z = ((z ^ (z >> 30n)) * SPLITMIX_MUL1) & MASK_64;
    z = ((z ^ (z >> 27n)) * SPLITMIX_MUL2) & MASK_64;
    z = (z ^ (z >> 31n)) & MASK_64;
    return { nextState, output: z };
}

/**
 * Parse a seed given as a bigint, safe integer, or decimal/hex string into an unsigned 64-bit BigInt.
 * @param {bigint|number|string} seed - Seed value to normalize
 * @returns {bigint}
 */
export function parseSeed(seed) {
    if (typeof seed === 'bigint') {
        return BigInt.asUintN(64, seed);
    }
    if (typeof seed === 'number') {
        if (!Number.isSafeInteger(seed)) {
            throw new TypeError(`Invalid numeric seed "${seed}": expected a safe integer`);
        }
        return BigInt.asUintN(64, BigInt(seed));
    }
    if (typeof seed === 'string') {
        const trimmed = seed.trim();
        if (/^0x[0-9a-fA-F]+$/.test(trimmed) || /^-?\d+$/.test(trimmed)) {
            return BigInt.asUintN(64, BigInt(trimmed));
        }
        throw new TypeError(`Invalid string seed "${seed}": expected decimal or 0x-prefixed hex`);
    }
    throw new TypeError(`Invalid seed type "${typeof seed}": expected bigint, number, or string`);
}

/**
 * Deterministic 64-bit PRNG (`xoshiro256**` seeded via SplitMix64) used across all simulated subsystems.
 * Forking creates independent child streams so subsystem perturbations stay isolated.
 */
export class SimRng {
    /**
     * @param {bigint|number|string} seed - Deterministic 64-bit seed
     * @param {Object} [options={}]
     * @param {boolean} [options.buggifyEnabled=false] - Whether `buggify(p)` can return true
     */
    constructor(seed, options = {}) {
        this.seed = parseSeed(seed);
        this.buggifyEnabled = Boolean(options.buggifyEnabled);

        let sm = this.seed;
        const words = new Array(4);
        for (let i = 0; i < 4; i++) {
            const step = splitMix64(sm);
            sm = step.nextState;
            words[i] = step.output;
        }
        // xoshiro256** has an all-zero fixed point; guarantee a non-zero initial state.
        if (words[0] === 0n && words[1] === 0n && words[2] === 0n && words[3] === 0n) {
            words[0] = 1n;
        }
        this._s0 = words[0];
        this._s1 = words[1];
        this._s2 = words[2];
        this._s3 = words[3];
    }

    /**
     * Advance state and return the next unsigned 64-bit integer.
     * @returns {bigint}
     */
    nextUint64() {
        const result = (rotl64((this._s1 * 5n) & MASK_64, 7n) * 9n) & MASK_64;
        const t = (this._s1 << 17n) & MASK_64;

        this._s2 ^= this._s0;
        this._s3 ^= this._s1;
        this._s1 ^= this._s2;
        this._s0 ^= this._s3;

        this._s2 ^= t;
        this._s3 = rotl64(this._s3, 45n);

        return result;
    }

    /**
     * Return the next unsigned 32-bit integer in `[0, 2^32 - 1]`.
     * @returns {number}
     */
    nextUint32() {
        return Number(this.nextUint64() >> 32n) >>> 0;
    }

    /**
     * Return a deterministic floating-point number uniformly distributed in `[0, 1)`.
     * @returns {number}
     */
    nextFloat() {
        return Number(this.nextUint64() >> 11n) / FLOAT_SCALE;
    }

    /**
     * Return an unbiased integer uniformly distributed in `[min, max]` inclusive.
     * @param {number} min - Inclusive lower bound (safe integer)
     * @param {number} max - Inclusive upper bound (safe integer)
     * @returns {number}
     */
    nextInt(min, max) {
        if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max) || min > max) {
            throw new RangeError(`Invalid nextInt bounds [${min}, ${max}]`);
        }
        if (min === max) {
            return min;
        }
        const span = BigInt(max) - BigInt(min) + 1n;
        const limit = (MASK_64 / span) * span;
        let sample = this.nextUint64();
        while (sample >= limit) {
            sample = this.nextUint64();
        }
        return Number(BigInt(min) + (sample % span));
    }

    /**
     * Return true with the given probability in `[0, 1]`.
     * @param {number} probability - Trigger probability
     * @returns {boolean}
     */
    chance(probability) {
        if (probability <= 0) {
            return false;
        }
        if (probability >= 1) {
            return true;
        }
        return this.nextFloat() < probability;
    }

    /**
     * FoundationDB-style fault/edge-case trigger that fires only when buggify mode is enabled.
     * @param {number} probability - Trigger probability when enabled
     * @returns {boolean}
     */
    buggify(probability) {
        if (!this.buggifyEnabled) {
            return false;
        }
        return this.chance(probability);
    }

    /**
     * Select one element uniformly at random from a non-empty array.
     * @template T
     * @param {T[]} items - Non-empty source array
     * @returns {T}
     */
    pick(items) {
        if (!Array.isArray(items) || items.length === 0) {
            throw new RangeError('SimRng.pick requires a non-empty array');
        }
        return items[this.nextInt(0, items.length - 1)];
    }

    /**
     * Deterministically shuffle an array in-place using Fisher-Yates and return it.
     * @template T
     * @param {T[]} items - Array to shuffle in place
     * @returns {T[]}
     */
    shuffle(items) {
        for (let i = items.length - 1; i > 0; i--) {
            const j = this.nextInt(0, i);
            const tmp = items[i];
            items[i] = items[j];
            items[j] = tmp;
        }
        return items;
    }

    /**
     * Generate a deterministic Buffer of `length` pseudo-random bytes.
     * @param {number} length - Byte length (>= 0)
     * @returns {Buffer}
     */
    randomBytes(length) {
        if (!Number.isSafeInteger(length) || length < 0) {
            throw new RangeError(`Invalid randomBytes length "${length}"`);
        }
        const buf = Buffer.allocUnsafe(length);
        let offset = 0;
        while (offset + 8 <= length) {
            buf.writeBigUInt64LE(this.nextUint64(), offset);
            offset += 8;
        }
        if (offset < length) {
            const tail = Buffer.allocUnsafe(8);
            tail.writeBigUInt64LE(this.nextUint64(), 0);
            tail.copy(buf, offset, 0, length - offset);
        }
        return buf;
    }

    /**
     * Generate a deterministic RFC 4122 version-4 UUID string.
     * @returns {string}
     */
    randomUUID() {
        const bytes = this.randomBytes(16);
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        const hex = bytes.toString('hex');
        return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
    }

    /**
     * Derive an independent child PRNG stream bound to this PRNG's current step and a subsystem label.
     * @param {string} label - Subsystem identifier
     * @returns {SimRng}
     */
    fork(label) {
        const hash = crypto.createHash('sha256');
        const wordBuf = Buffer.allocUnsafe(8);
        wordBuf.writeBigUInt64BE(this.nextUint64(), 0);
        hash.update(wordBuf);
        hash.update(String(label ?? ''));
        const digest = hash.digest();
        const derivedSeed = digest.readBigUInt64BE(0);
        return new SimRng(derivedSeed, { buggifyEnabled: this.buggifyEnabled });
    }

    /**
     * Return a deterministic SHA-256 hex digest of the internal PRNG state for determinism checks.
     * @returns {string}
     */
    stateHash() {
        const buf = Buffer.allocUnsafe(32);
        buf.writeBigUInt64BE(this._s0, 0);
        buf.writeBigUInt64BE(this._s1, 8);
        buf.writeBigUInt64BE(this._s2, 16);
        buf.writeBigUInt64BE(this._s3, 24);
        return crypto.createHash('sha256').update(buf).digest('hex');
    }
}
