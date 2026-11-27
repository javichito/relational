import ValidationError from '../../execution-engine/errors/ValidationError.js';

export const ZERO_LSN = 0n;
const MAX_LSN = 0xFFFFFFFFFFFFFFFFn;
const LSN_STRING_RE = /^([0-9a-fA-F]{1,8})\/([0-9a-fA-F]{1,8})$/;

/**
 * Parses a PostgreSQL LSN representation (`'H/L'` hex string, `BigInt`, or non-negative
 * safe integer) into an unsigned 64-bit `BigInt`.
 * @param {string|bigint|number} value - LSN value to parse
 * @returns {bigint}
 * @throws {ValidationError} With SQLSTATE `22P02` when the input is malformed or out of bounds
 */
export function parseLsn(value) {
    if (typeof value === 'bigint') {
        if (value < 0n || value > MAX_LSN) {
            throw new ValidationError(`invalid input syntax for type pg_lsn: "${value}"`, '22P02');
        }
        return value;
    }

    if (typeof value === 'number') {
        if (!Number.isSafeInteger(value) || value < 0) {
            throw new ValidationError(`invalid input syntax for type pg_lsn: "${value}"`, '22P02');
        }
        return BigInt(value);
    }

    if (typeof value === 'string') {
        const trimmed = value.trim();
        const match = LSN_STRING_RE.exec(trimmed);
        if (!match) {
            throw new ValidationError(`invalid input syntax for type pg_lsn: "${value}"`, '22P02');
        }
        const hi = BigInt(parseInt(match[1], 16));
        const lo = BigInt(parseInt(match[2], 16));
        return (hi << 32n) | lo;
    }

    throw new ValidationError(`invalid input syntax for type pg_lsn: "${String(value)}"`, '22P02');
}

/**
 * Formats an unsigned 64-bit LSN into PostgreSQL's canonical `'H/L'` uppercase hex string.
 * @param {string|bigint|number} lsn - LSN value
 * @returns {string}
 */
export function formatLsn(lsn) {
    const val = parseLsn(lsn);
    const hi = Number((val >> 32n) & 0xFFFFFFFFn);
    const lo = Number(val & 0xFFFFFFFFn);
    return `${hi.toString(16).toUpperCase()}/${lo.toString(16).toUpperCase()}`;
}

/**
 * Compares two LSN values, returning `-1`, `0`, or `1`.
 * @param {string|bigint|number} a - First LSN
 * @param {string|bigint|number} b - Second LSN
 * @returns {-1|0|1}
 */
export function compareLsn(a, b) {
    const va = parseLsn(a);
    const vb = parseLsn(b);
    if (va < vb) return -1;
    if (va > vb) return 1;
    return 0;
}

/**
 * Computes `a - b` in WAL sequence units (`BigInt`).
 * @param {string|bigint|number} a - Later LSN
 * @param {string|bigint|number} b - Earlier LSN
 * @returns {bigint}
 */
export function diffLsn(a, b) {
    return parseLsn(a) - parseLsn(b);
}
