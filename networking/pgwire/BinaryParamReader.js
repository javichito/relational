/**
 * Binary parameter deserialization for the pgwire Bind message.
 *
 * Converts PostgreSQL binary-encoded parameter buffers (format code 1) directly
 * into native execution-engine runtime values so Extended Query execution avoids
 * intermediate SQL string formatting.
 *
 * Reference: https://www.postgresql.org/docs/current/protocol-overview.html#PROTOCOL-FORMAT-CODES
 */

import {
    Decimal,
    IntervalValue,
    formatIsoInterval,
    parseDate,
    parseTime,
    parseTimestamp,
    parseTimestampTZ,
    ByteaValue,
    ArrayValue,
    parseJson,
    parseJsonb,
    uuidFromBytes
} from '../../execution-engine/ValueUtils.js';
import { getArrayElementOid, oidToInternalType } from './PgTypeOids.js';

// PostgreSQL epoch: 2000-01-01T00:00:00Z (days/microseconds are relative to this)
const PG_EPOCH_MS = Date.UTC(2000, 0, 1);
const PG_EPOCH_DAYS_OFFSET = PG_EPOCH_MS / 86_400_000;
const UNIX_EPOCH_DAYS = PG_EPOCH_DAYS_OFFSET;

/**
 * Pads a number to a fixed width with leading zeros.
 * @param {number|bigint} n
 * @param {number} width
 * @returns {string}
 */
function pad(n, width) {
    return String(n).padStart(width, '0');
}

/**
 * Converts a PostgreSQL binary DATE (int32 days since 2000-01-01) to a DateValue.
 * @param {Buffer} buf - 4-byte buffer
 * @returns {import('../../execution-engine/ValueUtils.js').DateValue}
 */
function readDate(buf) {
    const pgDays = buf.readInt32BE(0);
    const ms = (UNIX_EPOCH_DAYS + pgDays) * 86_400_000;
    const d = new Date(ms);
    return parseDate(
        `${pad(d.getUTCFullYear(), 4)}-${pad(d.getUTCMonth() + 1, 2)}-${pad(d.getUTCDate(), 2)}`
    );
}

/**
 * Converts a PostgreSQL binary TIME (int64 microseconds since midnight) to a TimeValue.
 * @param {Buffer} buf - 8-byte buffer
 * @returns {import('../../execution-engine/ValueUtils.js').TimeValue}
 */
function readTime(buf) {
    const micros = buf.readBigInt64BE(0);
    if (micros < 0n || micros >= 86_400_000_000n) {
        const err = new Error(`Invalid TIME binary parameter: microseconds out of range (${micros})`);
        err.code = '22P03';
        throw err;
    }
    const totalSeconds = micros / 1_000_000n;
    const remMicros = micros % 1_000_000n;
    const hours = Number(totalSeconds / 3600n);
    const minutes = Number((totalSeconds % 3600n) / 60n);
    const seconds = Number(totalSeconds % 60n);
    const base = `${pad(hours, 2)}:${pad(minutes, 2)}:${pad(seconds, 2)}`;
    return parseTime(remMicros === 0n ? base : `${base}.${pad(remMicros, 6)}`);
}

/**
 * Formats a PostgreSQL binary int64 microsecond offset (relative to 2000-01-01) as
 * an ISO timestamp string. Uses Euclidean floor division so pre-2000 negative
 * offsets keep fractional microseconds non-negative.
 * @param {Buffer} buf - 8-byte buffer
 * @returns {string}
 */
function readTimestampIso(buf) {
    const microseconds = buf.readBigInt64BE(0);
    let msOffset = microseconds / 1000n;
    let remMicros = microseconds % 1000n;
    if (remMicros < 0n) {
        remMicros += 1000n;
        msOffset -= 1n;
    }

    const totalMs = PG_EPOCH_MS + Number(msOffset);
    const d = new Date(totalMs);

    const datePart = `${pad(d.getUTCFullYear(), 4)}-${pad(d.getUTCMonth() + 1, 2)}-${pad(d.getUTCDate(), 2)}`;
    const timePart = `${pad(d.getUTCHours(), 2)}:${pad(d.getUTCMinutes(), 2)}:${pad(d.getUTCSeconds(), 2)}`;

    const totalMicros = d.getUTCMilliseconds() * 1000 + Number(remMicros);
    if (totalMicros === 0) return `${datePart}T${timePart}`;
    return `${datePart}T${timePart}.${pad(totalMicros, 6)}`;
}

/**
 * Converts a PostgreSQL binary NUMERIC buffer into a Decimal instance.
 * Wire layout: int16 ndigits, int16 weight, uint16 sign, int16 dscale, uint16 digits[ndigits] (base 10000).
 * @param {Buffer} buf
 * @returns {Decimal}
 */
function readNumeric(buf) {
    if (buf.length < 8) {
        const err = new Error(`Invalid NUMERIC binary parameter: expected at least 8 bytes, got ${buf.length}`);
        err.code = '22P03';
        throw err;
    }
    const ndigits = buf.readInt16BE(0);
    const weight = buf.readInt16BE(2);
    const sign = buf.readUInt16BE(4);
    const dscale = buf.readInt16BE(6);

    if (ndigits < 0 || buf.length !== 8 + ndigits * 2) {
        const err = new Error(`Invalid NUMERIC binary parameter: length mismatch (${buf.length} bytes for ${ndigits} digits)`);
        err.code = '22P03';
        throw err;
    }
    if (sign === 0xC000) {
        return new Decimal(NaN);
    }
    if (sign !== 0x0000 && sign !== 0x4000) {
        const err = new Error(`Unsupported NUMERIC binary sign flag: 0x${sign.toString(16)}`);
        err.code = '22P03';
        throw err;
    }
    if (ndigits === 0) {
        return new Decimal(0);
    }

    const digits = [];
    for (let i = 0; i < ndigits; i++) {
        const d = buf.readUInt16BE(8 + i * 2);
        if (d > 9999) {
            const err = new Error(`Invalid NUMERIC base-10000 digit: ${d}`);
            err.code = '22P03';
            throw err;
        }
        digits.push(d);
    }

    let intPart = '';
    if (weight < 0) {
        intPart = '0';
    } else {
        for (let i = 0; i <= weight; i++) {
            const d = i < ndigits ? digits[i] : 0;
            intPart += i === 0 ? String(d) : pad(d, 4);
        }
    }

    let fracPart = '';
    const fracStart = Math.max(0, weight + 1);
    if (weight < -1) {
        fracPart += '0'.repeat((-weight - 1) * 4);
    }
    for (let i = fracStart; i < ndigits; i++) {
        fracPart += pad(digits[i], 4);
    }

    if (dscale > 0) {
        fracPart = fracPart.length >= dscale
            ? fracPart.slice(0, dscale)
            : fracPart.padEnd(dscale, '0');
    } else if (fracPart.length > 0) {
        fracPart = fracPart.replace(/0+$/, '');
    }

    const prefix = sign === 0x4000 ? '-' : '';
    const str = fracPart.length > 0 ? `${prefix}${intPart}.${fracPart}` : `${prefix}${intPart}`;
    return new Decimal(str);
}

/**
 * Decodes a 16-byte PostgreSQL binary INTERVAL parameter into an IntervalValue.
 * Layout: int64 microseconds, int32 days, int32 months.
 * @param {Buffer} buf - 16-byte binary buffer
 * @returns {IntervalValue}
 */
function readInterval(buf) {
    const totalMicros = buf.readBigInt64BE(0);
    const days = buf.readInt32BE(8);
    const totalMonths = buf.readInt32BE(12);

    const years = Math.trunc(totalMonths / 12);
    const months = totalMonths % 12;

    const neg = totalMicros < 0n;
    const absMicros = neg ? -totalMicros : totalMicros;
    const absHours = Number(absMicros / 3_600_000_000n);
    const remAfterHours = absMicros % 3_600_000_000n;
    const absMinutes = Number(remAfterHours / 60_000_000n);
    const remMicros = remAfterHours % 60_000_000n;
    const absSeconds = Number(remMicros) / 1_000_000;

    return new IntervalValue(formatIsoInterval({
        years,
        months,
        days,
        hours: neg ? -absHours : absHours,
        minutes: neg ? -absMinutes : absMinutes,
        seconds: neg ? -absSeconds : absSeconds
    }));
}

/**
 * Validates that a binary parameter buffer has the expected byte length.
 * @param {Buffer} buf - The parameter buffer
 * @param {number} expected - Expected byte count
 * @param {string} typeName - Human-readable type name for error messages
 * @throws {Error} If buffer length doesn't match (SQLSTATE 22P03)
 */
function assertLen(buf, expected, typeName) {
    if (buf.length !== expected) {
        const err = new Error(
            `Invalid ${typeName} binary parameter: expected ${expected} bytes, got ${buf.length}`
        );
        err.code = '22P03';
        throw err;
    }
}

/**
 * OID-keyed dispatch table mapping PostgreSQL type OIDs to their native binary decoders.
 * @type {Map<number, (buf: Buffer) => *>}
 */
const BINARY_DECODERS = new Map([
    [16, (buf) => {
        assertLen(buf, 1, 'BOOL');
        return buf[0] !== 0;
    }],
    [21, (buf) => {
        assertLen(buf, 2, 'INT2');
        return buf.readInt16BE(0);
    }],
    [23, (buf) => {
        assertLen(buf, 4, 'INT4');
        return buf.readInt32BE(0);
    }],
    [20, (buf) => {
        assertLen(buf, 8, 'INT8');
        return buf.readBigInt64BE(0);
    }],
    [700, (buf) => {
        assertLen(buf, 4, 'FLOAT4');
        return buf.readFloatBE(0);
    }],
    [701, (buf) => {
        assertLen(buf, 8, 'FLOAT8');
        return buf.readDoubleBE(0);
    }],
    [1700, (buf) => readNumeric(buf)],
    [25,   (buf) => buf.toString('utf8')],
    [1042, (buf) => buf.toString('utf8')],
    [1043, (buf) => buf.toString('utf8')],
    [1082, (buf) => {
        assertLen(buf, 4, 'DATE');
        return readDate(buf);
    }],
    [1083, (buf) => {
        assertLen(buf, 8, 'TIME');
        return readTime(buf);
    }],
    [1114, (buf) => {
        assertLen(buf, 8, 'TIMESTAMP');
        return parseTimestamp(readTimestampIso(buf));
    }],
    [1184, (buf) => {
        assertLen(buf, 8, 'TIMESTAMPTZ');
        return parseTimestampTZ(readTimestampIso(buf) + 'Z');
    }],
    [1186, (buf) => {
        assertLen(buf, 16, 'INTERVAL');
        return readInterval(buf);
    }],
    [17,   (buf) => new ByteaValue(Buffer.from(buf))],
    [114,  (buf) => parseJson(buf.toString('utf8'))],
    [3802, (buf) => {
        if (buf.length < 1 || buf[0] !== 1) {
            const err = new Error('Invalid JSONB binary parameter: unsupported version byte');
            err.code = '22P03';
            throw err;
        }
        return parseJsonb(buf.subarray(1).toString('utf8'));
    }],
    [2950, (buf) => {
        assertLen(buf, 16, 'UUID');
        return uuidFromBytes(buf);
    }],
]);

/**
 * Decodes a PostgreSQL binary 1-dimensional array payload into an `ArrayValue`.
 * Header format: int32 ndim, int32 hasNull, int32 elementOid, followed (if ndim > 0)
 * by int32 dimLength, int32 lowerBound, and int32 length-prefixed elements (-1 = NULL).
 * @param {Buffer} buf - Raw binary array payload
 * @param {number} expectedElemOid - Element PostgreSQL OID derived from array OID
 * @returns {ArrayValue}
 */
function readBinaryArray(buf, expectedElemOid) {
    if (buf.length < 12) {
        const err = new Error(`Invalid ARRAY binary parameter: truncated header (${buf.length} bytes)`);
        err.code = '22P03';
        throw err;
    }
    const ndim = buf.readInt32BE(0);
    // bytes 4..8 are hasNull flag
    const wireElemOid = buf.readInt32BE(8);
    const elemOid = expectedElemOid || wireElemOid;
    const elemType = oidToInternalType(elemOid) || 'TEXT';

    if (ndim === 0) {
        return new ArrayValue([], elemType);
    }
    if (ndim !== 1) {
        const err = new Error(`Unsupported multidimensional binary array (${ndim} dimensions)`);
        err.code = '0A000';
        throw err;
    }
    if (buf.length < 20) {
        const err = new Error('Invalid ARRAY binary parameter: truncated dimension header');
        err.code = '22P03';
        throw err;
    }
    const count = buf.readInt32BE(12);
    if (count < 0) {
        const err = new Error(`Invalid ARRAY binary element count: ${count}`);
        err.code = '22P03';
        throw err;
    }
    let offset = 20;
    const elements = new Array(count);
    for (let i = 0; i < count; i++) {
        if (offset + 4 > buf.length) {
            const err = new Error('Invalid ARRAY binary parameter: truncated element length');
            err.code = '22P03';
            throw err;
        }
        const elemLen = buf.readInt32BE(offset);
        offset += 4;
        if (elemLen === -1) {
            elements[i] = null;
        } else {
            if (elemLen < 0 || offset + elemLen > buf.length) {
                const err = new Error('Invalid ARRAY binary parameter: truncated element payload');
                err.code = '22P03';
                throw err;
            }
            const slice = buf.subarray(offset, offset + elemLen);
            offset += elemLen;
            elements[i] = readBinaryParam(slice, elemOid);
        }
    }
    return new ArrayValue(elements, elemType);
}

/**
 * Deserializes a binary-format parameter value into its native execution-engine value.
 * Falls back to UTF-8 decoding for unrecognized OIDs.
 * @param {Buffer} buf - Raw parameter bytes from the Bind message
 * @param {number} oid - PostgreSQL type OID (from Parse or Binder inference)
 * @returns {*} Native runtime value
 */
export function readBinaryParam(buf, oid) {
    const decoder = BINARY_DECODERS.get(oid);
    if (decoder) return decoder(buf);
    const elemOid = getArrayElementOid(oid);
    if (elemOid !== null) return readBinaryArray(buf, elemOid);
    return buf.toString('utf8');
}
