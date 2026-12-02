/**
 * Binary result serialization for PgWire DataRow messages (result format code 1).
 *
 * Encodes engine output values into PostgreSQL's big-endian binary wire format
 * so clients using `binaryTransfer=true` (such as pgjdbc) receive exact binary
 * payloads matching the column's declared OID.
 */

import {
    Decimal,
    decomposeInterval,
    isArrayValue,
    isBytea,
    isInterval,
    isJsonOrJsonb,
    isUuid,
    parseArrayLiteral,
    parseBytea,
    parseInterval,
    parseJson,
    parseJsonb,
    parseUuid
} from '../../execution-engine/ValueUtils.js';
import { getArrayElementOid, oidToInternalType } from './PgTypeOids.js';

const PG_EPOCH_MS = Date.UTC(2000, 0, 1);

/**
 * Encodes a DATE string ("YYYY-MM-DD") as 4-byte int32 days since 2000-01-01.
 * @param {*} val
 * @returns {Buffer}
 */
function writeDate(val) {
    const [y, m, d] = String(val).split('-').map(Number);
    const days = Math.round((Date.UTC(y, m - 1, d) - PG_EPOCH_MS) / 86_400_000);
    const buf = Buffer.alloc(4);
    buf.writeInt32BE(days, 0);
    return buf;
}

/**
 * Encodes a TIME string ("HH:MM:SS[.ffffff]") as 8-byte int64 microseconds since midnight.
 * @param {*} val
 * @returns {Buffer}
 */
function writeTime(val) {
    const match = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?$/.exec(String(val));
    if (!match) {
        return Buffer.from(String(val), 'utf8');
    }
    const h = BigInt(match[1]);
    const m = BigInt(match[2]);
    const s = BigInt(match[3]);
    const frac = match[4] ? BigInt(match[4].padEnd(6, '0')) : 0n;
    const micros = ((h * 3600n + m * 60n + s) * 1_000_000n) + frac;
    const buf = Buffer.alloc(8);
    buf.writeBigInt64BE(micros, 0);
    return buf;
}

/**
 * Encodes a TIMESTAMP string ("YYYY-MM-DD[T ]HH:MM:SS[.ffffff]") as 8-byte int64
 * microseconds since 2000-01-01 00:00:00.
 * @param {*} val
 * @returns {Buffer}
 */
function writeTimestamp(val) {
    const match = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?$/.exec(String(val));
    if (!match) {
        return Buffer.from(String(val), 'utf8');
    }
    const ms = Date.UTC(
        Number(match[1]),
        Number(match[2]) - 1,
        Number(match[3]),
        Number(match[4]),
        Number(match[5]),
        Number(match[6])
    );
    const fracMicros = match[7] ? BigInt(match[7].padEnd(6, '0')) : 0n;
    const micros = (BigInt(ms - PG_EPOCH_MS) * 1000n) + fracMicros;
    const buf = Buffer.alloc(8);
    buf.writeBigInt64BE(micros, 0);
    return buf;
}

/**
 * Encodes a TIMESTAMPTZ ISO string as 8-byte int64 UTC microseconds since 2000-01-01T00:00:00Z.
 * @param {*} val
 * @returns {Buffer}
 */
function writeTimestampTz(val) {
    const str = String(val);
    const ms = Date.parse(str);
    if (Number.isNaN(ms)) {
        return Buffer.from(str, 'utf8');
    }
    let subMsMicros = 0n;
    const fracMatch = /\.(\d{1,6})(?:Z|[+-]\d{2}:\d{2})$/.exec(str);
    if (fracMatch) {
        const padded = fracMatch[1].padEnd(6, '0');
        subMsMicros = BigInt(padded.slice(3, 6));
    }
    const micros = (BigInt(ms - PG_EPOCH_MS) * 1000n) + subMsMicros;
    const buf = Buffer.alloc(8);
    buf.writeBigInt64BE(micros, 0);
    return buf;
}

/**
 * Encodes an INTERVAL value into PostgreSQL's 16-byte big-endian binary format:
 *   int64 microseconds, int32 days, int32 months.
 * @param {*} val - IntervalValue or interval string
 * @returns {Buffer}
 */
function writeInterval(val) {
    const iv = isInterval(val) ? val : parseInterval(String(val));
    const { years = 0, months = 0, days = 0, hours = 0, minutes = 0, seconds = 0 } = decomposeInterval(iv);
    const totalMonths = Math.trunc(years) * 12 + Math.trunc(months);
    const totalMicros =
        BigInt(Math.trunc(hours)) * 3_600_000_000n +
        BigInt(Math.trunc(minutes)) * 60_000_000n +
        BigInt(Math.round(seconds * 1_000_000));

    const buf = Buffer.alloc(16);
    buf.writeBigInt64BE(totalMicros, 0);
    buf.writeInt32BE(Math.trunc(days), 8);
    buf.writeInt32BE(totalMonths, 12);
    return buf;
}

/**
 * Encodes a NUMERIC/DECIMAL value into PostgreSQL's base-10000 binary wire format:
 *   int16 ndigits, int16 weight, uint16 sign, int16 dscale, uint16 digits[ndigits].
 * @param {*} val
 * @returns {Buffer}
 */
function writeNumeric(val) {
    const dec = new Decimal(String(val));
    if (dec.isNaN()) {
        const buf = Buffer.alloc(8);
        buf.writeInt16BE(0, 0);
        buf.writeInt16BE(0, 2);
        buf.writeUInt16BE(0xC000, 4);
        buf.writeInt16BE(0, 6);
        return buf;
    }

    const isNeg = dec.isNegative() && !dec.isZero();
    const absStr = dec.abs().toFixed();
    const dotIdx = absStr.indexOf('.');
    const intPart = dotIdx === -1 ? absStr : absStr.slice(0, dotIdx);
    const fracPart = dotIdx === -1 ? '' : absStr.slice(dotIdx + 1);
    const dscale = fracPart.length;

    if (dec.isZero()) {
        const buf = Buffer.alloc(8);
        buf.writeInt16BE(0, 0);
        buf.writeInt16BE(0, 2);
        buf.writeUInt16BE(0x0000, 4);
        buf.writeInt16BE(dscale, 6);
        return buf;
    }

    const paddedInt = intPart.padStart(Math.ceil(intPart.length / 4) * 4, '0');
    const intGroups = [];
    for (let i = 0; i < paddedInt.length; i += 4) {
        intGroups.push(parseInt(paddedInt.slice(i, i + 4), 10));
    }

    const fracGroups = [];
    if (fracPart.length > 0) {
        const paddedFrac = fracPart.padEnd(Math.ceil(fracPart.length / 4) * 4, '0');
        for (let i = 0; i < paddedFrac.length; i += 4) {
            fracGroups.push(parseInt(paddedFrac.slice(i, i + 4), 10));
        }
    }

    const allGroups = [...intGroups, ...fracGroups];
    let firstNonZero = 0;
    while (firstNonZero < allGroups.length && allGroups[firstNonZero] === 0) {
        firstNonZero++;
    }
    let lastNonZero = allGroups.length - 1;
    while (lastNonZero >= firstNonZero && allGroups[lastNonZero] === 0) {
        lastNonZero--;
    }

    const digits = allGroups.slice(firstNonZero, lastNonZero + 1);
    const weight = (intGroups.length - 1) - firstNonZero;
    const sign = isNeg ? 0x4000 : 0x0000;

    const buf = Buffer.alloc(8 + digits.length * 2);
    buf.writeInt16BE(digits.length, 0);
    buf.writeInt16BE(weight, 2);
    buf.writeUInt16BE(sign, 4);
    buf.writeInt16BE(dscale, 6);
    for (let i = 0; i < digits.length; i++) {
        buf.writeUInt16BE(digits[i], 8 + i * 2);
    }
    return buf;
}

/**
 * Serializes a non-null engine output value into PostgreSQL binary wire bytes
 * according to the column's PostgreSQL type OID.
 * @param {*} val - Non-null output value
 * @param {number} typeOid - PostgreSQL type OID
 * @returns {Buffer} Binary payload bytes (without length prefix)
 */
export function writeBinaryValue(val, typeOid) {
    switch (typeOid) {
        case 16: { // BOOL
            const boolVal = typeof val === 'boolean'
                ? val
                : ['true', 't', '1', 'yes', 'y', 'on'].includes(String(val).toLowerCase());
            return Buffer.from([boolVal ? 1 : 0]);
        }
        case 21: { // INT2
            const buf = Buffer.alloc(2);
            buf.writeInt16BE(Number(val), 0);
            return buf;
        }
        case 23: { // INT4
            const buf = Buffer.alloc(4);
            buf.writeInt32BE(Number(val), 0);
            return buf;
        }
        case 20: { // INT8
            const buf = Buffer.alloc(8);
            buf.writeBigInt64BE(BigInt(val), 0);
            return buf;
        }
        case 700: { // FLOAT4
            const buf = Buffer.alloc(4);
            buf.writeFloatBE(Number(val), 0);
            return buf;
        }
        case 701: { // FLOAT8
            const buf = Buffer.alloc(8);
            buf.writeDoubleBE(Number(val), 0);
            return buf;
        }
        case 1082:
            return writeDate(val);
        case 1083:
            return writeTime(val);
        case 1114:
            return writeTimestamp(val);
        case 1184:
            return writeTimestampTz(val);
        case 1186:
            return writeInterval(val);
        case 1700:
            return writeNumeric(val);
        case 17: // BYTEA
            if (isBytea(val)) return Buffer.from(val.buffer);
            if (Buffer.isBuffer(val)) return Buffer.from(val);
            return parseBytea(String(val)).buffer;
        case 2950: // UUID
            return isUuid(val) ? val.toBytes() : parseUuid(String(val)).toBytes();
        case 114: // JSON
            return Buffer.from(isJsonOrJsonb(val) ? val.value : parseJson(String(val)).value, 'utf8');
        case 3802: { // JSONB: 1-byte version prefix (0x01) + UTF-8 JSON text
            const jsonText = isJsonOrJsonb(val) ? val.value : parseJsonb(String(val)).value;
            const textBuf = Buffer.from(jsonText, 'utf8');
            const out = Buffer.alloc(1 + textBuf.length);
            out.writeUInt8(1, 0);
            textBuf.copy(out, 1);
            return out;
        }
        default: {
            const elemOid = getArrayElementOid(typeOid);
            if (elemOid !== null) {
                return writeBinaryArray(val, elemOid);
            }
            return Buffer.from(String(val), 'utf8');
        }
    }
}

/**
 * Encodes an array value (wrapper or `{...}` wire string) into PostgreSQL's 1-D binary array payload.
 * @param {*} val - ArrayValue or canonical text array literal
 * @param {number} elemOid - Element PostgreSQL type OID
 * @returns {Buffer}
 */
function writeBinaryArray(val, elemOid) {
    const elemType = oidToInternalType(elemOid) || 'TEXT';
    const elements = isArrayValue(val)
        ? val.elements
        : parseArrayLiteral(String(val), elemType).elements;

    if (elements.length === 0) {
        const emptyHdr = Buffer.alloc(12);
        emptyHdr.writeInt32BE(0, 0); // ndim = 0
        emptyHdr.writeInt32BE(0, 4); // hasNull = 0
        emptyHdr.writeInt32BE(elemOid, 8);
        return emptyHdr;
    }

    const hasNull = elements.some(e => e === null || e === undefined) ? 1 : 0;
    const header = Buffer.alloc(20);
    header.writeInt32BE(1, 0);               // ndim = 1
    header.writeInt32BE(hasNull, 4);         // hasNull
    header.writeInt32BE(elemOid, 8);         // element OID
    header.writeInt32BE(elements.length, 12); // dimension 1 size
    header.writeInt32BE(1, 16);              // lower bound = 1

    const chunks = [header];
    for (const elem of elements) {
        if (elem === null || elem === undefined) {
            const nullLen = Buffer.alloc(4);
            nullLen.writeInt32BE(-1, 0);
            chunks.push(nullLen);
        } else {
            const payload = writeBinaryValue(elem, elemOid);
            const lenBuf = Buffer.alloc(4);
            lenBuf.writeInt32BE(payload.length, 0);
            chunks.push(lenBuf, payload);
        }
    }
    return Buffer.concat(chunks);
}
