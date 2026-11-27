import Decimal from 'decimal.js';
import {
    DateValue, TimeValue, TimestampValue, TimestampTZValue, IntervalValue,
    UuidValue, ByteaValue, JsonValue, JsonbValue, ArrayValue,
    isDate, isTime, isTimestamp, isTimestampTZ, isInterval, isDecimal,
    isUuid, isBytea, isJson, isJsonb, isArrayValue
} from '../../execution-engine/ValueUtils.js';

// Type tags for binary encoding
const TYPE_NULL = 0x00;
const TYPE_FALSE = 0x01;
const TYPE_TRUE = 0x02;
const TYPE_INT64 = 0x03;
const TYPE_FLOAT64 = 0x04;
const TYPE_STRING = 0x05;
const TYPE_OBJECT = 0x06;
const TYPE_BIGINT = 0x07;
const TYPE_DECIMAL = 0x08;
const TYPE_DATE = 0x09;
const TYPE_TIME = 0x0A;
const TYPE_TIMESTAMP = 0x0B;
const TYPE_TIMESTAMPTZ = 0x0C;
const TYPE_INTERVAL = 0x0D;
const TYPE_BLOB_REF = 0x0E;
const TYPE_UUID = 0x0F;
const TYPE_BYTEA = 0x10;
const TYPE_JSON = 0x11;
const TYPE_JSONB = 0x12;
const TYPE_ARRAY = 0x13;

// Security limits - generous but bounded
const MAX_RECURSION_DEPTH = 50;

/**
 * Compact pointer to an out-of-line value stored inside an immutable `.blob` file.
 */
export class BlobRef {
    /**
     * @param {number} blobId - Numeric `.blob` file identifier
     * @param {number} offset - Byte offset of the record within the `.blob` file
     * @param {number} recordLen - Physical stored record byte length (13-byte header + payload)
     * @param {number} rawLen - Uncompressed encoded value length in bytes
     */
    constructor(blobId, offset, recordLen, rawLen) {
        this.blobId = blobId;
        this.offset = offset;
        this.recordLen = recordLen;
        this.rawLen = rawLen;
    }
}

/**
 * Check whether a value is a WiscKey/TOAST out-of-line `BlobRef` pointer.
 * @param {*} value
 * @returns {boolean}
 */
export function isBlobRef(value) {
    return value instanceof BlobRef;
}

/**
 * Encodes a JavaScript value into a binary Buffer.
 * @param {*} value - The value to encode.
 * @returns {Buffer} The encoded binary representation.
 */
export function encode(value) {
    if (value === null || value === undefined) {
        return Buffer.from([TYPE_NULL]);
    }

    if (typeof value === 'boolean') {
        return Buffer.from([value ? TYPE_TRUE : TYPE_FALSE]);
    }

    if (typeof value === 'bigint') {
        const str = value.toString();
        const strBuf = Buffer.from(str);
        const buf = Buffer.alloc(1 + 4 + strBuf.length);
        buf.writeUInt8(TYPE_BIGINT, 0);
        buf.writeUInt32BE(strBuf.length, 1);
        strBuf.copy(buf, 5);
        return buf;
    }

    if (typeof value === 'number') {
        // Use Int64 for safe integers, Float64 for decimals/large numbers
        if (Number.isSafeInteger(value)) {
            const buf = Buffer.alloc(9);
            buf.writeUInt8(TYPE_INT64, 0);
            buf.writeBigInt64BE(BigInt(value), 1);
            return buf;
        }
        const buf = Buffer.alloc(9);
        buf.writeUInt8(TYPE_FLOAT64, 0);
        buf.writeDoubleBE(value, 1);
        return buf;
    }

    if (typeof value === 'string') {
        const strBuf = Buffer.from(value);
        const buf = Buffer.alloc(1 + 4 + strBuf.length);
        buf.writeUInt8(TYPE_STRING, 0);
        buf.writeUInt32BE(strBuf.length, 1);
        strBuf.copy(buf, 5);
        return buf;
    }

    // Temporal types (must check before generic object)
    if (isDate(value)) {
        return encodeTemporalString(TYPE_DATE, value.value);
    }
    if (isTime(value)) {
        return encodeTemporalString(TYPE_TIME, value.value);
    }
    if (isTimestamp(value)) {
        return encodeTemporalString(TYPE_TIMESTAMP, value.value);
    }
    if (isTimestampTZ(value)) {
        return encodeTemporalString(TYPE_TIMESTAMPTZ, value.value);
    }
    if (isInterval(value)) {
        return encodeTemporalString(TYPE_INTERVAL, value.value);
    }

    // Extended core PostgreSQL types (must check before generic object)
    if (isUuid(value)) {
        const buf = Buffer.alloc(17);
        buf.writeUInt8(TYPE_UUID, 0);
        value.toBytes().copy(buf, 1);
        return buf;
    }
    if (isBytea(value) || Buffer.isBuffer(value)) {
        const raw = isBytea(value) ? value.buffer : value;
        const buf = Buffer.alloc(1 + 4 + raw.length);
        buf.writeUInt8(TYPE_BYTEA, 0);
        buf.writeUInt32BE(raw.length, 1);
        raw.copy(buf, 5);
        return buf;
    }
    if (isJson(value)) {
        return encodeTemporalString(TYPE_JSON, value.value);
    }
    if (isJsonb(value)) {
        return encodeTemporalString(TYPE_JSONB, value.value);
    }
    if (isArrayValue(value)) {
        const typeBuf = Buffer.from(value.elementType || 'ANY', 'utf8');
        const header = Buffer.alloc(4 + typeBuf.length + 4);
        header.writeUInt32BE(typeBuf.length, 0);
        typeBuf.copy(header, 4);
        header.writeUInt32BE(value.elements.length, 4 + typeBuf.length);
        const parts = [header, ...value.elements.map(elem => encode(elem))];
        const payload = Buffer.concat(parts);
        const buf = Buffer.alloc(1 + 4 + payload.length);
        buf.writeUInt8(TYPE_ARRAY, 0);
        buf.writeUInt32BE(payload.length, 1);
        payload.copy(buf, 5);
        return buf;
    }

    // Decimal type
    if (isDecimal(value)) {
        const str = value.toString();
        const strBuf = Buffer.from(str);
        const buf = Buffer.alloc(1 + 4 + strBuf.length);
        buf.writeUInt8(TYPE_DECIMAL, 0);
        buf.writeUInt32BE(strBuf.length, 1);
        strBuf.copy(buf, 5);
        return buf;
    }

    // BlobRef pointer (must check before generic object)
    if (isBlobRef(value)) {
        const buf = Buffer.alloc(21);
        buf.writeUInt8(TYPE_BLOB_REF, 0);
        buf.writeUInt32BE(value.blobId, 1);
        buf.writeBigUInt64BE(BigInt(value.offset), 5);
        buf.writeUInt32BE(value.recordLen, 13);
        buf.writeUInt32BE(value.rawLen, 17);
        return buf;
    }

    // Objects and arrays (recursive encoding)
    if (typeof value === 'object') {
        return encodeObject(value);
    }

    throw new Error(`BinaryCodec: Cannot encode value of type ${typeof value}`);
}

/**
 * Encodes a temporal type as a length-prefixed ISO string.
 * @param {number} typeTag - The type tag byte.
 * @param {string} isoString - The ISO 8601 string value.
 * @returns {Buffer} The encoded buffer.
 */
function encodeTemporalString(typeTag, isoString) {
    const strBuf = Buffer.from(isoString);
    const buf = Buffer.alloc(1 + 4 + strBuf.length);
    buf.writeUInt8(typeTag, 0);
    buf.writeUInt32BE(strBuf.length, 1);
    strBuf.copy(buf, 5);
    return buf;
}

/**
 * Encodes an object or array recursively.
 * Format: [TYPE_OBJECT][4-byte total payload length][isArray: 1][count: 4][entries...]
 * For objects: entry = [keyLen: 4][key][encodedValue]
 * For arrays: entry = [encodedValue]
 * @param {object|Array} obj - The object or array to encode.
 * @returns {Buffer} The encoded buffer.
 */
function encodeObject(obj) {
    const isArray = Array.isArray(obj);
    const entries = isArray ? obj : Object.entries(obj);
    const parts = [];

    // Header: isArray flag + count
    const header = Buffer.alloc(5);
    header.writeUInt8(isArray ? 1 : 0, 0);
    header.writeUInt32BE(isArray ? obj.length : entries.length, 1);
    parts.push(header);

    if (isArray) {
        for (const item of obj) {
            parts.push(encode(item));
        }
    } else {
        for (const [key, val] of entries) {
            const keyBuf = Buffer.from(key);
            const keyMeta = Buffer.alloc(4);
            keyMeta.writeUInt32BE(keyBuf.length, 0);
            parts.push(keyMeta);
            parts.push(keyBuf);
            parts.push(encode(val));
        }
    }

    const payload = Buffer.concat(parts);
    const buf = Buffer.alloc(1 + 4 + payload.length);
    buf.writeUInt8(TYPE_OBJECT, 0);
    buf.writeUInt32BE(payload.length, 1);
    payload.copy(buf, 5);
    return buf;
}

/**
 * Decodes a binary Buffer back to a JavaScript value.
 * @param {Buffer} buffer - The buffer to decode.
 * @returns {*} The decoded JavaScript value.
 */
export function decode(buffer) {
    const { value } = decodeAt(buffer, 0, buffer.length, 0);
    return value;
}

/**
 * Decodes a value at a specific offset in the buffer with security checks.
 * @param {Buffer} buffer - The buffer to decode from.
 * @param {number} offset - The starting offset.
 * @param {number} bufLen - Total buffer length for bounds checking.
 * @param {number} depth - Current recursion depth.
 * @returns {{value: *, bytesRead: number}} The decoded value and bytes consumed.
 */
function decodeAt(buffer, offset, bufLen, depth) {
    // Recursion depth check - prevents stack overflow from malicious nesting
    if (depth > MAX_RECURSION_DEPTH) {
        throw new Error('BinaryCodec: Maximum recursion depth exceeded');
    }

    // Bounds check - need at least 1 byte for type tag
    if (offset >= bufLen) {
        throw new Error('BinaryCodec: Buffer underrun reading type tag');
    }

    const type = buffer.readUInt8(offset);
    offset += 1;

    switch (type) {
        case TYPE_NULL:
            return { value: null, bytesRead: 1 };

        case TYPE_FALSE:
            return { value: false, bytesRead: 1 };

        case TYPE_TRUE:
            return { value: true, bytesRead: 1 };

        case TYPE_INT64: {
            if (offset + 8 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading int64');
            }
            const val = buffer.readBigInt64BE(offset);
            // Convert back to Number if it fits safely
            if (val >= Number.MIN_SAFE_INTEGER && val <= Number.MAX_SAFE_INTEGER) {
                return { value: Number(val), bytesRead: 9 };
            }
            return { value: val, bytesRead: 9 };
        }

        case TYPE_FLOAT64: {
            if (offset + 8 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading float64');
            }
            const val = buffer.readDoubleBE(offset);
            return { value: val, bytesRead: 9 };
        }

        case TYPE_STRING: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading string length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading string data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: str, bytesRead: 1 + 4 + len };
        }

        case TYPE_BIGINT: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading BigInt length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading BigInt data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: BigInt(str), bytesRead: 1 + 4 + len };
        }

        case TYPE_DECIMAL: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading Decimal length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading Decimal data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: new Decimal(str), bytesRead: 1 + 4 + len };
        }

        case TYPE_DATE: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading DATE length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading DATE data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: new DateValue(str), bytesRead: 1 + 4 + len };
        }

        case TYPE_TIME: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading TIME length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading TIME data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: new TimeValue(str), bytesRead: 1 + 4 + len };
        }

        case TYPE_TIMESTAMP: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading TIMESTAMP length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading TIMESTAMP data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: new TimestampValue(str), bytesRead: 1 + 4 + len };
        }

        case TYPE_TIMESTAMPTZ: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading TIMESTAMPTZ length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading TIMESTAMPTZ data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: new TimestampTZValue(str), bytesRead: 1 + 4 + len };
        }

        case TYPE_INTERVAL: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading INTERVAL length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading INTERVAL data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: new IntervalValue(str), bytesRead: 1 + 4 + len };
        }

        case TYPE_UUID: {
            if (offset + 16 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading UUID');
            }
            const hex = buffer.subarray(offset, offset + 16).toString('hex');
            const canonical = `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
            return { value: new UuidValue(canonical), bytesRead: 17 };
        }

        case TYPE_BYTEA: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading BYTEA length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading BYTEA data');
            }
            return { value: new ByteaValue(Buffer.from(buffer.subarray(offset + 4, offset + 4 + len))), bytesRead: 1 + 4 + len };
        }

        case TYPE_JSON: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading JSON length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading JSON data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: new JsonValue(str), bytesRead: 1 + 4 + len };
        }

        case TYPE_JSONB: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading JSONB length');
            }
            const len = buffer.readUInt32BE(offset);
            if (offset + 4 + len > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading JSONB data');
            }
            const str = buffer.subarray(offset + 4, offset + 4 + len).toString();
            return { value: new JsonbValue(JSON.parse(str), str), bytesRead: 1 + 4 + len };
        }

        case TYPE_ARRAY: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading ARRAY length');
            }
            const payloadLen = buffer.readUInt32BE(offset);
            if (offset + 4 + payloadLen > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading ARRAY data');
            }
            let pos = offset + 4;
            if (pos + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading ARRAY element type length');
            }
            const typeLen = buffer.readUInt32BE(pos);
            pos += 4;
            if (pos + typeLen + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading ARRAY header');
            }
            const elementType = buffer.subarray(pos, pos + typeLen).toString();
            pos += typeLen;
            const count = buffer.readUInt32BE(pos);
            pos += 4;
            const elements = [];
            for (let i = 0; i < count; i++) {
                const { value, bytesRead } = decodeAt(buffer, pos, bufLen, depth + 1);
                elements.push(value);
                pos += bytesRead;
            }
            return { value: new ArrayValue(elements, elementType), bytesRead: 1 + 4 + payloadLen };
        }

        case TYPE_BLOB_REF: {
            if (offset + 20 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading BlobRef');
            }
            const blobId = buffer.readUInt32BE(offset);
            const blobOffset = Number(buffer.readBigUInt64BE(offset + 4));
            const recordLen = buffer.readUInt32BE(offset + 12);
            const rawLen = buffer.readUInt32BE(offset + 16);
            return { value: new BlobRef(blobId, blobOffset, recordLen, rawLen), bytesRead: 21 };
        }

        case TYPE_OBJECT: {
            if (offset + 4 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading object length');
            }
            const payloadLen = buffer.readUInt32BE(offset);
            if (offset + 4 + payloadLen > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading object data');
            }
            const payloadStart = offset + 4;
            let pos = payloadStart;

            if (pos + 5 > bufLen) {
                throw new Error('BinaryCodec: Buffer underrun reading object header');
            }
            const isArray = buffer.readUInt8(pos) === 1;
            pos += 1;
            const count = buffer.readUInt32BE(pos);
            pos += 4;

            if (isArray) {
                const arr = [];
                for (let i = 0; i < count; i++) {
                    const { value, bytesRead } = decodeAt(buffer, pos, bufLen, depth + 1);
                    arr.push(value);
                    pos += bytesRead;
                }
                return { value: arr, bytesRead: 1 + 4 + payloadLen };
            }
            // Use null prototype to prevent prototype pollution
            const obj = Object.create(null);
            for (let i = 0; i < count; i++) {
                if (pos + 4 > bufLen) {
                    throw new Error('BinaryCodec: Buffer underrun reading object key length');
                }
                const keyLen = buffer.readUInt32BE(pos);
                pos += 4;
                if (pos + keyLen > bufLen) {
                    throw new Error('BinaryCodec: Buffer underrun reading object key');
                }
                const key = buffer.subarray(pos, pos + keyLen).toString();
                pos += keyLen;

                const { value, bytesRead } = decodeAt(buffer, pos, bufLen, depth + 1);
                obj[key] = value;
                pos += bytesRead;
            }
            return { value: obj, bytesRead: 1 + 4 + payloadLen };
        }

        default:
            throw new Error(`BinaryCodec: Unknown type tag 0x${type.toString(16).padStart(2, '0')}`);
    }
}

