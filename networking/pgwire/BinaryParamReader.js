/**
 * Binary parameter deserialization for the pgwire Bind message.
 *
 * PostgreSQL clients can send parameter values in binary format (format code 1)
 * instead of text (format code 0). This module converts binary-encoded parameter
 * buffers into their text representation so the existing SQL text-substitution
 * pipeline can consume them without changes to the query execution engine.
 *
 * Reference: https://www.postgresql.org/docs/current/protocol-overview.html#PROTOCOL-FORMAT-CODES
 */

// PostgreSQL epoch: 2000-01-01T00:00:00Z (days/microseconds are relative to this)
const PG_EPOCH_MS = Date.UTC(2000, 0, 1);
const PG_EPOCH_DAYS_OFFSET = PG_EPOCH_MS / 86_400_000;
const UNIX_EPOCH_DAYS = PG_EPOCH_DAYS_OFFSET;

/**
 * Pads a number to a fixed width with leading zeros.
 * @param {number} n
 * @param {number} width
 * @returns {string}
 */
function pad(n, width) {
    return String(n).padStart(width, '0');
}

/**
 * Converts a PostgreSQL binary DATE (int32 days since 2000-01-01) to ISO date string.
 * @param {Buffer} buf - 4-byte buffer
 * @returns {string} "YYYY-MM-DD"
 */
function readDate(buf) {
    const pgDays = buf.readInt32BE(0);
    const ms = (UNIX_EPOCH_DAYS + pgDays) * 86_400_000;
    const d = new Date(ms);
    return `${pad(d.getUTCFullYear(), 4)}-${pad(d.getUTCMonth() + 1, 2)}-${pad(d.getUTCDate(), 2)}`;
}

/**
 * Converts a PostgreSQL binary TIMESTAMP (int64 microseconds since 2000-01-01) to ISO string.
 * @param {Buffer} buf - 8-byte buffer
 * @returns {string} "YYYY-MM-DD HH:MM:SS" or "YYYY-MM-DD HH:MM:SS.ssssss"
 */
function readTimestamp(buf) {
    const microseconds = buf.readBigInt64BE(0);
    const totalMs = PG_EPOCH_MS + Number(microseconds / 1000n);
    const remainderMicros = Number(microseconds % 1000n);
    const d = new Date(totalMs);

    const datePart = `${pad(d.getUTCFullYear(), 4)}-${pad(d.getUTCMonth() + 1, 2)}-${pad(d.getUTCDate(), 2)}`;
    const timePart = `${pad(d.getUTCHours(), 2)}:${pad(d.getUTCMinutes(), 2)}:${pad(d.getUTCSeconds(), 2)}`;

    const fracMs = d.getUTCMilliseconds();
    const totalMicros = fracMs * 1000 + remainderMicros;

    if (totalMicros === 0) return `${datePart} ${timePart}`;
    return `${datePart} ${timePart}.${pad(totalMicros, 6)}`;
}

/**
 * Converts a PostgreSQL binary TIMESTAMPTZ to ISO string with +00:00 suffix.
 * PG stores timestamptz as UTC microseconds — identical wire format to timestamp.
 * @param {Buffer} buf - 8-byte buffer
 * @returns {string} "YYYY-MM-DD HH:MM:SS[.ssssss]+00:00"
 */
function readTimestampTz(buf) {
    return readTimestamp(buf) + '+00:00';
}

/**
 * Validates that a binary parameter buffer has the expected byte length.
 * @param {Buffer} buf - The parameter buffer
 * @param {number} expected - Expected byte count
 * @param {string} typeName - Human-readable type name for error messages
 * @throws {Error} If buffer length doesn't match
 */
function assertLen(buf, expected, typeName) {
    if (buf.length !== expected) {
        throw new Error(
            `Invalid ${typeName} binary parameter: expected ${expected} bytes, got ${buf.length}`
        );
    }
}

/**
 * OID-keyed dispatch table mapping PostgreSQL type OIDs to their binary decoders.
 * Each decoder takes a Buffer and returns a string suitable for SQL text substitution.
 * @type {Map<number, (buf: Buffer) => string>}
 */
const BINARY_DECODERS = new Map([
    // BOOL — 1 byte: 0 = false, 1 = true
    [16,   (buf) => {
        assertLen(buf, 1, 'BOOL');
        return buf[0] === 0 ? 'f' : 't';
    }],

    // INT2 — 2 bytes big-endian signed
    [21,   (buf) => {
        assertLen(buf, 2, 'INT2');
        return String(buf.readInt16BE(0));
    }],

    // INT4 — 4 bytes big-endian signed
    [23,   (buf) => {
        assertLen(buf, 4, 'INT4');
        return String(buf.readInt32BE(0));
    }],

    // INT8 — 8 bytes big-endian signed
    [20,   (buf) => {
        assertLen(buf, 8, 'INT8');
        return String(buf.readBigInt64BE(0));
    }],

    // FLOAT4 — 4 bytes IEEE-754 big-endian
    [700,  (buf) => {
        assertLen(buf, 4, 'FLOAT4');
        return String(buf.readFloatBE(0));
    }],

    // FLOAT8 — 8 bytes IEEE-754 big-endian
    [701,  (buf) => {
        assertLen(buf, 8, 'FLOAT8');
        return String(buf.readDoubleBE(0));
    }],

    // TEXT / CHAR / VARCHAR — raw UTF-8 (variable length, no size check)
    [25,   (buf) => buf.toString('utf8')],
    [1042, (buf) => buf.toString('utf8')],
    [1043, (buf) => buf.toString('utf8')],

    // DATE — 4 bytes int32 (days since 2000-01-01)
    [1082, (buf) => {
        assertLen(buf, 4, 'DATE');
        return readDate(buf);
    }],

    // TIMESTAMP — 8 bytes int64 (microseconds since 2000-01-01)
    [1114, (buf) => {
        assertLen(buf, 8, 'TIMESTAMP');
        return readTimestamp(buf);
    }],

    // TIMESTAMPTZ — same wire format, output with +00:00 suffix
    [1184, (buf) => {
        assertLen(buf, 8, 'TIMESTAMPTZ');
        return readTimestampTz(buf);
    }],
]);

/**
 * Deserializes a binary-format parameter value into its text representation.
 * Falls back to UTF-8 text decode for unrecognized OIDs, preserving backward
 * compatibility with the existing text-substitution pipeline.
 * @param {Buffer} buf - The raw parameter bytes from the Bind message
 * @param {number} oid - The PostgreSQL type OID from the Parse message
 * @returns {string} Text representation of the value
 */
export function readBinaryParam(buf, oid) {
    const decoder = BINARY_DECODERS.get(oid);
    if (decoder) return decoder(buf);
    return buf.toString('utf8');
}
