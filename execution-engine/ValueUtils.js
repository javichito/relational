import Decimal from 'decimal.js';
import { MAX_STRING_LENGTH } from '../utils/constants.js';

Decimal.set({ toExpNeg: -1000, toExpPos: 1000 });

// ============================================================================
// Date/Time Type Wrappers (ISO 8601 exclusively)
// ============================================================================

/**
 * Wrapper for DATE type values.
 * Stores dates in ISO 8601 format: YYYY-MM-DD
 */
export class DateValue {
    constructor(value) {
        this.value = value;
    }
    toString() {
        return this.value;
    }
}

/**
 * Wrapper for TIME type values.
 * Stores times in ISO 8601 format: HH:MM:SS[.fraction]
 */
export class TimeValue {
    constructor(value) {
        this.value = value;
    }
    toString() {
        return this.value;
    }
}

/**
 * Wrapper for TIMESTAMP type values.
 * Stores timestamps in ISO 8601 format: YYYY-MM-DDTHH:MM:SS[.fraction]
 */
export class TimestampValue {
    constructor(value) {
        this.value = value;
    }
    toString() {
        return this.value;
    }
}

/**
 * Wrapper for TIMESTAMPTZ type values.
 * Stores timestamps with timezone as UTC in ISO 8601 format.
 */
export class TimestampTZValue {
    constructor(value) {
        this.value = value;
    }
    toString() {
        return this.value;
    }
}

/**
 * Wrapper for INTERVAL type values.
 * Stores interval as ISO 8601 duration string.
 */
export class IntervalValue {
    constructor(value) {
        this.value = value;
    }
    toString() {
        return this.value;
    }
}

/**
 * Wrapper for RFC 4122 UUID type values stored in canonical lowercase hyphenated form.
 */
export class UuidValue {
    /** @param {string} value - Canonical 36-char lowercase UUID string */
    constructor(value) {
        this.value = value;
    }

    /** @returns {string} */
    toString() {
        return this.value;
    }

    /**
     * Converts this UUID into its 16-byte raw binary representation.
     * @returns {Buffer}
     */
    toBytes() {
        return Buffer.from(this.value.replace(/-/g, ''), 'hex');
    }
}

/**
 * Wrapper for PostgreSQL BYTEA binary byte-string values.
 */
export class ByteaValue {
    /** @param {Buffer|Uint8Array} buffer - Raw binary bytes */
    constructor(buffer) {
        this.buffer = Buffer.isBuffer(buffer) ? buffer : Buffer.from(buffer);
    }

    /**
     * Formats binary bytes using PostgreSQL default hex output (`\x...`).
     * @returns {string}
     */
    toString() {
        return `\\x${this.buffer.toString('hex')}`;
    }
}

/**
 * Recursively serializes a parsed JSON value into a deterministic canonical string
 * with lexicographically sorted object keys so structurally equal JSONB values match.
 * @param {*} val - Parsed JSON value
 * @returns {string}
 */
export function canonicalJsonStringify(val) {
    if (val === null || typeof val === 'boolean' || typeof val === 'string') {
        return JSON.stringify(val);
    }
    if (typeof val === 'number') {
        return Object.is(val, -0) ? '0' : JSON.stringify(val);
    }
    if (Array.isArray(val)) {
        return `[${val.map(canonicalJsonStringify).join(',')}]`;
    }
    if (typeof val === 'object') {
        const keys = Object.keys(val).sort();
        return `{${keys.map(k => `${JSON.stringify(k)}:${canonicalJsonStringify(val[k])}`).join(',')}}`;
    }
    return JSON.stringify(val);
}

/**
 * Recursively compares two parsed JSON values using PostgreSQL JSONB total ordering:
 * null < string < number < boolean < array < object.
 * @param {*} a - First parsed JSON value
 * @param {*} b - Second parsed JSON value
 * @returns {number} -1, 0, or 1
 */
export function compareJsonValues(a, b) {
    const rank = (v) => {
        if (v === null) return 0;
        if (typeof v === 'string') return 1;
        if (typeof v === 'number') return 2;
        if (typeof v === 'boolean') return 3;
        if (Array.isArray(v)) return 4;
        return 5;
    };
    const ra = rank(a);
    const rb = rank(b);
    if (ra !== rb) return ra < rb ? -1 : 1;

    switch (ra) {
        case 0:
            return 0;
        case 1:
            return a < b ? -1 : (a > b ? 1 : 0);
        case 2:
            return a < b ? -1 : (a > b ? 1 : 0);
        case 3:
            return a === b ? 0 : (a ? 1 : -1);
        case 4: {
            const minLen = Math.min(a.length, b.length);
            for (let i = 0; i < minLen; i++) {
                const cmp = compareJsonValues(a[i], b[i]);
                if (cmp !== 0) return cmp;
            }
            return a.length - b.length;
        }
        default: {
            const ka = Object.keys(a).sort();
            const kb = Object.keys(b).sort();
            if (ka.length !== kb.length) {
                return ka.length - kb.length;
            }
            for (let i = 0; i < ka.length; i++) {
                if (ka[i] !== kb[i]) {
                    return ka[i] < kb[i] ? -1 : 1;
                }
                const cmp = compareJsonValues(a[ka[i]], b[kb[i]]);
                if (cmp !== 0) return cmp;
            }
            return 0;
        }
    }
}

/**
 * Wrapper for PostgreSQL JSON values (preserves input JSON text formatting).
 */
export class JsonValue {
    /**
     * @param {string} raw - Validated JSON string
     * @param {*} [parsed] - Optional pre-parsed JS value
     */
    constructor(raw, parsed = JSON.parse(raw)) {
        this.value = raw;
        this.parsed = parsed;
    }

    /** @returns {string} */
    toString() {
        return this.value;
    }
}

/**
 * Wrapper for PostgreSQL JSONB values (canonical sorted-key JSON storage and comparisons).
 */
export class JsonbValue {
    /**
     * @param {*} parsed - Pre-parsed JS value (string values remain JSON strings, not raw JSON text)
     * @param {string} [canonicalText] - Optional pre-computed canonical JSON representation
     */
    constructor(parsed, canonicalText = canonicalJsonStringify(parsed)) {
        this.parsed = parsed;
        this.value = canonicalText;
    }

    /** @returns {string} */
    toString() {
        return this.value;
    }
}

/**
 * Wrapper for PostgreSQL enumerated (`ENUM`) type values. Preserves definition-order
 * comparison (`sortOrder`) rather than lexicographic label ordering.
 */
export class EnumValue {
    /**
     * @param {string} label - Enum label string
     * @param {number} sortOrder - 1-based position within the enum definition
     * @param {string|null} [typeName=null] - Canonical `schema.name` enum type name
     * @param {number|null} [typeOid=null] - Catalog OID of the enum type
     */
    constructor(label, sortOrder, typeName = null, typeOid = null) {
        this.label = label;
        this.sortOrder = sortOrder;
        this.typeName = typeName;
        this.typeOid = typeOid;
    }

    /** @returns {string} */
    toString() {
        return this.label;
    }
}

/**
 * Type guard checking whether a runtime value is an `EnumValue`.
 * @param {*} val - Value to test
 * @returns {boolean}
 */
export const isEnumValue = (val) => val instanceof EnumValue;

/**
 * Wrapper for PostgreSQL typed ARRAY column values. Uses a dedicated class instead of
 * raw JavaScript Arrays because execution-engine rows themselves are represented as JS Arrays.
 */
export class ArrayValue {
    /**
     * @param {Array<*>} elements - Coerced array elements (`null` for SQL NULL entries)
     * @param {string} [elementType='ANY'] - Canonical element SQL type name
     */
    constructor(elements, elementType = 'ANY') {
        this.elements = elements;
        this.elementType = (elementType || 'ANY').toUpperCase();
    }

    /** @returns {string} PostgreSQL `{...}` text representation */
    toString() {
        return formatArrayText(this);
    }
}

// ============================================================================
// Extended Core Type Guards & Parsers
// ============================================================================

/** @param {*} val @returns {boolean} */
export const isUuid = (val) => val instanceof UuidValue;

/** @param {*} val @returns {boolean} */
export const isBytea = (val) => val instanceof ByteaValue;

/** @param {*} val @returns {boolean} */
export const isJson = (val) => val instanceof JsonValue;

/** @param {*} val @returns {boolean} */
export const isJsonb = (val) => val instanceof JsonbValue;

/** @param {*} val @returns {boolean} */
export const isJsonOrJsonb = (val) => isJson(val) || isJsonb(val);

/** @param {*} val @returns {boolean} */
export const isArrayValue = (val) => val instanceof ArrayValue;

/**
 * Checks whether a SQL type name denotes an array type (`INTEGER[]`, `TEXT[]`, etc.).
 * @param {string|null|undefined} typeName
 * @returns {boolean}
 */
export function isArrayTypeName(typeName) {
    return typeof typeName === 'string' && typeName.trim().endsWith('[]');
}

/**
 * Strips the trailing `[]` from an array type name to obtain its element SQL type.
 * @param {string|null|undefined} typeName
 * @returns {string|null}
 */
export function getArrayBaseType(typeName) {
    if (!isArrayTypeName(typeName)) return null;
    return typeName.trim().slice(0, -2).trim().toUpperCase();
}

/**
 * Parses a UUID string into canonical lowercase RFC 4122 `UuidValue`.
 * Accepts hyphenated 36-char, compact 32-hex, and `{...}` braced forms.
 * @param {*} input - Input UUID string or wrapper
 * @returns {UuidValue}
 */
export function parseUuid(input) {
    if (isUuid(input)) return input;
    if (typeof input !== 'string') {
        throw valueError(`Invalid input syntax for type uuid: "${input}"`, '22P02');
    }
    let trimmed = input.trim();
    if (trimmed.startsWith('{') && trimmed.endsWith('}')) {
        trimmed = trimmed.slice(1, -1);
    }
    let hex;
    if (/^[0-9a-fA-F]{32}$/.test(trimmed)) {
        hex = trimmed.toLowerCase();
    } else if (/^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/.test(trimmed)) {
        hex = trimmed.replace(/-/g, '').toLowerCase();
    } else {
        throw valueError(`invalid input syntax for type uuid: "${input}"`, '22P02');
    }
    return new UuidValue(
        `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
    );
}

/**
 * Builds a `UuidValue` from a 16-byte raw Buffer.
 * @param {Buffer} buf - 16-byte buffer
 * @returns {UuidValue}
 */
export function uuidFromBytes(buf) {
    if (!Buffer.isBuffer(buf) || buf.length !== 16) {
        throw valueError('Invalid 16-byte UUID binary value', '22P03');
    }
    const hex = buf.toString('hex');
    return new UuidValue(
        `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
    );
}

/**
 * Parses a PostgreSQL `bytea` literal (`\x...` hex or escape format) or raw Buffer into `ByteaValue`.
 * @param {*} input - Bytea literal string, Buffer, or ByteaValue
 * @returns {ByteaValue}
 */
export function parseBytea(input) {
    if (isBytea(input)) return input;
    if (Buffer.isBuffer(input) || input instanceof Uint8Array) {
        return new ByteaValue(Buffer.from(input));
    }
    if (typeof input !== 'string') {
        throw valueError(`Cannot cast ${typeof input} to bytea`, '42804');
    }
    if (input.startsWith('\\x') || input.startsWith('\\X')) {
        const hex = input.slice(2).replace(/\s+/g, '');
        if (hex.length % 2 !== 0 || !/^[0-9a-fA-F]*$/.test(hex)) {
            throw valueError('invalid hexadecimal data for type bytea', '22P02');
        }
        return new ByteaValue(Buffer.from(hex, 'hex'));
    }

    const bytes = [];
    for (let i = 0; i < input.length; i++) {
        const ch = input[i];
        if (ch === '\\') {
            if (i + 1 >= input.length) {
                throw valueError('invalid input syntax for type bytea', '22P02');
            }
            const next = input[i + 1];
            if (next === '\\') {
                bytes.push(0x5c);
                i += 1;
            } else if (/^[0-3][0-7]{2}$/.test(input.slice(i + 1, i + 4))) {
                bytes.push(parseInt(input.slice(i + 1, i + 4), 8));
                i += 3;
            } else {
                throw valueError('invalid input syntax for type bytea', '22P02');
            }
        } else {
            const charBuf = Buffer.from(ch, 'utf8');
            for (const b of charBuf) {
                bytes.push(b);
            }
        }
    }
    return new ByteaValue(Buffer.from(bytes));
}

/**
 * Validates and wraps a JSON input string or value into `JsonValue`.
 * @param {*} input - JSON string, JsonValue, or JsonbValue
 * @returns {JsonValue}
 */
export function parseJson(input) {
    if (isJson(input)) return input;
    if (isJsonb(input)) return new JsonValue(input.value, input.parsed);
    if (typeof input !== 'string') {
        throw valueError(`Cannot cast ${getValueType(input)} to json`, '42804');
    }
    try {
        const parsed = JSON.parse(input);
        return new JsonValue(input.trim(), parsed);
    } catch {
        throw valueError(`invalid input syntax for type json: "${input}"`, '22P02');
    }
}

/**
 * Validates and canonicalizes a JSONB input string or value into `JsonbValue`.
 * @param {*} input - JSON string, JsonValue, JsonbValue, or JS primitive/object
 * @returns {JsonbValue}
 */
export function parseJsonb(input) {
    if (isJsonb(input)) return input;
    if (isJson(input)) return new JsonbValue(input.parsed);
    if (typeof input !== 'string') {
        throw valueError(`Cannot cast ${getValueType(input)} to jsonb`, '42804');
    }
    try {
        const parsed = JSON.parse(input);
        return new JsonbValue(parsed);
    } catch {
        throw valueError(`invalid input syntax for type jsonb: "${input}"`, '22P02');
    }
}

/**
 * Formats an `ArrayValue` using PostgreSQL's canonical `{elem1,elem2,...}` text representation.
 * Quotes elements that are empty, equal case-insensitively to `NULL`, or contain delimiters/whitespace.
 * @param {ArrayValue} arrVal - Array wrapper instance
 * @param {string} [timeZone='UTC'] - Active session timezone for TIMESTAMPTZ formatting
 * @returns {string}
 */
export function formatArrayText(arrVal, timeZone = 'UTC') {
    const parts = (arrVal.elements || []).map((elem) => {
        if (elem === null || elem === undefined) {
            return 'NULL';
        }
        if (isArrayValue(elem)) {
            return formatArrayText(elem, timeZone);
        }
        const s = isTimestampTZ(elem) ? formatTimestampTZ(elem, timeZone) : String(elem);
        const needsQuote = s.length === 0 ||
            s.toUpperCase() === 'NULL' ||
            /[\s{},;"\\]/.test(s);
        if (!needsQuote) {
            return s;
        }
        return `"${s.replace(/\\/g, '\\\\').replace(/"/g, '\\"')}"`;
    });
    return `{${parts.join(',')}}`;
}

/**
 * Parses a PostgreSQL `{...}` array literal string into an `ArrayValue`,
 * validating and casting non-NULL elements to `elementType`.
 * @param {string} input - Raw `{...}` array literal string
 * @param {string} [elementType='TEXT'] - Target element SQL type name
 * @param {Object} [elemColDefOptions={}] - Optional column modifiers (`maxLength`, `precision`, `scale`, etc.)
 * @param {Object|null} [session=null] - Active session for timezone-sensitive elements
 * @returns {ArrayValue}
 */
export function parseArrayLiteral(input, elementType = 'TEXT', elemColDefOptions = {}, session = null) {
    if (typeof input !== 'string') {
        throw valueError(`malformed array literal: "${input}"`, '22P02');
    }
    const trimmed = input.trim();
    if (!trimmed.startsWith('{') || !trimmed.endsWith('}')) {
        throw valueError(`malformed array literal: "${input}"`, '22P02');
    }
    const inner = trimmed.slice(1, -1);
    const items = [];
    if (inner.trim().length > 0) {
        let i = 0;
        const len = inner.length;
        while (i < len) {
            while (i < len && /\s/.test(inner[i])) i++;
            if (i >= len) {
                throw valueError(`malformed array literal: "${input}"`, '22P02');
            }
            if (inner[i] === '"') {
                i++;
                let val = '';
                let closed = false;
                while (i < len) {
                    if (inner[i] === '\\') {
                        if (i + 1 >= len) {
                            throw valueError(`malformed array literal: "${input}"`, '22P02');
                        }
                        val += inner[i + 1];
                        i += 2;
                    } else if (inner[i] === '"') {
                        closed = true;
                        i++;
                        break;
                    } else {
                        val += inner[i];
                        i++;
                    }
                }
                if (!closed) {
                    throw valueError(`malformed array literal: "${input}"`, '22P02');
                }
                items.push({ raw: val, quoted: true });
                while (i < len && /\s/.test(inner[i])) i++;
            } else {
                const start = i;
                while (i < len && inner[i] !== ',') {
                    if (inner[i] === '{' || inner[i] === '}' || inner[i] === '"' || inner[i] === '\\') {
                        throw valueError(`malformed array literal: "${input}"`, '22P02');
                    }
                    i++;
                }
                const rawToken = inner.slice(start, i).trim();
                if (rawToken.length === 0) {
                    throw valueError(`malformed array literal: "${input}"`, '22P02');
                }
                items.push({ raw: rawToken, quoted: false });
            }

            if (i < len) {
                if (inner[i] !== ',') {
                    throw valueError(`malformed array literal: "${input}"`, '22P02');
                }
                i++;
                if (i === len) {
                    throw valueError(`malformed array literal: "${input}"`, '22P02');
                }
            }
        }
    }

    const baseType = (elementType || 'TEXT').toUpperCase();
    const elemColDef = { name: 'element', dataType: baseType, notNull: false, ...elemColDefOptions };
    const coerced = items.map(({ raw, quoted }) => {
        if (!quoted && raw.toUpperCase() === 'NULL') {
            return null;
        }
        return baseType === 'ANY' ? raw : validateAndCastValue(raw, elemColDef, session);
    });
    return new ArrayValue(coerced, baseType);
}

// ============================================================================
// Date/Time Type Guards
// ============================================================================

/** @param {*} val @returns {boolean} */
export const isDate = (val) => val instanceof DateValue;

/** @param {*} val @returns {boolean} */
export const isTime = (val) => val instanceof TimeValue;

/** @param {*} val @returns {boolean} */
export const isTimestamp = (val) => val instanceof TimestampValue;

/** @param {*} val @returns {boolean} */
export const isTimestampTZ = (val) => val instanceof TimestampTZValue;

/** @param {*} val @returns {boolean} */
export const isInterval = (val) => val instanceof IntervalValue;

/** @param {*} val @returns {boolean} */
export const isTemporal = (val) => isDate(val) || isTime(val) || isTimestamp(val) || isTimestampTZ(val) || isInterval(val);

/**
 * Gets the specific temporal type name for same-type comparison validation.
 * @param {*} val - The value to check.
 * @returns {string|null} The temporal type name or null if not temporal.
 */
export const getTemporalType = (val) => {
    if (isDate(val)) return 'DATE';
    if (isTime(val)) return 'TIME';
    if (isTimestamp(val)) return 'TIMESTAMP';
    if (isTimestampTZ(val)) return 'TIMESTAMPTZ';
    if (isInterval(val)) return 'INTERVAL';
    return null;
};

// ============================================================================
// Date/Time Parsing and Validation (ISO 8601 only)
// ============================================================================

// ISO 8601 date: YYYY-MM-DD
const DATE_REGEX = /^(\d{4})-(\d{2})-(\d{2})$/;

// Date-only timestamp strings (e.g. '2026-11-21 +01' emitted by pgjdbc setDate with reWriteBatchedInserts)
const DATE_ONLY_TIMESTAMP_REGEX = /^(\d{4})-(\d{2})-(\d{2})(?:\s*(Z|z|[+-]\d{2}(?::\d{2})?))?$/;

// ISO 8601 time: HH:MM:SS or HH:MM:SS.fraction (up to 9 digits from Java Timestamp/Time, normalized to 6)
const TIME_REGEX = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?$/;

// ISO 8601 timestamp: YYYY-MM-DD[T ]HH:MM:SS[.fraction] with optional timezone suffix (discarded for TIMESTAMP WITHOUT TIME ZONE per PostgreSQL & pgjdbc compatibility)
const TIMESTAMP_REGEX = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(?:\s*(Z|z|[+-]\d{2}(?::\d{2})?))?$/;

// ISO 8601 timestamp with optional timezone suffix (defaults to session TimeZone when omitted)
const TIMESTAMPTZ_REGEX = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(?:\s*(Z|z|[+-]\d{2}(?::\d{2})?))?$/;

const MAX_TIMEZONE_FORMATTER_CACHE = 128;
const TIMEZONE_FORMATTER_CACHE = new Map();

/**
 * Returns the active session timezone string, defaulting to `'UTC'`.
 * @param {Object|null|undefined} session - Active session object
 * @returns {string}
 */
export function getSessionTimeZone(session) {
    return session?.gucs?.getOrNull?.('timezone') || 'UTC';
}

/**
 * Builds a UTC epoch millisecond timestamp from calendar/clock fields without the
 * JS Date `0..99 -> 1900..1999` two-digit year shift.
 * @param {number} year
 * @param {number} month - 1..12
 * @param {number} day - 1..31
 * @param {number} hour
 * @param {number} minute
 * @param {number} second
 * @returns {number}
 */
function makeUtcMsFromComponents(year, month, day, hour, minute, second) {
    const d = new Date(0);
    d.setUTCFullYear(year, month - 1, day);
    d.setUTCHours(hour, minute, second, 0);
    return d.getTime();
}

/**
 * Resolves and validates a PostgreSQL timezone name or offset (`'UTC'`, `'GMT'`,
 * `'+02:00'`, `'-05:00'`, `'localtime'`, or IANA name via `Intl.DateTimeFormat`).
 * @param {string} tzName - Timezone name or numeric offset
 * @returns {{ kind: 'utc'|'fixed'|'iana', name: string, offsetMinutes?: number, formatter?: Intl.DateTimeFormat }}
 */
export function validateAndResolveTimeZone(tzName) {
    const str = String(tzName ?? '').trim();
    if (!str) {
        throw valueError(`time zone "${tzName}" not recognized`, '22023');
    }
    const upper = str.toUpperCase();
    if (upper === 'UTC' || upper === 'Z') {
        return { kind: 'utc', name: 'UTC', offsetMinutes: 0 };
    }
    if (upper === 'GMT') {
        return { kind: 'fixed', name: 'GMT', offsetMinutes: 0 };
    }

    const effectiveName = str.toLowerCase() === 'localtime'
        ? (Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC')
        : str;

    const offsetMatch = /^([+-]?)(\d{1,2})(?::?(\d{2}))?$/.exec(effectiveName);
    if (offsetMatch) {
        const hours = Number(offsetMatch[2]);
        const mins = offsetMatch[3] ? Number(offsetMatch[3]) : 0;
        if (hours > 15 || mins > 59) {
            throw valueError(`time zone displacement out of range: "${tzName}"`, '22023');
        }
        const sign = offsetMatch[1] === '-' ? -1 : 1;
        return { kind: 'fixed', name: effectiveName, offsetMinutes: sign * (hours * 60 + mins) };
    }

    let formatter = TIMEZONE_FORMATTER_CACHE.get(effectiveName);
    if (!formatter) {
        try {
            formatter = new Intl.DateTimeFormat('en-CA', {
                timeZone: effectiveName,
                year: 'numeric',
                month: '2-digit',
                day: '2-digit',
                hour: '2-digit',
                minute: '2-digit',
                second: '2-digit',
                hour12: false,
                hourCycle: 'h23'
            });
        } catch {
            throw valueError(`time zone "${tzName}" not recognized`, '22023');
        }
        if (TIMEZONE_FORMATTER_CACHE.size >= MAX_TIMEZONE_FORMATTER_CACHE) {
            TIMEZONE_FORMATTER_CACHE.delete(TIMEZONE_FORMATTER_CACHE.keys().next().value);
        }
        TIMEZONE_FORMATTER_CACHE.set(effectiveName, formatter);
    }
    return { kind: 'iana', name: effectiveName, formatter };
}

/**
 * Formats an integer minute offset east of UTC as `±HH:MM`.
 * @param {number} offsetMinutes
 * @returns {string}
 */
function formatOffsetMinutes(offsetMinutes) {
    const sign = offsetMinutes >= 0 ? '+' : '-';
    const abs = Math.abs(offsetMinutes);
    const hh = String(Math.floor(abs / 60)).padStart(2, '0');
    const mm = String(abs % 60).padStart(2, '0');
    return `${sign}${hh}:${mm}`;
}

/**
 * Projects a UTC epoch millisecond instant into local calendar/clock fields in `tzSpec`.
 * @param {number} utcMs - UTC epoch milliseconds
 * @param {ReturnType<typeof validateAndResolveTimeZone>} tzSpec
 * @returns {{ year: number, month: number, day: number, hour: number, minute: number, second: number, offsetMinutes: number }}
 */
function getZonedPartsFromUtcMs(utcMs, tzSpec) {
    if (tzSpec.kind === 'utc' || tzSpec.kind === 'fixed') {
        const shifted = new Date(utcMs + tzSpec.offsetMinutes * 60_000);
        return {
            year: shifted.getUTCFullYear(),
            month: shifted.getUTCMonth() + 1,
            day: shifted.getUTCDate(),
            hour: shifted.getUTCHours(),
            minute: shifted.getUTCMinutes(),
            second: shifted.getUTCSeconds(),
            offsetMinutes: tzSpec.offsetMinutes
        };
    }

    const parts = tzSpec.formatter.formatToParts(new Date(utcMs));
    let year = 0;
    let month = 1;
    let day = 1;
    let hour = 0;
    let minute = 0;
    let second = 0;
    for (const p of parts) {
        if (p.type === 'year') year = parseInt(p.value, 10);
        else if (p.type === 'month') month = parseInt(p.value, 10);
        else if (p.type === 'day') day = parseInt(p.value, 10);
        else if (p.type === 'hour') hour = parseInt(p.value, 10) % 24;
        else if (p.type === 'minute') minute = parseInt(p.value, 10);
        else if (p.type === 'second') second = parseInt(p.value, 10);
    }
    const localAsUtcMs = makeUtcMsFromComponents(year, month, day, hour, minute, second);
    const wholeSecUtcMs = utcMs - (((utcMs % 1000) + 1000) % 1000);
    const offsetMinutes = Math.round((localAsUtcMs - wholeSecUtcMs) / 60_000);
    return { year, month, day, hour, minute, second, offsetMinutes };
}

/**
 * Converts local wall-clock components interpreted in `tzSpec` to UTC epoch milliseconds,
 * resolving DST transitions via two-pass fixed-point iteration.
 * @param {number} year
 * @param {number} month
 * @param {number} day
 * @param {number} hour
 * @param {number} minute
 * @param {number} second
 * @param {ReturnType<typeof validateAndResolveTimeZone>} tzSpec
 * @returns {number} UTC epoch milliseconds
 */
function localDateTimeToUtcMs(year, month, day, hour, minute, second, tzSpec) {
    const naiveUtcMs = makeUtcMsFromComponents(year, month, day, hour, minute, second);
    if (tzSpec.kind === 'utc' || tzSpec.kind === 'fixed') {
        return naiveUtcMs - tzSpec.offsetMinutes * 60_000;
    }
    const p1 = getZonedPartsFromUtcMs(naiveUtcMs, tzSpec);
    const cand1 = naiveUtcMs - p1.offsetMinutes * 60_000;
    const p2 = getZonedPartsFromUtcMs(cand1, tzSpec);
    if (p2.offsetMinutes === p1.offsetMinutes) {
        return cand1;
    }
    return naiveUtcMs - p2.offsetMinutes * 60_000;
}

/**
 * Extracts UTC instant milliseconds and microsecond remainder from a `TimestampTZValue`.
 * @param {TimestampTZValue} tstzVal
 * @returns {{ utcMs: number, micros: number, hasFrac: boolean }}
 */
function extractTimestampTZInstant(tstzVal) {
    const raw = String(tstzVal.value);
    const utcMs = Date.parse(raw);
    if (Number.isNaN(utcMs)) {
        throw valueError(`Invalid TIMESTAMPTZ value: '${raw}'`, '22007');
    }
    const fracMatch = /\.(\d{1,9})(?:Z|[+-]\d{2}(?::\d{2})?)$/i.exec(raw);
    const hasFrac = Boolean(fracMatch);
    const micros = fracMatch ? parseInt(fracMatch[1].slice(0, 6).padEnd(6, '0'), 10) : 0;
    return { utcMs, micros, hasFrac };
}

/**
 * Formats a `TimestampTZValue` (stored as UTC) in the requested timezone.
 * Preserves canonical `YYYY-MM-DDTHH:MM:SS.sssZ` output when `timeZone` is `'UTC'`.
 * @param {TimestampTZValue} tstzVal
 * @param {string} [timeZone='UTC']
 * @returns {string}
 */
export function formatTimestampTZ(tstzVal, timeZone = 'UTC') {
    const tz = timeZone || 'UTC';
    if (tz.toUpperCase() === 'UTC') {
        return tstzVal.toString();
    }
    const tzSpec = validateAndResolveTimeZone(tz);
    const { utcMs } = extractTimestampTZInstant(tstzVal);
    const parts = getZonedPartsFromUtcMs(utcMs, tzSpec);
    const ms = ((utcMs % 1000) + 1000) % 1000;
    const y = String(parts.year).padStart(4, '0');
    const mo = String(parts.month).padStart(2, '0');
    const d = String(parts.day).padStart(2, '0');
    const h = String(parts.hour).padStart(2, '0');
    const mi = String(parts.minute).padStart(2, '0');
    const s = String(parts.second).padStart(2, '0');
    const msStr = String(ms).padStart(3, '0');
    return `${y}-${mo}-${d}T${h}:${mi}:${s}.${msStr}${formatOffsetMinutes(parts.offsetMinutes)}`;
}

/**
 * Decomposes a `TimestampTZValue` into local calendar/clock components in `timeZone`,
 * retaining the true UTC epoch milliseconds and timezone offset in minutes.
 * @param {TimestampTZValue} tstzVal
 * @param {string} [timeZone='UTC']
 * @returns {{ kind: 'TIMESTAMPTZ', year: number, month: number, day: number, hour: number, minute: number, second: number, micros: number, utcMs: number, offsetMinutes: number }}
 */
export function getZonedDateTimeParts(tstzVal, timeZone = 'UTC') {
    const tzSpec = validateAndResolveTimeZone(timeZone || 'UTC');
    const { utcMs, micros } = extractTimestampTZInstant(tstzVal);
    const parts = getZonedPartsFromUtcMs(utcMs, tzSpec);
    return {
        kind: 'TIMESTAMPTZ',
        ...parts,
        micros,
        utcMs
    };
}

/**
 * Converts local calendar/clock components in `timeZone` into a UTC `TimestampTZValue`.
 * @param {{ year: number, month: number, day: number, hour: number, minute: number, second: number, micros?: number }} parts
 * @param {string} [timeZone='UTC']
 * @returns {TimestampTZValue}
 */
export function zonedComponentsToTimestampTz(parts, timeZone = 'UTC') {
    const tzSpec = validateAndResolveTimeZone(timeZone || 'UTC');
    const utcSecMs = localDateTimeToUtcMs(
        parts.year, parts.month, parts.day, parts.hour, parts.minute, parts.second, tzSpec
    );
    const ms = Math.floor((parts.micros || 0) / 1000);
    return new TimestampTZValue(new Date(utcSecMs + ms).toISOString());
}

/**
 * Converts a `TimestampTZValue` (UTC instant) into a `TimestampValue` representing
 * local wall-clock time in `timeZone`.
 * @param {TimestampTZValue} tstzVal
 * @param {string} [timeZone='UTC']
 * @returns {TimestampValue}
 */
export function timestampTzToTimestamp(tstzVal, timeZone = 'UTC') {
    const tzSpec = validateAndResolveTimeZone(timeZone || 'UTC');
    const { utcMs, micros, hasFrac } = extractTimestampTZInstant(tstzVal);
    const parts = getZonedPartsFromUtcMs(utcMs, tzSpec);
    const y = String(parts.year).padStart(4, '0');
    const mo = String(parts.month).padStart(2, '0');
    const d = String(parts.day).padStart(2, '0');
    const h = String(parts.hour).padStart(2, '0');
    const mi = String(parts.minute).padStart(2, '0');
    const s = String(parts.second).padStart(2, '0');
    const frac = (hasFrac || micros > 0) ? `.${String(micros).padStart(6, '0')}` : '';
    return new TimestampValue(`${y}-${mo}-${d}T${h}:${mi}:${s}${frac}`);
}

/**
 * Converts a `TimestampValue` (local wall-clock time in `timeZone`) into a UTC `TimestampTZValue`.
 * @param {TimestampValue} tsVal
 * @param {string} [timeZone='UTC']
 * @returns {TimestampTZValue}
 */
export function timestampToTimestampTz(tsVal, timeZone = 'UTC') {
    const m = TIMESTAMP_REGEX.exec(String(tsVal.value));
    if (!m) {
        throw valueError(`Invalid TIMESTAMP value: '${tsVal.value}'`, '22007');
    }
    const year = parseInt(m[1], 10);
    const month = parseInt(m[2], 10);
    const day = parseInt(m[3], 10);
    const hour = parseInt(m[4], 10);
    const minute = parseInt(m[5], 10);
    const second = parseInt(m[6], 10);
    const frac = m[7] || '';
    const ms = frac ? parseInt(frac.slice(0, 3).padEnd(3, '0'), 10) : 0;
    const tzSpec = validateAndResolveTimeZone(timeZone || 'UTC');
    const utcSecMs = localDateTimeToUtcMs(year, month, day, hour, minute, second, tzSpec);
    return new TimestampTZValue(new Date(utcSecMs + ms).toISOString());
}

// PostgreSQL-style interval: '1 year 2 months 3 days 4 hours 5 minutes 6 seconds'
const INTERVAL_PARTS_REGEX = /([+-]?\d+(?:\.\d+)?)\s*(years?|months?|mons?|days?|hours?|minutes?|seconds?|mins?|secs?)/gi;

/**
 * Validates and normalizes a timezone suffix (`Z`, `+HH`, or `+HH:MM`) to ISO 8601 (`Z` or `±HH:MM`).
 * @param {string} tzStr - Raw timezone suffix
 * @param {string} typeName - SQL type name for error diagnostics
 * @param {string} originalStr - Full input string for error diagnostics
 * @returns {string} Normalized timezone offset
 */
function parseTimezoneOffset(tzStr, typeName, originalStr) {
    if (tzStr === 'Z' || tzStr === 'z') {
        return 'Z';
    }
    const tzMatch = /^([+-])(\d{2})(?::(\d{2}))?$/.exec(tzStr);
    if (!tzMatch) {
        throw valueError(`Invalid timezone offset '${tzStr}' in ${typeName} '${originalStr}'.`, '22007');
    }
    const tzHour = parseInt(tzMatch[2], 10);
    const tzMin = tzMatch[3] ? parseInt(tzMatch[3], 10) : 0;
    if (tzHour > 23 || tzMin > 59) {
        throw valueError(`Invalid timezone offset '${tzStr}' in ${typeName} '${originalStr}'.`, '22008');
    }
    return `${tzMatch[1]}${tzMatch[2]}:${tzMatch[3] ?? '00'}`;
}

/**
 * Truncates or zero-pads fractional seconds to 6 microsecond digits.
 * @param {string} fraction - Raw fractional digits (may be empty)
 * @returns {string} Empty string if no fraction, otherwise `.ffffff`
 */
function normalizeMicrosFraction(fraction) {
    if (!fraction) return '';
    return `.${fraction.slice(0, 6).padEnd(6, '0')}`;
}

/**
 * Creates an error carrying a PostgreSQL SQLSTATE code for value parsing and constraint failures.
 * @param {string} message - Human-readable error message
 * @param {string} sqlState - 5-character PostgreSQL SQLSTATE code
 * @param {Object|null} [details=null] - Optional structured ErrorResponse metadata
 * @returns {Error}
 */
function valueError(message, sqlState, details = null) {
    const err = new Error(message);
    err.sqlState = sqlState;
    if (details && typeof details === 'object') {
        if (details.schemaName) err.schemaName = String(details.schemaName);
        if (details.tableName) err.tableName = String(details.tableName);
        if (details.columnName) err.columnName = String(details.columnName);
        if (details.constraintName) err.constraintName = String(details.constraintName);
        if (details.detail) err.detail = String(details.detail);
    }
    return err;
}

/**
 * Validates a date string and returns the number of days in the month (UTC-safe).
 */
function getDaysInMonth(year, month) {
    const d = new Date(0);
    d.setUTCFullYear(year, month, 0);
    return d.getUTCDate();
}

/**
 * Parses and validates an ISO 8601 date string.
 * Accepts optional trailing timezone offsets (e.g. `'1994-01-01 +01'` emitted by pgjdbc `setDate`),
 * validating offset bounds and discarding the zone component for DATE storage.
 * @param {string} str - Date string in YYYY-MM-DD format.
 * @returns {DateValue} Parsed date value.
 * @throws {Error} If the date is invalid.
 */
export const parseDate = (str) => {
    const match = DATE_ONLY_TIMESTAMP_REGEX.exec(str);
    if (!match) {
        throw valueError(`Invalid DATE format: '${str}'. Expected YYYY-MM-DD.`, '22007');
    }
    const year = parseInt(match[1], 10);
    const month = parseInt(match[2], 10);
    const day = parseInt(match[3], 10);
    const tzSuffix = match[4] || null;

    if (month < 1 || month > 12) {
        throw valueError(`Invalid month ${month} in DATE '${str}'.`, '22008');
    }
    const maxDay = getDaysInMonth(year, month);
    if (day < 1 || day > maxDay) {
        throw valueError(`Invalid day ${day} for month ${month} in DATE '${str}'.`, '22008');
    }
    if (tzSuffix) {
        parseTimezoneOffset(tzSuffix, 'DATE', str);
    }
    return new DateValue(`${match[1]}-${match[2]}-${match[3]}`);
};

/**
 * Parses and validates an ISO 8601 time string.
 * @param {string} str - Time string in HH:MM:SS format.
 * @returns {TimeValue} Parsed time value.
 * @throws {Error} If the time is invalid.
 */
export const parseTime = (str) => {
    const match = TIME_REGEX.exec(str);
    if (!match) {
        throw valueError(`Invalid TIME format: '${str}'. Expected HH:MM:SS[.fraction].`, '22007');
    }
    const hour = parseInt(match[1], 10);
    const minute = parseInt(match[2], 10);
    const second = parseInt(match[3], 10);
    const fraction = match[4] || '';

    if (hour < 0 || hour > 23) {
        throw valueError(`Invalid hour ${hour} in TIME '${str}'.`, '22008');
    }
    if (minute < 0 || minute > 59) {
        throw valueError(`Invalid minute ${minute} in TIME '${str}'.`, '22008');
    }
    if (second < 0 || second > 59) {
        throw valueError(`Invalid second ${second} in TIME '${str}'.`, '22008');
    }

    // Normalize fractional seconds to 6 digits (microseconds) for consistent sorting
    const hh = match[1];
    const mm = match[2];
    const ss = match[3];
    const normalizedFraction = normalizeMicrosFraction(fraction);
    const normalized = `${hh}:${mm}:${ss}${normalizedFraction}`;

    return new TimeValue(normalized);
};

/**
 * Validates calendar and clock components for TIMESTAMP and TIMESTAMPTZ values.
 * Prevents JavaScript Date silent rollover on out-of-range dates or times.
 */
function validateDateTimeComponents(year, month, day, hour, minute, second, typeName, originalStr) {
    if (month < 1 || month > 12) {
        throw valueError(`Invalid month ${month} in ${typeName} '${originalStr}'.`, '22008');
    }
    const maxDay = getDaysInMonth(year, month);
    if (day < 1 || day > maxDay) {
        throw valueError(`Invalid day ${day} for month ${month} in ${typeName} '${originalStr}'.`, '22008');
    }
    if (hour < 0 || hour > 23) {
        throw valueError(`Invalid hour ${hour} in ${typeName} '${originalStr}'.`, '22008');
    }
    if (minute < 0 || minute > 59) {
        throw valueError(`Invalid minute ${minute} in ${typeName} '${originalStr}'.`, '22008');
    }
    if (second < 0 || second > 59) {
        throw valueError(`Invalid second ${second} in ${typeName} '${originalStr}'.`, '22008');
    }
}

/**
 * Parses and validates an ISO 8601 timestamp string.
 * Accepts optional trailing timezone offsets (e.g. `Z`, `+01`, `+01:00`) and date-only
 * forms (e.g. `'2026-11-21 +01'` sent by pgjdbc) defaulting time to `00:00:00`.
 * @param {string} str - Timestamp string.
 * @returns {TimestampValue} Parsed timestamp value.
 * @throws {Error} If the timestamp is invalid.
 */
export const parseTimestamp = (str) => {
    const match = TIMESTAMP_REGEX.exec(str);
    let yyyy, mo, dd, hh, mi, ss, fraction, tzSuffix;
    if (match) {
        [, yyyy, mo, dd, hh, mi, ss, fraction = '', tzSuffix = null] = match;
    } else {
        const dateOnly = DATE_ONLY_TIMESTAMP_REGEX.exec(str);
        if (!dateOnly) {
            throw valueError(`Invalid TIMESTAMP format: '${str}'. Expected YYYY-MM-DDTHH:MM:SS[.fraction].`, '22007');
        }
        [, yyyy, mo, dd, tzSuffix = null] = dateOnly;
        hh = '00';
        mi = '00';
        ss = '00';
        fraction = '';
    }

    validateDateTimeComponents(
        parseInt(yyyy, 10),
        parseInt(mo, 10),
        parseInt(dd, 10),
        parseInt(hh, 10),
        parseInt(mi, 10),
        parseInt(ss, 10),
        'TIMESTAMP',
        str
    );

    if (tzSuffix) {
        // Validate offset bounds even though TIMESTAMP WITHOUT TIME ZONE discards the zone
        parseTimezoneOffset(tzSuffix, 'TIMESTAMP', str);
    }

    // Normalize to T separator and 6-digit fractional seconds for consistent sorting
    const normalizedFraction = normalizeMicrosFraction(fraction);
    const normalized = `${yyyy}-${mo}-${dd}T${hh}:${mi}:${ss}${normalizedFraction}`;
    return new TimestampValue(normalized);
};

/**
 * Parses and validates an ISO 8601 timestamp with timezone string.
 * Accepts explicit `Z` or `±HH[:MM]` offsets, and when no offset is present
 * interprets the wall-clock timestamp in `timeZone` (default `'UTC'`), storing as UTC.
 * @param {string} str - Timestamp with timezone string.
 * @param {string} [timeZone='UTC'] - Fallback session timezone when input omits an offset.
 * @returns {TimestampTZValue} Parsed timestamp value in UTC.
 * @throws {Error} If the timestamp is invalid.
 */
export const parseTimestampTZ = (str, timeZone = 'UTC') => {
    const match = TIMESTAMPTZ_REGEX.exec(str);
    let yyyy, mo, dd, hh, mi, ss, fraction, rawTz;
    if (match) {
        [, yyyy, mo, dd, hh, mi, ss, fraction = '', rawTz = null] = match;
    } else {
        const dateOnly = DATE_ONLY_TIMESTAMP_REGEX.exec(str);
        if (!dateOnly) {
            throw valueError(`Invalid TIMESTAMPTZ format: '${str}'. Expected YYYY-MM-DDTHH:MM:SS[.fraction][Z|±HH[:MM]].`, '22007');
        }
        [, yyyy, mo, dd, rawTz = null] = dateOnly;
        hh = '00';
        mi = '00';
        ss = '00';
        fraction = '';
    }

    const year = parseInt(yyyy, 10);
    const month = parseInt(mo, 10);
    const day = parseInt(dd, 10);
    const hour = parseInt(hh, 10);
    const minute = parseInt(mi, 10);
    const second = parseInt(ss, 10);

    validateDateTimeComponents(
        year, month, day, hour, minute, second,
        'TIMESTAMPTZ',
        str
    );

    if (rawTz) {
        const normalizedTz = parseTimezoneOffset(rawTz, 'TIMESTAMPTZ', str);
        const msFraction = fraction ? `.${fraction.slice(0, 3).padEnd(3, '0')}` : '';
        const isoString = `${yyyy}-${mo}-${dd}T${hh}:${mi}:${ss}${msFraction}${normalizedTz}`;
        const date = new Date(isoString);
        if (isNaN(date.getTime())) {
            throw valueError(`Invalid TIMESTAMPTZ value: '${str}'.`, '22007');
        }
        return new TimestampTZValue(date.toISOString());
    }

    const tzSpec = validateAndResolveTimeZone(timeZone || 'UTC');
    const utcSecMs = localDateTimeToUtcMs(year, month, day, hour, minute, second, tzSpec);
    const ms = fraction ? parseInt(fraction.slice(0, 3).padEnd(3, '0'), 10) : 0;
    return new TimestampTZValue(new Date(utcSecMs + ms).toISOString());
};

const FULL_MONTH_NAMES = [
    'january', 'february', 'march', 'april', 'may', 'june',
    'july', 'august', 'september', 'october', 'november', 'december'
];
const SHORT_MONTH_NAMES = [
    'jan', 'feb', 'mar', 'apr', 'may', 'jun',
    'jul', 'aug', 'sep', 'oct', 'nov', 'dec'
];

const FORMAT_TOKENS = [
    'YYYY', 'MONTH', 'HH24', 'HH12', 'A.M.', 'P.M.',
    'YYY', 'MON', 'YY', 'MM', 'DD', 'HH', 'MI', 'SS',
    'MS', 'US', 'AM', 'PM', 'TZ', 'OF', 'FX'
];

/**
 * Parses a date/time string using a PostgreSQL `to_date`/`to_timestamp` format template.
 * @param {string} str - Input date/time string
 * @param {string} fmt - Format template (e.g. `'YYYY-Mon-DD'`, `'YYYY-MM-DD HH24:MI:SS'`)
 * @returns {{ year: number, month: number, day: number, hour: number, minute: number, second: number, micros: number, tzOffset: string|null }}
 */
export function parseFormattedDateTime(str, fmt) {
    if (typeof str !== 'string' || typeof fmt !== 'string') {
        throw valueError('to_date/to_timestamp arguments must be strings', '22007');
    }

    let year = null;
    let month = null;
    let day = null;
    let hour = 0;
    let minute = 0;
    let second = 0;
    let micros = 0;
    let meridiem = null;
    let is12Hour = false;
    let tzOffset = null;
    let strictFx = false;

    let si = 0;
    let fi = 0;

    const matchDigits = (maxLen) => {
        if (!strictFx) {
            while (si < str.length && /\s/.test(str[si])) si++;
        }
        const slice = str.slice(si);
        const m = new RegExp(`^(\\d{1,${maxLen}})`).exec(slice);
        if (!m) {
            throw valueError(`invalid value "${slice.slice(0, 12)}" for format "${fmt}"`, '22007');
        }
        si += m[1].length;
        return parseInt(m[1], 10);
    };

    while (fi < fmt.length) {
        if (fmt[fi] === '"') {
            fi++;
            const closeIdx = fmt.indexOf('"', fi);
            if (closeIdx === -1) {
                throw valueError(`unterminated quoted literal in format "${fmt}"`, '22007');
            }
            const lit = fmt.slice(fi, closeIdx);
            if (!str.startsWith(lit, si)) {
                throw valueError(`input "${str}" does not match quoted text "${lit}" in format "${fmt}"`, '22007');
            }
            si += lit.length;
            fi = closeIdx + 1;
            continue;
        }

        const upperRest = fmt.slice(fi).toUpperCase();
        const tok = FORMAT_TOKENS.find(t => upperRest.startsWith(t));

        if (tok === 'FX' && fi === 0) {
            strictFx = true;
            fi += 2;
            continue;
        }

        if (tok) {
            fi += tok.length;
            switch (tok) {
                case 'YYYY':
                    year = matchDigits(4);
                    break;
                case 'YYY':
                    year = 2000 + matchDigits(3);
                    break;
                case 'YY': {
                    const yy = matchDigits(2);
                    year = yy <= 69 ? 2000 + yy : 1900 + yy;
                    break;
                }
                case 'MONTH': {
                    if (!strictFx) while (si < str.length && /\s/.test(str[si])) si++;
                    const lowerSlice = str.slice(si).toLowerCase();
                    const idx = FULL_MONTH_NAMES.findIndex(name => lowerSlice.startsWith(name));
                    if (idx === -1) {
                        throw valueError(`invalid month name in "${str}" for format "${fmt}"`, '22007');
                    }
                    month = idx + 1;
                    si += FULL_MONTH_NAMES[idx].length;
                    break;
                }
                case 'MON': {
                    if (!strictFx) while (si < str.length && /\s/.test(str[si])) si++;
                    const lowerSlice = str.slice(si).toLowerCase();
                    const idx = SHORT_MONTH_NAMES.findIndex(name => lowerSlice.startsWith(name));
                    if (idx === -1) {
                        throw valueError(`invalid abbreviated month name in "${str}" for format "${fmt}"`, '22007');
                    }
                    month = idx + 1;
                    si += SHORT_MONTH_NAMES[idx].length;
                    break;
                }
                case 'MM':
                    month = matchDigits(2);
                    break;
                case 'DD':
                    day = matchDigits(2);
                    break;
                case 'HH24':
                    hour = matchDigits(2);
                    is12Hour = false;
                    break;
                case 'HH12':
                case 'HH':
                    hour = matchDigits(2);
                    is12Hour = true;
                    break;
                case 'AM':
                case 'PM':
                case 'A.M.':
                case 'P.M.': {
                    if (!strictFx) while (si < str.length && /\s/.test(str[si])) si++;
                    const m = /^(a\.?m\.?|p\.?m\.?)/i.exec(str.slice(si));
                    if (!m) {
                        throw valueError(`invalid AM/PM indicator in "${str}" for format "${fmt}"`, '22007');
                    }
                    meridiem = m[1][0].toUpperCase() === 'P' ? 'PM' : 'AM';
                    si += m[1].length;
                    break;
                }
                case 'MI':
                    minute = matchDigits(2);
                    break;
                case 'SS':
                    second = matchDigits(2);
                    break;
                case 'US': {
                    if (!strictFx) while (si < str.length && /\s/.test(str[si])) si++;
                    const m = /^(\d{1,6})/.exec(str.slice(si));
                    if (!m) {
                        throw valueError(`invalid microseconds in "${str}" for format "${fmt}"`, '22007');
                    }
                    micros = parseInt(m[1].padEnd(6, '0'), 10);
                    si += m[1].length;
                    break;
                }
                case 'MS': {
                    if (!strictFx) while (si < str.length && /\s/.test(str[si])) si++;
                    const m = /^(\d{1,3})/.exec(str.slice(si));
                    if (!m) {
                        throw valueError(`invalid milliseconds in "${str}" for format "${fmt}"`, '22007');
                    }
                    micros = parseInt(m[1].padEnd(3, '0'), 10) * 1000;
                    si += m[1].length;
                    break;
                }
                case 'TZ':
                case 'OF': {
                    if (!strictFx) while (si < str.length && /\s/.test(str[si])) si++;
                    const tzMatch = /^(Z|UTC|GMT|[+-]\d{2}(?::?\d{2})?)/i.exec(str.slice(si));
                    if (!tzMatch) {
                        throw valueError(`invalid timezone in "${str}" for format "${fmt}"`, '22007');
                    }
                    const rawZone = tzMatch[1].toUpperCase();
                    if (rawZone === 'UTC' || rawZone === 'GMT' || rawZone === 'Z') {
                        tzOffset = 'Z';
                    } else if (/^[+-]\d{4}$/.test(rawZone)) {
                        tzOffset = `${rawZone.slice(0, 3)}:${rawZone.slice(3)}`;
                    } else {
                        tzOffset = rawZone;
                    }
                    si += tzMatch[1].length;
                    break;
                }
                default:
                    break;
            }
            continue;
        }

        const ch = fmt[fi];
        fi++;
        if (strictFx) {
            if (str[si] !== ch) {
                throw valueError(`input "${str}" does not match format "${fmt}"`, '22007');
            }
            si++;
        } else if (/\s/.test(ch)) {
            while (si < str.length && /\s/.test(str[si])) si++;
        } else if (si < str.length && str[si] === ch) {
            si++;
        } else if (!/[A-Za-z0-9]/.test(ch)) {
            while (si < str.length && (/\s/.test(str[si]) || !/[A-Za-z0-9]/.test(str[si]))) {
                const consumed = str[si];
                si++;
                if (consumed === ch) break;
            }
        }
    }

    const finalYear = year ?? 1;
    const finalMonth = month ?? 1;
    const finalDay = day ?? 1;

    if (is12Hour || meridiem !== null) {
        if (hour < 1 || hour > 12) {
            throw valueError(`hour "${hour}" is invalid for 12-hour clock in "${str}"`, '22008');
        }
        if (meridiem === 'AM') {
            hour = hour === 12 ? 0 : hour;
        } else if (meridiem === 'PM') {
            hour = hour === 12 ? 12 : hour + 12;
        }
    }

    validateDateTimeComponents(finalYear, finalMonth, finalDay, hour, minute, second, 'TIMESTAMP', str);

    return {
        year: finalYear,
        month: finalMonth,
        day: finalDay,
        hour,
        minute,
        second,
        micros,
        tzOffset
    };
}

/**
 * Converts a formatted date string into a `DateValue` using PostgreSQL `to_date(text, text)` rules.
 * @param {string} str - Input date string
 * @param {string} fmt - Format template
 * @returns {DateValue}
 */
export function toDateFromFormat(str, fmt) {
    const parts = parseFormattedDateTime(str, fmt);
    const yyyy = String(parts.year).padStart(4, '0');
    const mo = String(parts.month).padStart(2, '0');
    const dd = String(parts.day).padStart(2, '0');
    return new DateValue(`${yyyy}-${mo}-${dd}`);
}

/**
 * Converts a formatted timestamp string into a `TimestampValue` (or `TimestampTZValue`
 * if a timezone token was parsed) using PostgreSQL `to_timestamp(text, text)` rules.
 * @param {string} str - Input timestamp string
 * @param {string} fmt - Format template
 * @returns {TimestampValue|TimestampTZValue}
 */
export function toTimestampFromFormat(str, fmt) {
    const parts = parseFormattedDateTime(str, fmt);
    const yyyy = String(parts.year).padStart(4, '0');
    const mo = String(parts.month).padStart(2, '0');
    const dd = String(parts.day).padStart(2, '0');
    const hh = String(parts.hour).padStart(2, '0');
    const mi = String(parts.minute).padStart(2, '0');
    const ss = String(parts.second).padStart(2, '0');
    const microsStr = String(parts.micros).padStart(6, '0');

    if (parts.tzOffset) {
        const normTz = parseTimezoneOffset(parts.tzOffset, 'TIMESTAMPTZ', str);
        const msStr = microsStr.slice(0, 3);
        const d = new Date(`${yyyy}-${mo}-${dd}T${hh}:${mi}:${ss}.${msStr}${normTz}`);
        if (isNaN(d.getTime())) {
            throw valueError(`Invalid TIMESTAMPTZ value: '${str}'`, '22007');
        }
        return new TimestampTZValue(d.toISOString());
    }

    return new TimestampValue(`${yyyy}-${mo}-${dd}T${hh}:${mi}:${ss}.${microsStr}`);
}

/**
 * Returns the current date in `timeZone` as a `DateValue` (`YYYY-MM-DD`).
 * @param {Date} [now=new Date()] - Reference clock instant
 * @param {string} [timeZone='UTC'] - Session timezone
 * @returns {DateValue}
 */
export function getCurrentDate(now = new Date(), timeZone = 'UTC') {
    const tzSpec = validateAndResolveTimeZone(timeZone || 'UTC');
    const parts = getZonedPartsFromUtcMs(now.getTime(), tzSpec);
    const y = String(parts.year).padStart(4, '0');
    const m = String(parts.month).padStart(2, '0');
    const d = String(parts.day).padStart(2, '0');
    return new DateValue(`${y}-${m}-${d}`);
}

/**
 * Returns the current time in `timeZone` as a `TimeValue` (`HH:MM:SS.ssssss`).
 * @param {Date} [now=new Date()] - Reference clock instant
 * @param {string} [timeZone='UTC'] - Session timezone
 * @returns {TimeValue}
 */
export function getCurrentTime(now = new Date(), timeZone = 'UTC') {
    const tzSpec = validateAndResolveTimeZone(timeZone || 'UTC');
    const utcMs = now.getTime();
    const parts = getZonedPartsFromUtcMs(utcMs, tzSpec);
    const hh = String(parts.hour).padStart(2, '0');
    const mm = String(parts.minute).padStart(2, '0');
    const ss = String(parts.second).padStart(2, '0');
    const ms = String(((utcMs % 1000) + 1000) % 1000).padStart(3, '0');
    return new TimeValue(`${hh}:${mm}:${ss}.${ms}000`);
}

/**
 * Returns the current UTC timestamp as a `TimestampValue` (`YYYY-MM-DDTHH:MM:SS.ssssss`).
 * @param {Date} [now=new Date()] - Reference clock instant
 * @returns {TimestampValue}
 */
export function getCurrentTimestamp(now = new Date()) {
    const y = String(now.getUTCFullYear()).padStart(4, '0');
    const m = String(now.getUTCMonth() + 1).padStart(2, '0');
    const d = String(now.getUTCDate()).padStart(2, '0');
    const hh = String(now.getUTCHours()).padStart(2, '0');
    const mm = String(now.getUTCMinutes()).padStart(2, '0');
    const ss = String(now.getUTCSeconds()).padStart(2, '0');
    const ms = String(now.getUTCMilliseconds()).padStart(3, '0');
    return new TimestampValue(`${y}-${m}-${d}T${hh}:${mm}:${ss}.${ms}000`);
}

/**
 * Returns the current instant as a `TimestampTZValue` stored in UTC.
 * @param {Date} [now=new Date()] - Reference clock instant
 * @returns {TimestampTZValue}
 */
export function getCurrentTimestampTZ(now = new Date()) {
    return new TimestampTZValue(now.toISOString());
}

const ISO_DURATION_REGEX = /^([+-])?p(?:([+-]?\d+)y)?(?:([+-]?\d+)m)?(?:([+-]?\d+)d)?(?:t(?:([+-]?\d+)h)?(?:([+-]?\d+)m)?(?:([+-]?\d+(?:\.\d+)?)s)?)?$/;

/**
 * Formats calendar and clock interval components into canonical ISO 8601 duration form.
 * @param {{ years?: number, months?: number, days?: number, hours?: number, minutes?: number, seconds?: number }} parts
 * @returns {string}
 */
export function formatIsoInterval({ years = 0, months = 0, days = 0, hours = 0, minutes = 0, seconds = 0 }) {
    const roundedSec = Math.abs(seconds) < 1e-9 ? 0 : Number(seconds.toFixed(6));
    let iso = 'P';
    if (years) iso += `${years}Y`;
    if (months) iso += `${months}M`;
    if (days) iso += `${days}D`;
    if (hours || minutes || roundedSec) {
        iso += 'T';
        if (hours) iso += `${hours}H`;
        if (minutes) iso += `${minutes}M`;
        if (roundedSec) iso += `${roundedSec}S`;
    }
    return iso === 'P' ? 'PT0S' : iso;
}

/**
 * Parses a PostgreSQL-style or ISO 8601 duration interval string.
 * @param {string} str - Interval string like '1 day 2 hours', '3 month', or 'P1Y-2M'.
 * @returns {IntervalValue} Parsed interval value.
 * @throws {Error} If the interval is invalid.
 */
export const parseInterval = (str) => {
    const normalized = str.trim().toLowerCase();
    if (!normalized) {
        throw valueError(`Invalid INTERVAL: empty string.`, '22007');
    }

    // Check if it's already ISO 8601 duration format ([+-]P[n]Y[n]M[n]D[T[n]H[n]M[n]S])
    if (normalized.startsWith('p') || normalized.startsWith('-p') || normalized.startsWith('+p')) {
        const isoMatch = ISO_DURATION_REGEX.exec(normalized);
        if (!isoMatch) {
            throw valueError(`Invalid ISO 8601 duration format: '${str}'.`, '22007');
        }
        const bare = normalized.replace(/^[+-]/, '');
        if (bare === 'p' || bare === 'pt') {
            throw valueError(`Invalid INTERVAL: '${str}' has no duration components.`, '22007');
        }
        if (isoMatch[1] === '-') {
            return new IntervalValue(formatIsoInterval({
                years: isoMatch[2] ? -parseInt(isoMatch[2], 10) : 0,
                months: isoMatch[3] ? -parseInt(isoMatch[3], 10) : 0,
                days: isoMatch[4] ? -parseInt(isoMatch[4], 10) : 0,
                hours: isoMatch[5] ? -parseInt(isoMatch[5], 10) : 0,
                minutes: isoMatch[6] ? -parseInt(isoMatch[6], 10) : 0,
                seconds: isoMatch[7] ? -parseFloat(isoMatch[7]) : 0
            }));
        }
        const cleanIso = (isoMatch[1] === '+' ? str.trim().slice(1) : str.trim()).toUpperCase();
        return new IntervalValue(cleanIso);
    }

    // Parse PostgreSQL-style interval
    let match;
    let years = 0, months = 0, days = 0, hours = 0, minutes = 0, seconds = 0;
    let matched = false;

    // Reset global regex state to avoid stateful matching bugs
    INTERVAL_PARTS_REGEX.lastIndex = 0;
    while ((match = INTERVAL_PARTS_REGEX.exec(normalized)) !== null) {
        matched = true;
        const unit = match[2].toLowerCase();
        const intVal = parseInt(match[1], 10);

        if (unit.startsWith('year')) years += intVal;
        else if (unit.startsWith('mon')) months += intVal;
        else if (unit.startsWith('day')) days += intVal;
        else if (unit.startsWith('hour')) hours += intVal;
        else if (unit.startsWith('min')) minutes += intVal;
        else if (unit.startsWith('sec')) seconds += parseFloat(match[1]);
    }

    if (!matched) {
        throw valueError(`Invalid INTERVAL format: '${str}'.`, '22007');
    }

    return new IntervalValue(formatIsoInterval({ years, months, days, hours, minutes, seconds }));
};

/**
 * Extracts `{ years, months, days, hours, minutes, seconds }` from an `IntervalValue`.
 * Supports both canonical ISO 8601 durations and `AGE()` human-readable interval output.
 * @param {IntervalValue} intervalVal
 * @returns {{ years: number, months: number, days: number, hours: number, minutes: number, seconds: number }}
 */
export function decomposeInterval(intervalVal) {
    const raw = intervalVal.value.trim();
    const lower = raw.toLowerCase();
    if (lower.startsWith('p') || lower.startsWith('-p') || lower.startsWith('+p')) {
        const m = ISO_DURATION_REGEX.exec(lower);
        if (!m) {
            throw valueError(`Invalid INTERVAL value: '${raw}'.`, '22007');
        }
        const sign = m[1] === '-' ? -1 : 1;
        return {
            years: sign * (m[2] ? parseInt(m[2], 10) : 0),
            months: sign * (m[3] ? parseInt(m[3], 10) : 0),
            days: sign * (m[4] ? parseInt(m[4], 10) : 0),
            hours: sign * (m[5] ? parseInt(m[5], 10) : 0),
            minutes: sign * (m[6] ? parseInt(m[6], 10) : 0),
            seconds: sign * (m[7] ? parseFloat(m[7]) : 0)
        };
    }

    let years = 0, months = 0, days = 0, hours = 0, minutes = 0, seconds = 0;
    INTERVAL_PARTS_REGEX.lastIndex = 0;
    let m;
    while ((m = INTERVAL_PARTS_REGEX.exec(lower)) !== null) {
        const unit = m[2].toLowerCase();
        if (unit.startsWith('year')) years += parseInt(m[1], 10);
        else if (unit.startsWith('mon')) months += parseInt(m[1], 10);
        else if (unit.startsWith('day')) days += parseInt(m[1], 10);
        else if (unit.startsWith('hour')) hours += parseInt(m[1], 10);
        else if (unit.startsWith('min')) minutes += parseInt(m[1], 10);
        else if (unit.startsWith('sec')) seconds += parseFloat(m[1]);
    }
    const hmsMatch = /(?:^|\s)([+-])?(\d{2,}):(\d{2}):(\d{2}(?:\.\d+)?)(?:\s|$)/.exec(lower);
    if (hmsMatch) {
        const s = hmsMatch[1] === '-' ? -1 : 1;
        hours += s * parseInt(hmsMatch[2], 10);
        minutes += s * parseInt(hmsMatch[3], 10);
        seconds += s * parseFloat(hmsMatch[4]);
    }
    return { years, months, days, hours, minutes, seconds };
}

/**
 * Extracts calendar/clock fields from a DATE, TIMESTAMP, or TIMESTAMPTZ runtime wrapper.
 * @param {DateValue|TimestampValue|TimestampTZValue} val
 * @returns {{ year: number, month: number, day: number, hour: number, minute: number, second: number, micros: number }}
 */
function extractDateTimeParts(val) {
    if (isDate(val)) {
        const m = DATE_REGEX.exec(val.value);
        if (!m) throw valueError(`Invalid DATE value: '${val.value}'`, '22007');
        return {
            year: parseInt(m[1], 10),
            month: parseInt(m[2], 10),
            day: parseInt(m[3], 10),
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0
        };
    }
    const regex = isTimestampTZ(val) ? TIMESTAMPTZ_REGEX : TIMESTAMP_REGEX;
    const m = regex.exec(val.value);
    if (!m) throw valueError(`Invalid timestamp value: '${val.value}'`, '22007');
    const frac = m[7] ? m[7].slice(0, 6).padEnd(6, '0') : '000000';
    return {
        year: parseInt(m[1], 10),
        month: parseInt(m[2], 10),
        day: parseInt(m[3], 10),
        hour: parseInt(m[4], 10),
        minute: parseInt(m[5], 10),
        second: parseInt(m[6], 10),
        micros: parseInt(frac, 10)
    };
}

/**
 * Converts calendar/clock fields of a DATE/TIMESTAMP/TIMESTAMPTZ to UTC microseconds since epoch.
 * @param {DateValue|TimestampValue|TimestampTZValue} val
 * @returns {bigint}
 */
function dateTimeToUtcMicros(val) {
    const p = extractDateTimeParts(val);
    const d = new Date(0);
    d.setUTCFullYear(p.year, p.month - 1, p.day);
    d.setUTCHours(p.hour, p.minute, p.second, 0);
    return BigInt(d.getTime()) * 1000n + BigInt(p.micros);
}

/**
 * Adds or subtracts an `IntervalValue` from a `DATE`, `TIMESTAMP`, `TIMESTAMPTZ`, `TIME`, or `INTERVAL`.
 * Applies PostgreSQL calendar month-end clamping before pure-UTC day/time microsecond arithmetic.
 * @param {DateValue|TimestampValue|TimestampTZValue|TimeValue|IntervalValue} temporalVal - Base temporal value
 * @param {IntervalValue} intervalVal - Interval delta
 * @param {number} [sign=1] - `1` for addition, `-1` for subtraction
 * @returns {TimestampValue|TimestampTZValue|TimeValue|IntervalValue}
 */
export function addIntervalToTemporal(temporalVal, intervalVal, sign = 1) {
    const iv = decomposeInterval(intervalVal);
    const y = iv.years * sign;
    const mo = iv.months * sign;
    const d = iv.days * sign;
    const h = iv.hours * sign;
    const mi = iv.minutes * sign;
    const s = iv.seconds * sign;

    if (isInterval(temporalVal)) {
        const base = decomposeInterval(temporalVal);
        return new IntervalValue(formatIsoInterval({
            years: base.years + y,
            months: base.months + mo,
            days: base.days + d,
            hours: base.hours + h,
            minutes: base.minutes + mi,
            seconds: base.seconds + s
        }));
    }

    if (isTime(temporalVal)) {
        const m = TIME_REGEX.exec(temporalVal.value);
        if (!m) throw valueError(`Invalid TIME value: '${temporalVal.value}'`, '22007');
        const baseMicros =
            ((BigInt(parseInt(m[1], 10)) * 60n + BigInt(parseInt(m[2], 10))) * 60n + BigInt(parseInt(m[3], 10))) * 1000000n +
            BigInt(m[4] ? parseInt(m[4].slice(0, 6).padEnd(6, '0'), 10) : 0);
        const deltaMicros =
            BigInt(h) * 3600000000n +
            BigInt(mi) * 60000000n +
            BigInt(Math.round(s * 1000000));
        const DAY_MICROS = 86400000000n;
        const wrapped = ((baseMicros + deltaMicros) % DAY_MICROS + DAY_MICROS) % DAY_MICROS;
        const totalSec = Number(wrapped / 1000000n);
        const remMicros = Number(wrapped % 1000000n);
        const outH = String(Math.floor(totalSec / 3600)).padStart(2, '0');
        const outM = String(Math.floor((totalSec % 3600) / 60)).padStart(2, '0');
        const outS = String(totalSec % 60).padStart(2, '0');
        const frac = remMicros !== 0 ? `.${String(remMicros).padStart(6, '0')}` : '';
        return new TimeValue(`${outH}:${outM}:${outS}${frac}`);
    }

    const p = extractDateTimeParts(temporalVal);
    const totalMonths = p.year * 12 + (p.month - 1) + (y * 12 + mo);
    const newYear = Math.floor(totalMonths / 12);
    const newMonth = totalMonths - newYear * 12 + 1;
    const newDay = Math.min(p.day, getDaysInMonth(newYear, newMonth));

    const baseDate = new Date(0);
    baseDate.setUTCFullYear(newYear, newMonth - 1, newDay);
    baseDate.setUTCHours(p.hour, p.minute, p.second, 0);

    const deltaMicros =
        (BigInt(d) * 86400n + BigInt(h) * 3600n + BigInt(mi) * 60n) * 1000000n +
        BigInt(Math.round(s * 1000000));
    const finalMicros = BigInt(baseDate.getTime()) * 1000n + BigInt(p.micros) + deltaMicros;
    const remMicros = Number(((finalMicros % 1000n) + 1000n) % 1000n);
    const finalMs = Number((finalMicros - BigInt(remMicros)) / 1000n);

    const outDate = new Date(finalMs);
    const outYear = String(outDate.getUTCFullYear()).padStart(4, '0');
    const outMonth = String(outDate.getUTCMonth() + 1).padStart(2, '0');
    const outDay = String(outDate.getUTCDate()).padStart(2, '0');
    const outH = String(outDate.getUTCHours()).padStart(2, '0');
    const outM = String(outDate.getUTCMinutes()).padStart(2, '0');
    const outS = String(outDate.getUTCSeconds()).padStart(2, '0');
    const outMicros = outDate.getUTCMilliseconds() * 1000 + remMicros;

    if (isTimestampTZ(temporalVal)) {
        const msPart = String(Math.floor(outMicros / 1000)).padStart(3, '0');
        return new TimestampTZValue(`${outYear}-${outMonth}-${outDay}T${outH}:${outM}:${outS}.${msPart}Z`);
    }

    const frac = outMicros !== 0 ? `.${String(outMicros).padStart(6, '0')}` : '';
    return new TimestampValue(`${outYear}-${outMonth}-${outDay}T${outH}:${outM}:${outS}${frac}`);
}

/**
 * Adds an integer number of days to a `DateValue` using UTC calendar arithmetic.
 * @param {DateValue} dateVal - Base date
 * @param {number} days - Whole days to add (may be negative)
 * @returns {DateValue}
 */
export function addDaysToDate(dateVal, days) {
    if (!Number.isFinite(days)) {
        throw valueError('Invalid day offset for DATE arithmetic', '22008');
    }
    const p = extractDateTimeParts(dateVal);
    const d = new Date(0);
    d.setUTCFullYear(p.year, p.month - 1, p.day + Math.trunc(days));
    d.setUTCHours(0, 0, 0, 0);
    const y = String(d.getUTCFullYear()).padStart(4, '0');
    const m = String(d.getUTCMonth() + 1).padStart(2, '0');
    const day = String(d.getUTCDate()).padStart(2, '0');
    return new DateValue(`${y}-${m}-${day}`);
}

/**
 * Computes the signed difference in whole days between two `DateValue` instances (`d1 - d2`).
 * @param {DateValue} d1
 * @param {DateValue} d2
 * @returns {number}
 */
export function diffDatesInDays(d1, d2) {
    const p1 = extractDateTimeParts(d1);
    const p2 = extractDateTimeParts(d2);
    const t1 = new Date(0);
    t1.setUTCFullYear(p1.year, p1.month - 1, p1.day);
    t1.setUTCHours(0, 0, 0, 0);
    const t2 = new Date(0);
    t2.setUTCFullYear(p2.year, p2.month - 1, p2.day);
    t2.setUTCHours(0, 0, 0, 0);
    return Math.round((t1.getTime() - t2.getTime()) / 86400000);
}

/**
 * Computes the difference `ts1 - ts2` between two timestamp values as an `IntervalValue`.
 * @param {TimestampValue|TimestampTZValue} ts1
 * @param {TimestampValue|TimestampTZValue} ts2
 * @returns {IntervalValue}
 */
export function diffTimestampsToInterval(ts1, ts2) {
    const diffMicros = dateTimeToUtcMicros(ts1) - dateTimeToUtcMicros(ts2);
    const DAY_MICROS = 86400000000n;
    const HOUR_MICROS = 3600000000n;
    const MIN_MICROS = 60000000n;

    const days = Number(diffMicros / DAY_MICROS);
    let rem = diffMicros % DAY_MICROS;
    const hours = Number(rem / HOUR_MICROS);
    rem %= HOUR_MICROS;
    const minutes = Number(rem / MIN_MICROS);
    rem %= MIN_MICROS;
    const seconds = Number(rem) / 1000000;

    return new IntervalValue(formatIsoInterval({ days, hours, minutes, seconds }));
}

// ============================================================================
// Existing Numeric Type Helpers
// ============================================================================

/**
 * Checks if a value is a Decimal instance.
 * @param {*} val - The value to check.
 * @returns {boolean} True if the value is a Decimal instance.
 */
export const isDecimal = (val) => val instanceof Decimal;

/**
 * Checks if a value is an integer type (number or BigInt).
 * @param {*} val - The value to check.
 * @returns {boolean} True if the value is a number or BigInt.
 */
export const isInteger = (val) => (typeof val === 'number' && Number.isInteger(val)) || typeof val === 'bigint';

/**
 * Checks if a value is numeric (number, BigInt, or Decimal).
 * @param {*} val - The value to check.
 * @returns {boolean} True if the value is a number, BigInt, or Decimal.
 */
export const isNumeric = (val) => typeof val === 'number' || typeof val === 'bigint' || isDecimal(val);

/**
 * Converts a value to its storage representation.
 * Decimals are serialized as { __decimal: \"stringValue\" } for exact precision.
 * Date/time types are serialized with type tag prefixes.
 * @param {*} val - The value to convert.
 * @returns {*} The storage-safe representation.
 */
export const toStorageValue = (val) => {
    if (isDecimal(val)) {
        return { __decimal: val.toString() };
    }
    if (typeof val === 'bigint') {
        return { __bigint: val.toString() };
    }
    // Date/time type wrappers
    if (isDate(val)) {
        return { __date: val.value };
    }
    if (isTime(val)) {
        return { __time: val.value };
    }
    if (isTimestamp(val)) {
        return { __timestamp: val.value };
    }
    if (isTimestampTZ(val)) {
        return { __timestamptz: val.value };
    }
    if (isInterval(val)) {
        return { __interval: val.value };
    }
    if (isUuid(val)) {
        return { __uuid: val.value };
    }
    if (isBytea(val)) {
        return { __bytea: val.buffer.toString('base64') };
    }
    if (isJson(val)) {
        return { __json: val.value };
    }
    if (isJsonb(val)) {
        return { __jsonb: val.value };
    }
    if (isEnumValue(val)) {
        return {
            __enum: true,
            label: val.label,
            sortOrder: val.sortOrder,
            ...(val.typeName ? { typeName: val.typeName } : {}),
            ...(val.typeOid != null ? { typeOid: val.typeOid } : {})
        };
    }
    if (isArrayValue(val)) {
        return {
            __array: val.elements.map(elem => (elem === null || elem === undefined ? null : toStorageValue(elem))),
            elementType: val.elementType
        };
    }
    return val;
};

/**
 * Converts a storage value back to its runtime representation.
 * Detects type tags and restores appropriate wrapper instances.
 * @param {*} val - The stored value.
 * @returns {*} The runtime representation.
 */
export const fromStorageValue = (val) => {
    if (val && typeof val === 'object') {
        if ('__decimal' in val) return new Decimal(val.__decimal);
        if ('__bigint' in val) return BigInt(val.__bigint);
        if ('__date' in val) return new DateValue(val.__date);
        if ('__time' in val) return new TimeValue(val.__time);
        if ('__timestamp' in val) return new TimestampValue(val.__timestamp);
        if ('__timestamptz' in val) return new TimestampTZValue(val.__timestamptz);
        if ('__interval' in val) return new IntervalValue(val.__interval);
        if ('__uuid' in val) return new UuidValue(val.__uuid);
        if ('__bytea' in val) return new ByteaValue(Buffer.from(val.__bytea, 'base64'));
        if ('__json' in val) return new JsonValue(val.__json);
        if ('__jsonb' in val) return new JsonbValue(JSON.parse(val.__jsonb), val.__jsonb);
        if ('__enum' in val) return new EnumValue(val.label, val.sortOrder, val.typeName ?? null, val.typeOid ?? null);
        if ('__array' in val) {
            return new ArrayValue(
                val.__array.map(elem => (elem === null || elem === undefined ? null : fromStorageValue(elem))),
                val.elementType || 'ANY'
            );
        }
    }
    return val;
};

/**
 * Converts a row array's values from storage format.
 * @param {Array} row - The row array from storage.
 * @returns {Array} Row with type wrappers restored.
 */
export const fromStorageRow = (row) => {
    if (!Array.isArray(row)) return row;
    return row.map(fromStorageValue);
};

/**
 * Converts a row array's values to storage format.
 * @param {Array} row - The row array to store.
 * @returns {Array} Row with types serialized.
 */
export const toStorageRow = (row) => {
    if (!Array.isArray(row)) return row;
    return row.map(toStorageValue);
};

/**
 * Converts a value to JSON-serializable format for client responses.
 * @param {*} val - The value to convert.
 * @param {Object|null} [session=null] - Active session for timezone-aware TIMESTAMPTZ formatting.
 * @returns {*} JSON-serializable representation.
 */
export const toOutputValue = (val, session = null) => {
    if (isDecimal(val)) {
        if (val.isNaN()) return 'NaN';
        // Match common SQL behavior: very small/large numbers use scientific notation
        const num = val.toNumber();
        if (Math.abs(num) < 1e-6 && num !== 0) {
            return val.toExponential().replace('e', 'E');
        }
        return val.toString();
    }
    if (typeof val === 'bigint') return val.toString();
    if (isTimestampTZ(val)) return formatTimestampTZ(val, getSessionTimeZone(session));
    if (isTemporal(val)) return val.toString();
    if (isArrayValue(val)) return formatArrayText(val, getSessionTimeZone(session));
    if (isUuid(val) || isBytea(val) || isJsonOrJsonb(val) || isEnumValue(val)) return val.toString();
    return val;
};

/**
 * Converts a numeric value to native JavaScript float.
 * Used for REAL/DOUBLE PRECISION column storage (IEEE 754 semantics).
 * @param {*} val - The value to convert.
 * @returns {number|null} Native JavaScript number.
 */
export const toFloat = (val) => {
    if (val === null || val === undefined) return null;
    if (isDecimal(val)) return val.toNumber();
    if (typeof val === 'number') return val;
    return Number(val);
};

/**
 * Converts a numeric value to 32-bit float (single precision).
 * Used for REAL column storage to match PostgreSQL 4-byte float semantics.
 * @param {*} val - The value to convert.
 * @returns {number|null} 32-bit precision float.
 */
export const toFloat32 = (val) => {
    if (val === null || val === undefined) return null;
    const num = toFloat(val);
    // Use Float32Array to coerce to 32-bit precision
    const float32 = new Float32Array(1);
    float32[0] = num;
    return float32[0];
};

/**
 * Converts a numeric value to JavaScript BigInt.
 * Used for BIGINT column storage.
 * @param {*} val - The value to convert.
 * @returns {bigint|null} JavaScript BigInt.
 */
export const toBigInt = (val) => {
    if (val === null || val === undefined) return null;
    if (typeof val === 'bigint') return val;
    if (typeof val === 'number') return BigInt(Math.trunc(val));
    if (isDecimal(val)) return BigInt(val.trunc().toString());
    return BigInt(val);
};

/**
 * Determines the type string for a runtime value.
 * @param {*} val - The value to check.
 * @returns {string} Type name for wire protocol.
 */
export const getValueType = (val) => {
    if (val === null || val === undefined) return 'NULL';
    if (isDecimal(val)) return 'NUMERIC';
    if (typeof val === 'bigint') return 'BIGINT';
    if (typeof val === 'number') return 'INTEGER';
    if (typeof val === 'boolean') return 'BOOLEAN';
    if (typeof val === 'string') return 'STRING';
    if (isDate(val)) return 'DATE';
    if (isTime(val)) return 'TIME';
    if (isTimestamp(val)) return 'TIMESTAMP';
    if (isTimestampTZ(val)) return 'TIMESTAMPTZ';
    if (isInterval(val)) return 'INTERVAL';
    if (isUuid(val)) return 'UUID';
    if (isBytea(val)) return 'BYTEA';
    if (isJson(val)) return 'JSON';
    if (isJsonb(val)) return 'JSONB';
    if (isEnumValue(val)) return val.typeName || 'ENUM';
    if (isArrayValue(val)) return `${val.elementType}[]`;
    return 'UNKNOWN';
};

/**
 * Compares two values, handling Decimal and temporal types correctly.
 * Returns -1 if a < b, 0 if a === b, 1 if a > b.
 * @param {*} a - First value.
 * @param {*} b - Second value.
 * @returns {number} Comparison result.
 */
export const compareValues = (a, b) => {
    // Treat NULL as larger than any non-null value (PostgreSQL default behavior)
    if ((a === null || a === undefined) && (b === null || b === undefined)) return 0;
    if (a === null || a === undefined) return 1;
    if (b === null || b === undefined) return -1;

    // Handle Decimal comparisons using Decimal.js methods
    if (isDecimal(a) || isDecimal(b)) {
        const decA = isDecimal(a) ? a : new Decimal(typeof a === 'bigint' ? a.toString() : a);
        const decB = isDecimal(b) ? b : new Decimal(typeof b === 'bigint' ? b.toString() : b);
        if (decA.isNaN() || decB.isNaN()) {
            if (decA.isNaN() && decB.isNaN()) return 0;
            return decA.isNaN() ? 1 : -1;
        }
        if (decA.lt(decB)) return -1;
        if (decA.gt(decB)) return 1;
        return 0;
    }
    // Handle BigInt comparisons (can compare with numbers too)
    if (typeof a === 'bigint' || typeof b === 'bigint') {
        if (a < b) return -1;
        if (a > b) return 1;
        return 0;
    }
    // Handle temporal type comparisons (normalize optional fractional precision and Z suffix)
    if (isTemporal(a) && isTemporal(b)) {
        const normalizeTemporalForCompare = (val) => {
            const s = val.toString();
            if (isTimestamp(val) || isTimestampTZ(val)) {
                const stripped = s.endsWith('Z') ? s.slice(0, -1) : s;
                const dotIdx = stripped.indexOf('.');
                if (dotIdx === -1) return `${stripped}.000000`;
                const frac = stripped.slice(dotIdx + 1).slice(0, 6).padEnd(6, '0');
                return `${stripped.slice(0, dotIdx)}.${frac}`;
            }
            if (isDate(val)) {
                return `${s}T00:00:00.000000`;
            }
            if (isTime(val)) {
                return s.includes('.') ? s : `${s}.000000`;
            }
            return s;
        };
        const strA = normalizeTemporalForCompare(a);
        const strB = normalizeTemporalForCompare(b);
        if (strA < strB) return -1;
        if (strA > strB) return 1;
        return 0;
    }
    // Extended core types
    if (isBytea(a) && isBytea(b)) {
        return Buffer.compare(a.buffer, b.buffer);
    }
    if (isUuid(a) && isUuid(b)) {
        return a.value < b.value ? -1 : (a.value > b.value ? 1 : 0);
    }
    if ((isUuid(a) && typeof b === 'string') || (typeof a === 'string' && isUuid(b))) {
        const ua = isUuid(a) ? a.value : parseUuid(a).value;
        const ub = isUuid(b) ? b.value : parseUuid(b).value;
        return ua < ub ? -1 : (ua > ub ? 1 : 0);
    }
    if (isJsonOrJsonb(a) && isJsonOrJsonb(b)) {
        return compareJsonValues(a.parsed, b.parsed);
    }
    if (isEnumValue(a) && isEnumValue(b)) {
        if (a.typeName && b.typeName && a.typeName.toLowerCase() !== b.typeName.toLowerCase()) {
            throw valueError(`operator does not exist: ${a.typeName} = ${b.typeName}`, '42883');
        }
        return a.sortOrder < b.sortOrder ? -1 : (a.sortOrder > b.sortOrder ? 1 : 0);
    }
    if (isArrayValue(a) && isArrayValue(b)) {
        const minLen = Math.min(a.elements.length, b.elements.length);
        for (let i = 0; i < minLen; i++) {
            const cmp = compareValues(a.elements[i], b.elements[i]);
            if (cmp !== 0) return cmp;
        }
        return a.elements.length - b.elements.length;
    }
    // Standard JavaScript comparison for other types
    if (a < b) return -1;
    if (a > b) return 1;
    return 0;
};

/**
 * Serializes any SQL runtime value (or tuple of values) into a canonical,
 * collision-free string key suitable for Map/Set lookups in GROUP BY,
 * set operations, and UNIQUE index backfills. Handles BigInt, Decimal,
 * temporal wrappers, and arrays without throwing JSON.stringify TypeErrors.
 * @param {*} value - Runtime value or array of values.
 * @returns {string} Canonical equality key.
 */
export function serializeKeyValue(value) {
    if (value === null || value === undefined) {
        return 'null';
    }

    if (typeof value === 'boolean') {
        return value ? 'bool:true' : 'bool:false';
    }

    if (typeof value === 'bigint') {
        const dec = new Decimal(value.toString());
        return dec.isZero() ? 'num:0' : `num:${dec.toExponential()}`;
    }

    if (typeof value === 'number') {
        if (!Number.isFinite(value)) {
            return `num:${String(value)}`;
        }
        // Normalize -0 and cross-type numeric values (INTEGER/BIGINT/NUMERIC) via canonical Decimal form.
        const dec = new Decimal(value === 0 ? 0 : value);
        return dec.isZero() ? 'num:0' : `num:${dec.toExponential()}`;
    }

    if (isDecimal(value)) {
        if (value.isNaN()) return 'num:NaN';
        return value.isZero() ? 'num:0' : `num:${value.toExponential()}`;
    }

    if (typeof value === 'string') {
        return `str:${JSON.stringify(value)}`;
    }

    if (isDate(value)) return `date:${value.value}`;
    if (isTime(value)) {
        const s = value.value;
        const dotIdx = s.indexOf('.');
        if (dotIdx === -1) return `time:${s}`;
        const frac = s.slice(dotIdx + 1).slice(0, 6).replace(/0+$/, '');
        return frac.length > 0 ? `time:${s.slice(0, dotIdx)}.${frac}` : `time:${s.slice(0, dotIdx)}`;
    }
    if (isTimestamp(value)) {
        const s = value.value;
        const stripped = s.endsWith('Z') ? s.slice(0, -1) : s;
        const dotIdx = stripped.indexOf('.');
        if (dotIdx === -1) return `timestamp:${stripped}`;
        const frac = stripped.slice(dotIdx + 1).slice(0, 6).replace(/0+$/, '');
        return frac.length > 0 ? `timestamp:${stripped.slice(0, dotIdx)}.${frac}` : `timestamp:${stripped.slice(0, dotIdx)}`;
    }
    if (isTimestampTZ(value)) {
        const s = value.value;
        const stripped = s.endsWith('Z') ? s.slice(0, -1) : s;
        const dotIdx = stripped.indexOf('.');
        const base = dotIdx === -1 ? stripped : stripped.slice(0, dotIdx);
        const rawFrac = dotIdx === -1 ? '' : stripped.slice(dotIdx + 1).slice(0, 6);
        const trimmed = rawFrac.replace(/0+$/, '');
        // Match ISO-8601 millisecond form (.000Z) when sub-millisecond digits are zero while preserving non-zero microseconds.
        const frac = trimmed.length <= 3 ? trimmed.padEnd(3, '0') : trimmed;
        return `timestamptz:${base}.${frac}Z`;
    }
    if (isInterval(value)) return `interval:${value.value}`;
    if (isUuid(value)) return `uuid:${value.value}`;
    if (isBytea(value)) return `bytea:${value.buffer.toString('hex')}`;
    if (isJson(value)) return `json:${canonicalJsonStringify(value.parsed)}`;
    if (isJsonb(value)) return `jsonb:${value.value}`;
    if (isEnumValue(value)) return `enum:${(value.typeName || '').toLowerCase()}:${value.label}`;
    if (isArrayValue(value)) return `arr:[${value.elements.map(serializeKeyValue).join(',')}]`;
    if (value instanceof Date) return `jsdate:${value.toISOString()}`;

    if (Array.isArray(value)) {
        return `[${value.map(serializeKeyValue).join(',')}]`;
    }

    if (typeof value === 'object') {
        // Unwrap storage-tagged values if a caller passed raw storage objects.
        const unwrapped = fromStorageValue(value);
        if (unwrapped !== value) {
            return serializeKeyValue(unwrapped);
        }
        const entries = Object.keys(value)
            .sort()
            .map(k => `${JSON.stringify(k)}:${serializeKeyValue(value[k])}`);
        return `{${entries.join(',')}}`;
    }

    return `other:${String(value)}`;
}

export { Decimal };


// ============================================================================
// Type Validation and Casting
// ============================================================================

export const NUMERIC_STRING_REGEX = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/;

/**
 * Enforces `NUMERIC(precision, scale)` rounding (half-away-from-zero) and integer-part
 * overflow checks (`integerDigits > precision - scale` -> SQLSTATE `22003`).
 * @param {Decimal} dec - Finite or NaN Decimal value
 * @param {number} precision - Total significant digits (1..1000)
 * @param {number} [scale=0] - Fractional digits (0..precision)
 * @returns {Decimal} Rounded Decimal value
 */
export function enforceNumericPrecisionScale(dec, precision, scale = 0) {
    if (dec.isNaN()) {
        return dec;
    }
    if (!dec.isFinite()) {
        throw valueError('numeric field overflow', '22003');
    }
    const s = scale ?? 0;
    const rounded = dec.toDecimalPlaces(s, Decimal.ROUND_HALF_UP);
    const intDigits = rounded.isZero() ? 0 : (rounded.e >= 0 ? rounded.e + 1 : 0);
    const maxIntDigits = precision - s;
    if (intDigits > maxIntDigits) {
        throw valueError(
            `numeric field overflow: a field with precision ${precision}, scale ${s} must round to an absolute value less than 10^${maxIntDigits}`,
            '22003'
        );
    }
    return rounded;
}

const INTEGER_ASSIGNMENT_LIMITS = Object.freeze({
    SMALLINT: { min: -32768n, max: 32767n, asBigInt: false, rangeLabel: '(-32768 to 32767)' },
    INTEGER: { min: -2147483648n, max: 2147483647n, asBigInt: false, rangeLabel: '(-2147483648 to 2147483647)' },
    BIGINT: { min: -9223372036854775808n, max: 9223372036854775807n, asBigInt: true, rangeLabel: '' }
});

/**
 * Parses a decimal integer string for PostgreSQL assignment coercion (`DEFAULT '0'`).
 * @param {string} str - Raw string input
 * @param {string} targetType - Target SQL integer type name
 * @returns {bigint}
 */
function parseIntegerString(str, targetType) {
    const trimmed = str.trim();
    if (!/^[+-]?\d+$/.test(trimmed)) {
        throw valueError(`Invalid input syntax for type ${targetType.toLowerCase()}: "${str}"`, '22P02');
    }
    return BigInt(trimmed);
}

/**
 * Validates and coerces an integer or integer-string value into the target signed bit width.
 * @param {*} value - Runtime value
 * @param {string} valueType - Runtime type tag
 * @param {object} colDef - Column descriptor
 * @param {'SMALLINT'|'INTEGER'|'BIGINT'} targetType - Canonical integer type
 * @returns {number|bigint}
 */
function coerceIntegerAssignment(value, valueType, colDef, targetType) {
    let bigVal;
    if (valueType === 'STRING') {
        bigVal = parseIntegerString(value, targetType);
    } else if (isInteger(value)) {
        bigVal = toBigInt(value);
    } else {
        throw valueError(`Cannot store ${valueType} into ${targetType} column ${colDef.name}`, '42804');
    }

    const limits = INTEGER_ASSIGNMENT_LIMITS[targetType];
    if (bigVal < limits.min || bigVal > limits.max) {
        const suffix = limits.rangeLabel ? ` ${limits.rangeLabel}` : '';
        throw valueError(`Value ${value} is out of range for ${targetType}${suffix}`, '22003');
    }
    return limits.asBigInt ? bigVal : Number(bigVal);
}

/**
 * Validates a value against column constraints and returning the properly cast
 * value (e.g. coercing integer types to BigInt if needed or capping string length).
 * 
 * @param {*} value - The input value to validate
 * @param {object} colDef - The column definition (notNull, dataType, name, length, precision, scale)
 * @param {object|null} [session=null] - Active session for timezone-aware temporal conversions
 * @param {{ schemaName?: string, tableName?: string }|null} [context=null] - Optional table context for structured 23502 metadata
 * @throws {ValidationError} - If the value violates constraints
 * @returns {*} - The validated and properly typed value
 */
export function validateAndCastValue(value, colDef, session = null, context = null) {
    const columnType = colDef.dataType;
    const valueType = getValueType(value);
    const timeZone = getSessionTimeZone(session);

    // NOT NULL constraint check
    if (colDef.notNull && (value === null || value === undefined)) {
        throw valueError(`NULL value not allowed for column ${colDef.name}`, '23502', {
            schemaName: context?.schemaName ?? colDef.schemaName ?? null,
            tableName: context?.tableName ?? colDef.tableName ?? null,
            columnName: colDef.name
        });
    }

    // Allow NULL for nullable columns
    if (value === null || value === undefined) {
        return null;
    }

    // Integer types with signed range validation and numeric string assignment coercion
    if (columnType === 'INTEGER' || columnType === 'INT') {
        return coerceIntegerAssignment(value, valueType, colDef, 'INTEGER');
    } else if (columnType === 'SMALLINT') {
        return coerceIntegerAssignment(value, valueType, colDef, 'SMALLINT');
    } else if (columnType === 'BIGINT') {
        return coerceIntegerAssignment(value, valueType, colDef, 'BIGINT');
    } else if (columnType === 'BOOLEAN') {
        if (valueType !== 'BOOLEAN' && valueType !== 'NULL') {
            throw valueError(`Cannot store ${valueType} into BOOLEAN column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'DECIMAL' || columnType === 'NUMERIC') {
        let dec;
        if (valueType === 'STRING') {
            const trimmed = value.trim();
            if (trimmed.toLowerCase() === 'nan') {
                dec = new Decimal(NaN);
            } else {
                if (!NUMERIC_STRING_REGEX.test(trimmed)) {
                    throw valueError(`Invalid input syntax for type numeric: "${value}"`, '22P02');
                }
                dec = new Decimal(trimmed);
                if (!dec.isFinite()) {
                    throw valueError(`Value is out of range for ${columnType}`, '22003');
                }
            }
        } else if (isNumeric(value)) {
            if (isDecimal(value)) {
                dec = value;
            } else if (typeof value === 'bigint') {
                dec = new Decimal(value.toString());
            } else if (Number.isNaN(value)) {
                dec = new Decimal(NaN);
            } else if (!Number.isFinite(value)) {
                throw valueError(`Value is out of range for ${columnType}`, '22003');
            } else {
                dec = new Decimal(value);
            }
        } else if (valueType !== 'NULL') {
            throw valueError(`Cannot store ${valueType} into ${columnType} column ${colDef.name}`, '42804');
        }
        const precision = colDef.precision ?? colDef.maxLength ?? null;
        if (precision !== null && precision !== undefined) {
            return enforceNumericPrecisionScale(dec, precision, colDef.scale ?? 0);
        }
        return dec;
    } else if (columnType === 'REAL') {
        let floatVal;
        if (valueType === 'STRING') {
            const trimmed = value.trim();
            if (!NUMERIC_STRING_REGEX.test(trimmed)) {
                throw valueError(`Invalid input syntax for type real: "${value}"`, '22P02');
            }
            floatVal = Math.fround(Number(trimmed));
        } else if (isNumeric(value)) {
            floatVal = toFloat32(value);
        } else {
            throw valueError(`Cannot store ${valueType} into REAL column ${colDef.name}`, '42804');
        }
        if (!Number.isFinite(floatVal)) {
            throw valueError(`Value is out of range for REAL (±3.4e38)`, '22003');
        }
        return floatVal;
    } else if (columnType === 'DOUBLE PRECISION') {
        let floatVal;
        if (valueType === 'STRING') {
            const trimmed = value.trim();
            if (!NUMERIC_STRING_REGEX.test(trimmed)) {
                throw valueError(`Invalid input syntax for type double precision: "${value}"`, '22P02');
            }
            floatVal = Number(trimmed);
        } else if (isNumeric(value)) {
            floatVal = toFloat(value);
        } else {
            throw valueError(`Cannot store ${valueType} into DOUBLE PRECISION column ${colDef.name}`, '42804');
        }
        if (!Number.isFinite(floatVal)) {
            throw valueError(`Value is out of range for DOUBLE PRECISION`, '22003');
        }
        return floatVal;
    } else if (columnType === 'VARCHAR' || columnType === 'CHAR' || columnType === 'TEXT') {
        let strVal = value;
        let effectiveType = valueType;
        if (
            valueType !== 'STRING' &&
            valueType !== 'NULL' &&
            (isInteger(value) || isNumeric(value) || typeof value === 'boolean' || isTemporal(value) ||
                isUuid(value) || isBytea(value) || isJsonOrJsonb(value) || isArrayValue(value))
        ) {
            // PostgreSQL allows assignment coercion from scalar/temporal values into character columns
            strVal = String(value);
            effectiveType = 'STRING';
        }
        if (effectiveType !== 'STRING' && effectiveType !== 'NULL') {
            throw valueError(`Cannot store ${valueType} into ${columnType} column ${colDef.name}`, '42804');
        }

        if (effectiveType === 'STRING') {
            // Check character limits
            const maxLength = colDef.maxLength;
            if (maxLength) {
                if (strVal.length > maxLength) {
                    throw valueError(`Value too long for type ${columnType}(${maxLength})`, '22001');
                }

                // For CHAR, pad with spaces to the exact length
                if (columnType === 'CHAR' && strVal.length < maxLength) {
                    strVal = strVal.padEnd(maxLength, ' ');
                }
            }

            // Enforce MAX_STRING_LENGTH (16MB) byte limit on the final (potentially padded) value
            if (Buffer.byteLength(strVal, 'utf8') > MAX_STRING_LENGTH) {
                throw valueError(`String value exceeds maximum size of 16MB`, '22001');
            }
            return strVal;
        }
    } else if (columnType === 'DATE') {
        if (valueType === 'NULL') {
            return null;
        } else if (isDate(value)) {
            return value;
        } else if (valueType === 'STRING') {
            return parseDate(value);
        } else {
            throw valueError(`Cannot store ${valueType} into DATE column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'TIME') {
        if (valueType === 'NULL') {
            return null;
        } else if (isTime(value)) {
            return value;
        } else if (valueType === 'STRING') {
            return parseTime(value);
        } else {
            throw valueError(`Cannot store ${valueType} into TIME column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'TIMESTAMP') {
        if (valueType === 'NULL') {
            return null;
        } else if (isTimestamp(value)) {
            return value;
        } else if (isTimestampTZ(value)) {
            return timestampTzToTimestamp(value, timeZone);
        } else if (isDate(value)) {
            return new TimestampValue(`${value.value}T00:00:00`);
        } else if (valueType === 'STRING') {
            return parseTimestamp(value);
        } else {
            throw valueError(`Cannot store ${valueType} into TIMESTAMP column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'TIMESTAMPTZ') {
        if (valueType === 'NULL') {
            return null;
        } else if (isTimestampTZ(value)) {
            return value;
        } else if (isTimestamp(value)) {
            return timestampToTimestampTz(value, timeZone);
        } else if (isDate(value)) {
            return timestampToTimestampTz(new TimestampValue(`${value.value}T00:00:00`), timeZone);
        } else if (valueType === 'STRING') {
            return parseTimestampTZ(value, timeZone);
        } else {
            throw valueError(`Cannot store ${valueType} into TIMESTAMPTZ column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'INTERVAL') {
        if (valueType === 'NULL') {
            return null;
        } else if (isInterval(value)) {
            return value;
        } else if (valueType === 'STRING') {
            return parseInterval(value);
        } else {
            throw valueError(`Cannot store ${valueType} into INTERVAL column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'UUID') {
        if (valueType === 'NULL') {
            return null;
        } else if (isUuid(value) || valueType === 'STRING') {
            return parseUuid(value);
        } else {
            throw valueError(`Cannot store ${valueType} into UUID column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'BYTEA') {
        if (valueType === 'NULL') {
            return null;
        } else if (isBytea(value) || Buffer.isBuffer(value) || valueType === 'STRING') {
            return parseBytea(value);
        } else {
            throw valueError(`Cannot store ${valueType} into BYTEA column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'JSON') {
        if (valueType === 'NULL') {
            return null;
        } else if (isJsonOrJsonb(value) || valueType === 'STRING') {
            return parseJson(value);
        } else {
            throw valueError(`Cannot store ${valueType} into JSON column ${colDef.name}`, '42804');
        }
    } else if (columnType === 'JSONB') {
        if (valueType === 'NULL') {
            return null;
        } else if (isJsonOrJsonb(value) || valueType === 'STRING') {
            return parseJsonb(value);
        } else {
            throw valueError(`Cannot store ${valueType} into JSONB column ${colDef.name}`, '42804');
        }
    } else if (Array.isArray(colDef?.enumLabels)) {
        if (valueType === 'NULL') {
            return null;
        }
        if (isEnumValue(value)) {
            if (value.typeName && colDef.dataType && value.typeName.toLowerCase() !== colDef.dataType.toLowerCase()) {
                throw valueError(
                    `column "${colDef.name}" is of type ${colDef.dataType} but expression is of type ${value.typeName}`,
                    '42804'
                );
            }
            const idx = colDef.enumLabels.indexOf(value.label);
            if (idx === -1) {
                throw valueError(`invalid input value for enum ${colDef.dataType}: "${value.label}"`, '22P02');
            }
            return new EnumValue(value.label, idx + 1, colDef.dataType, colDef.enumOid ?? value.typeOid ?? null);
        }
        if (valueType === 'STRING') {
            const idx = colDef.enumLabels.indexOf(value);
            if (idx === -1) {
                throw valueError(`invalid input value for enum ${colDef.dataType}: "${value}"`, '22P02');
            }
            return new EnumValue(value, idx + 1, colDef.dataType, colDef.enumOid ?? null);
        }
        throw valueError(`column "${colDef.name}" is of type ${colDef.dataType} but expression is of type ${valueType}`, '42804');
    } else if (isArrayTypeName(columnType)) {
        if (valueType === 'NULL') {
            return null;
        }
        const elemType = getArrayBaseType(columnType);
        const elemColDef = {
            name: colDef.name,
            dataType: elemType,
            notNull: false,
            maxLength: colDef.maxLength ?? null,
            precision: colDef.precision ?? null,
            scale: colDef.scale ?? null,
            ...(Array.isArray(colDef.enumLabels) ? { enumLabels: colDef.enumLabels, enumOid: colDef.enumOid ?? null } : {})
        };
        if (isArrayValue(value)) {
            const coerced = value.elements.map(elem =>
                (elem === null || elem === undefined) ? null : validateAndCastValue(elem, elemColDef, session)
            );
            return new ArrayValue(coerced, elemType);
        }
        if (valueType === 'STRING') {
            return parseArrayLiteral(value, elemType, {
                maxLength: colDef.maxLength ?? null,
                precision: colDef.precision ?? null,
                scale: colDef.scale ?? null,
                ...(Array.isArray(colDef.enumLabels) ? { enumLabels: colDef.enumLabels, enumOid: colDef.enumOid ?? null } : {})
            }, session);
        }
        throw valueError(`Cannot store ${valueType} into ${columnType} column ${colDef.name}`, '42804');
    }

    return value;
}

// ============================================================================
// Primary Key Encoding
// ============================================================================

// Security: Maximum primary key length (255 bytes like PostgreSQL's practical limit)
export const MAX_PK_LENGTH = 255;

// ASCII ordering invariant for composite primary key components:
// '\x00' (0) < '\x01' (1) < '-' (45) < '.' (46) < '/' (47) < '0'-'9' (48-57) < ':' (58) < 'a'-'z' (97-122) < '~' (126).
// Separating components with '-' ensures shorter variable-length encodings (e.g. 'a' vs 'a0') sort first
// and [prefix + '-', prefix + '.') isolates an exact composite prefix without matching longer prefixes.
export const COMPOSITE_PK_SEP = '-';
export const COMPOSITE_PK_SEP_NEXT = '.';

const PK_DECIMAL_EXP_BIAS = 500000;
const PK_DECIMAL_EXP_MAX = 999999;

/**
 * Encodes a primary key value for safe, order-preserving storage keys.
 *
 * Type-specific encoding for storage efficiency:
 *   - SMALLINT: 'h' + 2-byte big-endian (sign-flipped)
 *   - INTEGER/INT: 'l' + 4-byte big-endian (sign-flipped)
 *   - BIGINT: 'q' + 8-byte big-endian (sign-flipped)
 *   - TEXT/VARCHAR/CHAR: 's' + hex-encoded UTF-8
 *
 * Uses big-endian with sign flip for correct byte-wise ordering of signed integers.
 * This is the production-grade approach used by CockroachDB and FoundationDB.
 *
 * @param {*} value - The PK value (string, number, or BigInt)
 * @param {string} dataType - The column data type from schema
 * @returns {string} - Safe, order-preserving encoded key component
 * @throws {Error} - If PK exceeds length limit
 */
export function encodePrimaryKey(value, dataType, enumLabels = null) {
    return encodeCompositePKComponent(value, dataType, enumLabels);
}

/**
 * Encodes a single- or multi-column primary key tuple into a safe, order-preserving key component.
 * Delegates single-column keys directly to `encodePrimaryKey` for 100% on-disk format compatibility.
 *
 * @param {Array<*>} values - Primary key values in declared PK column order
 * @param {Array<{ dataType: string }>} colDefs - Matching column descriptors in declared PK column order
 * @returns {string} Safe, order-preserving encoded primary key
 */
export function encodeCompositePrimaryKey(values, colDefs) {
    if (!Array.isArray(colDefs) || colDefs.length === 0) {
        throw new Error('Primary key column definitions must be a non-empty array');
    }
    if (!Array.isArray(values) || values.length !== colDefs.length) {
        throw new Error(`Primary key value count (${values?.length ?? 0}) does not match column count (${colDefs.length})`);
    }
    if (colDefs.length === 1) {
        return encodePrimaryKey(values[0], colDefs[0].dataType, colDefs[0].enumLabels ?? null);
    }
    const parts = new Array(colDefs.length);
    for (let i = 0; i < colDefs.length; i++) {
        parts[i] = encodeCompositePKComponent(values[i], colDefs[i].dataType, colDefs[i].enumLabels ?? null);
    }
    return parts.join(COMPOSITE_PK_SEP);
}

/**
 * Encodes a leading prefix of 1..totalPkCols primary key values for composite prefix and range scans.
 * Delegates to `encodePrimaryKey` when `totalPkCols === 1` so single-column scan bounds match stored keys.
 *
 * @param {Array<*>} values - Leading primary key values (length 1..totalPkCols)
 * @param {Array<{ dataType: string }>} colDefs - Column descriptors for the leading columns
 * @param {number} [totalPkCols=colDefs.length] - Total number of columns in the primary key
 * @returns {string} Encoded primary key prefix
 */
export function encodeCompositePrimaryKeyPrefix(values, colDefs, totalPkCols = colDefs.length) {
    if (!Array.isArray(values) || values.length === 0 || values.length > totalPkCols) {
        throw new Error(`Invalid primary key prefix length (${values?.length ?? 0}) for ${totalPkCols}-column key`);
    }
    if (totalPkCols === 1) {
        return encodePrimaryKey(values[0], colDefs[0].dataType, colDefs[0].enumLabels ?? null);
    }
    const parts = new Array(values.length);
    for (let i = 0; i < values.length; i++) {
        parts[i] = encodeCompositePKComponent(values[i], colDefs[i].dataType, colDefs[i].enumLabels ?? null);
    }
    return parts.join(COMPOSITE_PK_SEP);
}

/**
 * Encodes a single composite primary key component into an order-preserving string whose characters
 * are strictly above `COMPOSITE_PK_SEP_NEXT` ('.') and below '~', free of '-' / '.' / '$'.
 * @param {*} value - Runtime or storage component value
 * @param {string} dataType - SQL data type of the component column
 * @returns {string}
 */
function encodeCompositePKComponent(value, dataType, enumLabels = null) {
    const val = fromStorageValue(value);
    if (isEnumValue(val)) {
        return encodeIntPK(val.sortOrder);
    }
    if (Array.isArray(enumLabels)) {
        const idx = enumLabels.indexOf(String(val));
        if (idx === -1) {
            throw valueError(`invalid input value for enum ${dataType}: "${val}"`, '22P02');
        }
        return encodeIntPK(idx + 1);
    }
    const normalizedType = (dataType || 'TEXT').toUpperCase();

    switch (normalizedType) {
        case 'SMALLINT':
            return encodeSmallIntPK(val);
        case 'INTEGER':
        case 'INT':
            return encodeIntPK(val);
        case 'BIGINT':
            return encodeBigIntPK(val);
        case 'NUMERIC':
        case 'DECIMAL':
            return encodeDecimalPK(val);
        case 'REAL':
        case 'FLOAT4':
            return encodeRealPK(val);
        case 'DOUBLE PRECISION':
        case 'DOUBLE':
        case 'FLOAT':
        case 'FLOAT8':
            return encodeDoublePK(val);
        case 'BOOLEAN':
        case 'BOOL':
            return 'b' + (val ? '1' : '0');
        case 'DATE':
        case 'TIME':
        case 'TIMESTAMP':
        case 'TIMESTAMPTZ':
            return encodeTemporalPK(val, normalizedType);
        case 'UUID': {
            const u = parseUuid(val);
            return 'u' + u.value.replace(/-/g, '');
        }
        case 'BYTEA': {
            const b = parseBytea(val);
            const hex = b.buffer.toString('hex');
            if (b.buffer.length > MAX_PK_LENGTH) {
                throw new Error(`Primary key value exceeds maximum length of ${MAX_PK_LENGTH} bytes`);
            }
            return 'x' + hex;
        }
        case 'JSON':
        case 'JSONB': {
            const jb = normalizedType === 'JSONB' ? parseJsonb(val) : new JsonbValue(parseJson(val).parsed);
            const bytes = Buffer.from(jb.value, 'utf8');
            if (bytes.length > MAX_PK_LENGTH) {
                throw new Error(`Primary key value exceeds maximum length of ${MAX_PK_LENGTH} bytes`);
            }
            return 'j' + bytes.toString('hex');
        }
        default: {
            if (isArrayTypeName(normalizedType)) {
                const elemType = getArrayBaseType(normalizedType);
                const arrVal = isArrayValue(val) ? val : parseArrayLiteral(String(val), elemType);
                const canon = serializeKeyValue(arrVal);
                const bytes = Buffer.from(canon, 'utf8');
                if (bytes.length > MAX_PK_LENGTH) {
                    throw new Error(`Primary key value exceeds maximum length of ${MAX_PK_LENGTH} bytes`);
                }
                return 'a' + bytes.toString('hex');
            }
            return encodeStringPK(val);
        }
    }
}

/** SMALLINT: 2-byte big-endian with sign flip. Prefix 'h' (half-word). */
function encodeSmallIntPK(value) {
    const buf = Buffer.alloc(2);
    const unsigned = (Number(value) & 0xFFFF) ^ 0x8000;
    buf.writeUInt16BE(unsigned);
    return 'h' + buf.toString('hex');
}

/** INTEGER: 4-byte big-endian with sign flip. Prefix 'l' (long). */
function encodeIntPK(value) {
    const buf = Buffer.alloc(4);
    const unsigned = (Number(value) >>> 0) ^ 0x80000000;
    buf.writeUInt32BE(unsigned >>> 0);
    return 'l' + buf.toString('hex');
}

/** BIGINT: 8-byte big-endian with sign flip. Prefix 'q' (quad-word). */
function encodeBigIntPK(value) {
    const buf = Buffer.alloc(8);
    const bigVal = typeof value === 'bigint' ? value : BigInt(value);
    const unsigned = BigInt.asUintN(64, bigVal) ^ 0x8000000000000000n;
    buf.writeBigUInt64BE(unsigned);
    return 'q' + buf.toString('hex');
}

/** NUMERIC/DECIMAL: canonical order-preserving representation using only 'm', '0'-'9', '/', ':'. */
function encodeDecimalPK(value) {
    const raw = typeof value === 'bigint' ? value.toString() : value;
    const dec = isDecimal(raw) ? raw : new Decimal(raw);
    if (!dec.isFinite()) {
        throw new Error(`Cannot encode non-finite NUMERIC primary key value: ${value}`);
    }
    if (dec.isZero()) {
        return 'm1';
    }

    const exp = dec.e;
    const biased = exp + PK_DECIMAL_EXP_BIAS;
    if (biased < 0 || biased > PK_DECIMAL_EXP_MAX) {
        throw new Error(`NUMERIC primary key exponent out of range: ${exp}`);
    }

    const [mantissaPart] = dec.abs().toExponential().split('e');
    const digits = mantissaPart.replace('.', '').replace(/0+$/, '');

    if (dec.isNeg()) {
        const invExp = String(PK_DECIMAL_EXP_MAX - biased).padStart(6, '0');
        let compDigits = '';
        for (let i = 0; i < digits.length; i++) {
            compDigits += String(9 - (digits.charCodeAt(i) - 48));
        }
        // ':' (58) > '9' (57) ensures shorter negative mantissas sort greater (-1.2 > -1.23)
        return `m0${invExp}${compDigits}:`;
    }

    const expStr = String(biased).padStart(6, '0');
    // '/' (47) > '.' (46) and < '0' (48) ensures shorter positive mantissas sort smaller (1.2 < 1.23)
    return `m2${expStr}${digits}/`;
}

/** REAL: 4-byte IEEE-754 big-endian order-preserving hex with 'f' prefix. */
function encodeRealPK(value) {
    const buf = Buffer.alloc(4);
    let num = Math.fround(Number(value));
    if (Object.is(num, -0) || num === 0) num = 0;
    buf.writeFloatBE(num);
    let bits = buf.readUInt32BE();
    bits = (bits & 0x80000000) ? (~bits >>> 0) : ((bits ^ 0x80000000) >>> 0);
    buf.writeUInt32BE(bits);
    return 'f' + buf.toString('hex');
}

/** DOUBLE PRECISION: 8-byte IEEE-754 big-endian order-preserving hex with 'd' prefix. */
function encodeDoublePK(value) {
    const buf = Buffer.alloc(8);
    let num = Number(value);
    if (Object.is(num, -0) || num === 0) num = 0;
    buf.writeDoubleBE(num);
    let bits = buf.readBigUInt64BE();
    bits = (bits & 0x8000000000000000n)
        ? (~bits & 0xFFFFFFFFFFFFFFFFn)
        : (bits ^ 0x8000000000000000n);
    buf.writeBigUInt64BE(bits);
    return 'd' + buf.toString('hex');
}

/**
 * Normalizes a temporal value (`DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`) to a canonical
 * fixed-precision ISO 8601 string for byte-order-preserving PK and secondary-index encoding.
 * Ensures equivalent values with and without `.000000` fractional seconds encode identically.
 * @param {*} value - Runtime temporal wrapper or string representation
 * @param {string} dataType - Target column SQL type
 * @returns {string} Canonical string ready for UTF-8 hex key encoding
 */
export function encodeTemporalKeyString(value, dataType) {
    const normalizedType = (dataType || 'TEXT').toUpperCase();
    let str;
    if (typeof value === 'string') {
        try {
            if (normalizedType === 'DATE') str = parseDate(value).toString();
            else if (normalizedType === 'TIME') str = parseTime(value).toString();
            else if (normalizedType === 'TIMESTAMP') str = parseTimestamp(value).toString();
            else str = parseTimestampTZ(value).toString();
        } catch {
            str = value;
        }
    } else {
        str = String(value);
    }

    if (normalizedType === 'TIMESTAMP' || normalizedType === 'TIMESTAMPTZ') {
        const stripped = str.endsWith('Z') ? str.slice(0, -1) : str;
        const dotIdx = stripped.indexOf('.');
        if (dotIdx === -1) {
            return `${stripped}.000000`;
        }
        const frac = stripped.slice(dotIdx + 1).slice(0, 6).padEnd(6, '0');
        return `${stripped.slice(0, dotIdx)}.${frac}`;
    }
    if (normalizedType === 'TIME' && !str.includes('.')) {
        return `${str}.000000`;
    }
    return str;
}

/** Temporal types: canonical ISO 8601 UTF-8 hex with 't' prefix. */
function encodeTemporalPK(value, normalizedType) {
    const str = encodeTemporalKeyString(value, normalizedType);
    const bytes = Buffer.from(str, 'utf8');
    if (bytes.length > MAX_PK_LENGTH) {
        throw new Error(`Primary key value exceeds maximum length of ${MAX_PK_LENGTH} bytes`);
    }
    return 't' + bytes.toString('hex');
}

/** String: hex-encoded UTF-8 with 's' prefix. */
function encodeStringPK(value) {
    const bytes = Buffer.from(String(value), 'utf8');
    if (bytes.length > MAX_PK_LENGTH) {
        throw new Error(`Primary key value exceeds maximum length of ${MAX_PK_LENGTH} bytes`);
    }
    return 's' + bytes.toString('hex');
}

/**
 * Compares two pre-evaluated sort-key arrays according to `sortExpressions` (`ASC`/`DESC`
 * and `NULLS FIRST`/`NULLS LAST`, defaulting to PostgreSQL's `ASC -> LAST`, `DESC -> FIRST`).
 *
 * @param {Array<*>} keysA - First sort key tuple
 * @param {Array<*>} keysB - Second sort key tuple
 * @param {Array<Object>} sortExpressions - Sort descriptors with `order`/`direction` and `nullsOrder`
 * @returns {number} Negative, zero, or positive comparison result
 */
export function compareSortKeys(keysA, keysB, sortExpressions) {
    for (let i = 0; i < sortExpressions.length; i++) {
        const valA = keysA[i];
        const valB = keysB[i];
        const aNull = valA === null || valA === undefined;
        const bNull = valB === null || valB === undefined;
        const desc = sortExpressions[i].order === 'DESC' || sortExpressions[i].direction === 'DESC';
        if (aNull || bNull) {
            if (aNull && bNull) continue;
            const nullsFirst = sortExpressions[i].nullsOrder
                ? sortExpressions[i].nullsOrder === 'FIRST'
                : desc;
            if (aNull) return nullsFirst ? -1 : 1;
            return nullsFirst ? 1 : -1;
        }
        const cmp = compareValues(valA, valB);
        if (cmp !== 0) {
            return desc ? -cmp : cmp;
        }
    }
    return 0;
}
