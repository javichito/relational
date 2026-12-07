import ValidationError from './errors/ValidationError.js';
import {
    Decimal,
    isDecimal,
    toFloat32,
    parseDate,
    parseTime,
    parseTimestamp,
    parseTimestampTZ,
    parseInterval,
    parseUuid,
    parseBytea,
    parseJson,
    parseJsonb,
    parseArrayLiteral,
    isArrayTypeName,
    getArrayBaseType,
    getSessionTimeZone,
    EnumValue,
    isEnumValue
} from './ValueUtils.js';

const INTEGER_REGEX = /^[+-]?\d+$/;
const NUMERIC_REGEX = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/;

const MIN_SMALLINT = -32768;
const MAX_SMALLINT = 32767;
const MIN_INTEGER = -2147483648;
const MAX_INTEGER = 2147483647;
const MIN_BIGINT = -9223372036854775808n;
const MAX_BIGINT = 9223372036854775807n;

/**
 * Checks whether a parameter slot carries wire metadata (`{ value, oid, format, dataType }`)
 * rather than a bare JavaScript value passed by an in-process caller.
 * @param {*} raw - Parameter entry from the params array
 * @returns {boolean}
 */
export function isParameterDescriptor(raw) {
    return (
        raw !== null &&
        typeof raw === 'object' &&
        Object.prototype.hasOwnProperty.call(raw, 'value') &&
        ('format' in raw || 'oid' in raw || 'dataType' in raw)
    );
}

/**
 * Coerces a UTF-8 text-format wire parameter string into the runtime value required
 * by `targetType`. Text and unconstrained types are returned verbatim so strings such
 * as leading-zero codes (`'00123'`) or literal `$2` payloads are never mangled.
 * @param {string} str - UTF-8 text parameter value from Bind
 * @param {string|null|undefined} targetType - Expected SQL type name (from client OID or Binder)
 * @param {Object|null} [session=null] - Active session for timezone-sensitive TIMESTAMPTZ parsing
 * @returns {*} Coerced runtime value
 */
export function coerceTextParameter(str, targetType, session = null) {
    if (!targetType) {
        return str;
    }

    const type = targetType.toUpperCase();
    switch (type) {
        case 'UNKNOWN':
        case 'ANY':
        case 'NULL':
        case 'TEXT':
        case 'STRING':
        case 'VARCHAR':
        case 'CHARACTER VARYING':
        case 'CHAR':
        case 'CHARACTER':
        case 'BPCHAR':
            return str;

        case 'SMALLINT': {
            const trimmed = str.trim();
            if (!INTEGER_REGEX.test(trimmed)) {
                throw new ValidationError(`Invalid input syntax for type smallint: "${str}"`, '22P02');
            }
            const bigVal = BigInt(trimmed);
            if (bigVal < BigInt(MIN_SMALLINT) || bigVal > BigInt(MAX_SMALLINT)) {
                throw new ValidationError(`Value ${trimmed} is out of range for SMALLINT (${MIN_SMALLINT} to ${MAX_SMALLINT})`, '22003');
            }
            return Number(bigVal);
        }

        case 'INTEGER':
        case 'INT': {
            const trimmed = str.trim();
            if (!INTEGER_REGEX.test(trimmed)) {
                throw new ValidationError(`Invalid input syntax for type integer: "${str}"`, '22P02');
            }
            const bigVal = BigInt(trimmed);
            if (bigVal < BigInt(MIN_INTEGER) || bigVal > BigInt(MAX_INTEGER)) {
                throw new ValidationError(`Value ${trimmed} is out of range for INTEGER (${MIN_INTEGER} to ${MAX_INTEGER})`, '22003');
            }
            return Number(bigVal);
        }

        case 'BIGINT': {
            const trimmed = str.trim();
            if (!INTEGER_REGEX.test(trimmed)) {
                throw new ValidationError(`Invalid input syntax for type bigint: "${str}"`, '22P02');
            }
            const bigVal = BigInt(trimmed);
            if (bigVal < MIN_BIGINT || bigVal > MAX_BIGINT) {
                throw new ValidationError(`Value ${trimmed} is out of range for BIGINT`, '22003');
            }
            return bigVal;
        }

        case 'NUMERIC':
        case 'DECIMAL': {
            const trimmed = str.trim();
            if (!NUMERIC_REGEX.test(trimmed)) {
                throw new ValidationError(`Invalid input syntax for type numeric: "${str}"`, '22P02');
            }
            return new Decimal(trimmed);
        }

        case 'REAL':
        case 'FLOAT4': {
            const trimmed = str.trim();
            if (!NUMERIC_REGEX.test(trimmed)) {
                throw new ValidationError(`Invalid input syntax for type real: "${str}"`, '22P02');
            }
            const floatVal = toFloat32(Number(trimmed));
            if (!Number.isFinite(floatVal)) {
                throw new ValidationError(`Value ${trimmed} is out of range for REAL`, '22003');
            }
            return floatVal;
        }

        case 'DOUBLE PRECISION':
        case 'FLOAT':
        case 'FLOAT8':
        case 'DOUBLE': {
            const trimmed = str.trim();
            if (!NUMERIC_REGEX.test(trimmed)) {
                throw new ValidationError(`Invalid input syntax for type double precision: "${str}"`, '22P02');
            }
            const num = Number(trimmed);
            if (!Number.isFinite(num)) {
                throw new ValidationError(`Value ${trimmed} is out of range for DOUBLE PRECISION`, '22003');
            }
            return num;
        }

        case 'BOOLEAN': {
            const lower = str.trim().toLowerCase();
            if (['true', 't', '1', 'yes', 'y', 'on'].includes(lower)) {
                return true;
            }
            if (['false', 'f', '0', 'no', 'n', 'off'].includes(lower)) {
                return false;
            }
            throw new ValidationError(`Invalid input syntax for type boolean: "${str}"`, '22P02');
        }

        case 'DATE':
            try {
                return parseDate(str.trim());
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22007');
            }

        case 'TIME':
            try {
                return parseTime(str.trim());
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22007');
            }

        case 'TIMESTAMP':
            try {
                return parseTimestamp(str.trim());
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22007');
            }

        case 'TIMESTAMPTZ':
            try {
                return parseTimestampTZ(str.trim(), getSessionTimeZone(session));
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22007');
            }

        case 'INTERVAL':
            try {
                return parseInterval(str.trim());
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22007');
            }

        case 'UUID':
            try {
                return parseUuid(str);
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22P02');
            }

        case 'BYTEA':
            try {
                return parseBytea(str);
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22P02');
            }

        case 'JSON':
            try {
                return parseJson(str);
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22P02');
            }

        case 'JSONB':
            try {
                return parseJsonb(str);
            } catch (err) {
                throw new ValidationError(err.message, err.sqlState || '22P02');
            }

        default:
            if (isArrayTypeName(type)) {
                try {
                    return parseArrayLiteral(str, getArrayBaseType(type), {}, session);
                } catch (err) {
                    throw new ValidationError(err.message, err.sqlState || '22P02');
                }
            }
            return str;
    }
}

/**
 * Resolves a `PARAMETER` or `BoundParameter` AST node against the bound parameter list
 * for the current query execution, coercing text parameters according to the bound type.
 * @param {{ index: number, dataType?: string }} paramNode - Parameter AST node
 * @param {Array<*>|null|undefined} params - Bound parameter values or descriptors (0-indexed for $1..$N)
 * @param {Object|null} [session=null] - Active session for timezone-sensitive text parameter coercion
 * @returns {*} Typed runtime value or null
 */
export function resolveParameterValue(paramNode, params, session = null) {
    const idx = paramNode?.index;
    if (!Number.isInteger(idx) || idx < 1) {
        throw new ValidationError(`There is no parameter $${idx}`, '42P02');
    }
    if (!Array.isArray(params) || idx > params.length) {
        throw new ValidationError(`Parameter $${idx} was not supplied`, '08P01');
    }

    const raw = params[idx - 1];
    if (isParameterDescriptor(raw)) {
        const { value, format = 0, dataType: paramDataType = null } = raw;
        if (value === null || value === undefined) {
            return null;
        }
        if (format === 1) {
            return value;
        }
        const targetType = paramDataType || (paramNode.dataType && paramNode.dataType !== 'UNKNOWN' ? paramNode.dataType : null);
        if (typeof value === 'string' && Array.isArray(paramNode.enumLabels)) {
            const idx = paramNode.enumLabels.indexOf(value);
            if (idx === -1) {
                throw new ValidationError(`invalid input value for enum ${targetType}: "${value}"`, '22P02');
            }
            return new EnumValue(value, idx + 1, targetType, paramNode.enumOid ?? null);
        }
        return typeof value === 'string' ? coerceTextParameter(value, targetType, session) : value;
    }

    if (raw === null || raw === undefined) {
        return null;
    }
    if (typeof raw === 'string') {
        const targetType = paramNode.dataType && paramNode.dataType !== 'UNKNOWN' ? paramNode.dataType : null;
        if (Array.isArray(paramNode.enumLabels)) {
            const idx = paramNode.enumLabels.indexOf(raw);
            if (idx === -1) {
                throw new ValidationError(`invalid input value for enum ${targetType}: "${raw}"`, '22P02');
            }
            return new EnumValue(raw, idx + 1, targetType, paramNode.enumOid ?? null);
        }
        return coerceTextParameter(raw, targetType, session);
    }
    if (isEnumValue(raw)) return raw;
    return raw;
}

/**
 * Validates and converts an evaluated LIMIT or OFFSET runtime value to a non-negative integer.
 * @param {*} val - Evaluated LIMIT or OFFSET expression result
 * @param {'LIMIT'|'OFFSET'} clause - Clause name for error diagnostics and SQLSTATE
 * @returns {number|null} Non-negative integer (or null for unlimited LIMIT)
 */
export function coerceLimitOffsetValue(val, clause) {
    if (val === null || val === undefined) {
        return clause === 'OFFSET' ? 0 : null;
    }

    let num;
    if (isDecimal(val)) {
        if (!val.isInteger()) {
            throw new ValidationError(`${clause} must be an integer`, '42804');
        }
        num = val.toNumber();
    } else if (typeof val === 'bigint') {
        num = Number(val);
    } else if (typeof val === 'number') {
        if (!Number.isInteger(val)) {
            throw new ValidationError(`${clause} must be an integer`, '42804');
        }
        num = val;
    } else {
        throw new ValidationError(`${clause} must be an integer`, '42804');
    }

    if (num < 0) {
        throw new ValidationError(`${clause} must not be negative`, clause === 'LIMIT' ? '2201W' : '2201X');
    }
    return num;
}
