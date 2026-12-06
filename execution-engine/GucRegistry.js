import ValidationError from './errors/ValidationError.js';
import { RELATIONAL_VERSION } from '../utils/version.js';

const VALID_CLIENT_ENCODINGS = new Set([
    'UTF8', 'SQL_ASCII',
    'LATIN1', 'LATIN2', 'LATIN3', 'LATIN4', 'LATIN5', 'LATIN6', 'LATIN7', 'LATIN8', 'LATIN9', 'LATIN10',
    'WIN1250', 'WIN1251', 'WIN1252', 'WIN1253', 'WIN1254', 'WIN1255', 'WIN1256', 'WIN1257', 'WIN1258',
    'ISO_8859_5', 'ISO_8859_6', 'ISO_8859_7', 'ISO_8859_8',
    'EUC_JP', 'EUC_CN', 'EUC_KR', 'EUC_TW'
]);

const ISOLATION_LEVELS = new Set([
    'read uncommitted',
    'read committed',
    'repeatable read',
    'serializable'
]);

const SYNCHRONOUS_COMMIT_LEVELS = new Set([
    'off',
    'local',
    'remote_write',
    'on',
    'remote_apply'
]);

const INTERVAL_STYLES = new Set([
    'postgres',
    'postgres_verbose',
    'sql_standard',
    'iso_8601'
]);

const DATESTYLE_FORMATS = new Map([
    ['ISO', 'ISO'],
    ['SQL', 'SQL'],
    ['POSTGRES', 'Postgres'],
    ['GERMAN', 'German']
]);

const DATESTYLE_ORDERS = new Set(['MDY', 'DMY', 'YMD']);

/**
 * Validates and normalizes a PostgreSQL boolean GUC value.
 * @param {string|boolean|number} raw - Input value
 * @param {string} paramName - Parameter name for error messages
 * @returns {string} 'on' or 'off'
 */
function validateBoolean(raw, paramName) {
    if (typeof raw === 'boolean') {
        return raw ? 'on' : 'off';
    }
    const str = String(raw).trim().toLowerCase();
    if (str === 'on' || str === 'true' || str === 'yes' || str === '1') {
        return 'on';
    }
    if (str === 'off' || str === 'false' || str === 'no' || str === '0') {
        return 'off';
    }
    throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
}

export const DEFAULT_WORK_MEM_BYTES = 4 * 1024 * 1024;

const WORK_MEM_UNIT_MULTIPLIERS = Object.freeze({
    b: 1,
    kb: 1024,
    mb: 1024 * 1024,
    gb: 1024 * 1024 * 1024,
    tb: 1024 * 1024 * 1024 * 1024
});

/**
 * Parses a `work_mem` GUC value into positive integer bytes.
 * Accepts numeric byte counts, plain integer strings (bytes), or unit-suffixed
 * strings (`B`, `kB`, `MB`, `GB`, `TB`, case-insensitive).
 * Falls back to 4 MB when unset or unparseable.
 * @param {string|number|null|undefined} raw - Raw GUC or configuration value
 * @returns {number} Work memory budget in bytes
 */
export function parseWorkMemBytes(raw) {
    if (raw === null || raw === undefined) {
        return DEFAULT_WORK_MEM_BYTES;
    }
    if (typeof raw === 'number') {
        return Number.isFinite(raw) && raw > 0 ? Math.floor(raw) : DEFAULT_WORK_MEM_BYTES;
    }
    const str = String(raw).trim().toLowerCase();
    if (!str) {
        return DEFAULT_WORK_MEM_BYTES;
    }
    const match = str.match(/^(\d+)\s*(b|kb|mb|gb|tb)?$/);
    if (!match) {
        return DEFAULT_WORK_MEM_BYTES;
    }
    const value = Number(match[1]);
    const unit = match[2] || 'b';
    const bytes = value * WORK_MEM_UNIT_MULTIPLIERS[unit];
    return Number.isSafeInteger(bytes) && bytes > 0 ? bytes : DEFAULT_WORK_MEM_BYTES;
}

/**
 * Validates and normalizes a positive memory-size GUC value (such as `work_mem`).
 * Supports plain integers (bytes) or values with units: B, kB, MB, GB, TB.
 * @param {string|number} raw - Input value
 * @param {string} paramName - Parameter name for error messages
 * @returns {string} Canonical unit-formatted memory size string
 */
function validateWorkMem(raw, paramName) {
    const str = String(raw).trim().toLowerCase();
    const match = str.match(/^(\d+)\s*(b|kb|mb|gb|tb)?$/);
    if (!match) {
        throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
    }
    const num = Number(match[1]);
    const unit = match[2] || 'b';
    const bytes = num * WORK_MEM_UNIT_MULTIPLIERS[unit];
    if (!Number.isSafeInteger(bytes) || bytes <= 0) {
        throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
    }
    if (bytes % WORK_MEM_UNIT_MULTIPLIERS.gb === 0) {
        return `${bytes / WORK_MEM_UNIT_MULTIPLIERS.gb}GB`;
    }
    if (bytes % WORK_MEM_UNIT_MULTIPLIERS.mb === 0) {
        return `${bytes / WORK_MEM_UNIT_MULTIPLIERS.mb}MB`;
    }
    if (bytes % WORK_MEM_UNIT_MULTIPLIERS.kb === 0) {
        return `${bytes / WORK_MEM_UNIT_MULTIPLIERS.kb}kB`;
    }
    return `${bytes}B`;
}

/**
 * Parses a `temp_file_limit` GUC value into bytes, or `-1` when unlimited.
 * Bare integers follow PostgreSQL semantics (kilobytes); unit-suffixed strings
 * (`B`, `kB`, `MB`, `GB`, `TB`, case-insensitive) convert according to their unit.
 * @param {string|number|null|undefined} raw - Raw GUC or configuration value
 * @returns {number} Maximum temp file bytes (`>= 0`), or `-1` for unlimited
 */
export function parseTempFileLimitBytes(raw) {
    if (raw === null || raw === undefined) {
        return -1;
    }
    if (typeof raw === 'number') {
        if (!Number.isFinite(raw) || raw < 0) {
            return -1;
        }
        return Math.floor(raw) * 1024;
    }
    const str = String(raw).trim().toLowerCase();
    if (!str || str === '-1') {
        return -1;
    }
    const match = str.match(/^(\d+)\s*(b|kb|mb|gb|tb)?$/);
    if (!match) {
        return -1;
    }
    const value = Number(match[1]);
    const unit = match[2] || 'kb';
    const bytes = value * WORK_MEM_UNIT_MULTIPLIERS[unit];
    return Number.isSafeInteger(bytes) && bytes >= 0 ? bytes : -1;
}

/**
 * Validates and normalizes `temp_file_limit` (`-1` = unlimited, `0` = no temp files,
 * bare positive integers in kB, or unit-suffixed strings `B`/`kB`/`MB`/`GB`/`TB`).
 * @param {string|number} raw - Input value
 * @param {string} paramName - Parameter name for error messages
 * @returns {string} Canonical normalized GUC string
 */
function validateTempFileLimit(raw, paramName) {
    const str = String(raw).trim().toLowerCase();
    if (str === '-1') {
        return '-1';
    }
    const match = str.match(/^(\d+)\s*(b|kb|mb|gb|tb)?$/);
    if (!match) {
        throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
    }
    const num = Number(match[1]);
    const unit = match[2] || 'kb';
    const bytes = num * WORK_MEM_UNIT_MULTIPLIERS[unit];
    if (!Number.isSafeInteger(bytes) || bytes < 0) {
        throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
    }
    if (bytes === 0) {
        return '0';
    }
    if (bytes % WORK_MEM_UNIT_MULTIPLIERS.gb === 0) {
        return `${bytes / WORK_MEM_UNIT_MULTIPLIERS.gb}GB`;
    }
    if (bytes % WORK_MEM_UNIT_MULTIPLIERS.mb === 0) {
        return `${bytes / WORK_MEM_UNIT_MULTIPLIERS.mb}MB`;
    }
    if (bytes % WORK_MEM_UNIT_MULTIPLIERS.kb === 0) {
        return `${bytes / WORK_MEM_UNIT_MULTIPLIERS.kb}kB`;
    }
    return `${bytes}B`;
}

/**
 * Validates and normalizes a non-negative millisecond timeout GUC value.
 * Supports plain integers (ms) or values with units: ms, s, min, h, d.
 * @param {string|number} raw - Input value
 * @param {string} paramName - Parameter name for error messages
 * @returns {string} Non-negative integer milliseconds as string
 */
function validateTimeoutMs(raw, paramName) {
    const str = String(raw).trim().toLowerCase();
    const match = str.match(/^(\d+)\s*(ms|s|min|h|d)?$/);
    if (!match) {
        throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
    }
    const num = Number(match[1]);
    const unit = match[2] || 'ms';
    const multipliers = {
        ms: 1,
        s: 1000,
        min: 60 * 1000,
        h: 60 * 60 * 1000,
        d: 24 * 60 * 60 * 1000
    };
    const ms = num * multipliers[unit];
    if (!Number.isSafeInteger(ms) || ms < 0 || ms > 2147483647) {
        throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
    }
    return String(ms);
}

/**
 * Validates and normalizes `log_min_duration_statement` (`-1` disables, `0` logs all, positive logs slow).
 * Supports `-1`, non-negative integer milliseconds, or unit-suffixed strings (`ms`, `s`, `min`, `h`, `d`).
 * @param {string|number} raw - Input value
 * @param {string} paramName - Parameter name for error messages
 * @returns {string} Canonical `-1` or integer milliseconds string
 */
function validateLogMinDuration(raw, paramName) {
    const str = String(raw).trim().toLowerCase();
    if (str === '-1') {
        return '-1';
    }
    return validateTimeoutMs(str, paramName);
}

/**
 * Parses a `log_min_duration_statement` setting into `-1` (disabled) or non-negative integer ms.
 * @param {string|number|null|undefined} raw - Raw GUC value
 * @returns {number}
 */
export function parseLogMinDurationMs(raw) {
    if (raw === null || raw === undefined) {
        return -1;
    }
    const str = String(raw).trim();
    if (!str || str === '-1') {
        return -1;
    }
    const parsed = Number(str);
    return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : -1;
}

/**
 * Validates and normalizes an enum GUC value.
 * @param {string} raw - Input value
 * @param {Set<string>} allowed - Allowed lowercase values
 * @param {string} paramName - Parameter name for error messages
 * @returns {string} Normalized lowercase value
 */
function validateEnum(raw, allowed, paramName) {
    const normalized = String(raw).trim().toLowerCase().replace(/\s+/g, ' ');
    if (!allowed.has(normalized)) {
        throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
    }
    return normalized;
}

const CLIENT_MIN_MESSAGES_LEVELS = new Set([
    'debug5', 'debug4', 'debug3', 'debug2', 'debug1', 'log', 'notice', 'warning', 'error'
]);

/**
 * Validates and normalizes an integer GUC within an inclusive [min, max] range.
 * @param {string|number} raw - Input value
 * @param {number} min - Minimum allowed integer value
 * @param {number} max - Maximum allowed integer value
 * @param {string} paramName - Parameter name for error reporting
 * @returns {string} Canonical integer string
 */
function validateIntRange(raw, min, max, paramName) {
    const str = String(raw).trim();
    if (!/^[+-]?\d+$/.test(str)) {
        throw new ValidationError(`invalid value for parameter "${paramName}": "${raw}"`, '22023');
    }
    const num = Number(str);
    if (!Number.isSafeInteger(num) || num < min || num > max) {
        throw new ValidationError(
            `parameter "${paramName}" value ${raw} is outside valid range ${min}..${max}`,
            '22023'
        );
    }
    return String(num);
}

/**
 * Validates and normalizes the search_path GUC value.
 * @param {string|string[]} raw - Schema list or comma-separated string
 * @param {{ catalog?: object }} [context] - Optional execution context for schema existence checks
 * @returns {string} Normalized comma-separated search_path string
 */
function validateSearchPath(raw, context = {}) {
    const parts = Array.isArray(raw) ? raw : [raw];
    const schemas = [];
    for (const part of parts) {
        for (const item of String(part).split(',')) {
            const cleaned = item.trim().replace(/^(['"])(.*)\1$/, '$2').trim();
            if (cleaned) {
                schemas.push(cleaned);
            }
        }
    }
    if (schemas.length === 0) {
        throw new ValidationError('search_path cannot be empty', '22023');
    }
    if (schemas.length > 64) {
        throw new ValidationError('search_path cannot exceed 64 schemas', '22023');
    }
    for (const s of schemas) {
        if (s.startsWith('rel_')) {
            throw new ValidationError(`Cannot set search_path to system schema ${s}`, '22023');
        }
        if (context.catalog && !context.catalog.getSchema(s)) {
            throw new ValidationError(`Schema ${s} doesn't exist`, '3F000');
        }
    }
    const joined = schemas.join(', ');
    if (joined.length > 2048) {
        throw new ValidationError('search_path exceeds maximum length (2048)', '22023');
    }
    return joined;
}

/**
 * Validates a bounded GUC string parameter (such as application_name or session_authorization).
 * Rejects control characters (including NUL bytes) and caps length at PostgreSQL's NAMEDATALEN - 1 (63).
 * @param {*} raw - Input value
 * @param {string} paramName - Parameter name for error reporting
 * @param {number} [maxLength=63] - Maximum allowed string length
 * @returns {string}
 */
function validateBoundedString(raw, paramName, maxLength = 63) {
    const str = String(raw);
    for (let i = 0; i < str.length; i++) {
        const code = str.charCodeAt(i);
        if (code < 0x20 || code === 0x7f) {
            throw new ValidationError(`invalid value for parameter "${paramName}": control characters are not allowed`, '22023');
        }
    }
    if (str.length > maxLength) {
        throw new ValidationError(`invalid value for parameter "${paramName}": exceeds maximum length (${maxLength})`, '22023');
    }
    return str;
}

/**
 * Validates and normalizes client_encoding.
 * @param {string} raw - Encoding name
 * @returns {string} Canonical uppercase encoding name
 */
function validateClientEncoding(raw) {
    let normalized = String(raw).trim().toUpperCase();
    if (normalized === 'UTF-8' || normalized === 'UNICODE') {
        normalized = 'UTF8';
    }
    if (!VALID_CLIENT_ENCODINGS.has(normalized)) {
        throw new ValidationError(`invalid value for parameter "client_encoding": "${raw}"`, '22023');
    }
    return normalized;
}

/**
 * Validates and normalizes extra_float_digits (-15 to 3).
 * @param {string|number} raw - Input value
 * @returns {string} Normalized integer string
 */
function validateExtraFloatDigits(raw) {
    const str = String(raw).trim();
    if (!/^[+-]?\d+$/.test(str)) {
        throw new ValidationError(`invalid value for parameter "extra_float_digits": "${raw}"`, '22023');
    }
    const num = Number(str);
    if (!Number.isInteger(num) || num < -15 || num > 3) {
        throw new ValidationError(`invalid value for parameter "extra_float_digits": "${raw}" (must be between -15 and 3)`, '22023');
    }
    return String(num);
}

/**
 * Validates and normalizes TimeZone.
 * @param {string} raw - Timezone name or offset
 * @returns {string} Normalized timezone string
 */
function validateTimeZone(raw) {
    const str = String(raw).trim();
    if (!str) {
        throw new ValidationError(`invalid value for parameter "TimeZone": "${raw}"`, '22023');
    }
    const upper = str.toUpperCase();
    if (upper === 'UTC' || upper === 'GMT') {
        return upper;
    }
    if (str.toLowerCase() === 'localtime') {
        return 'localtime';
    }
    // Accept numeric/POSIX offsets such as +02:00, -05:00, +2, -5, 0 (bounded to +/-15:59)
    const offsetMatch = str.match(/^[+-]?(\d{1,2})(?::(\d{2}))?$/);
    if (offsetMatch) {
        const hours = Number(offsetMatch[1]);
        const mins = offsetMatch[2] ? Number(offsetMatch[2]) : 0;
        if (hours <= 15 && mins <= 59) {
            return str;
        }
        throw new ValidationError(`invalid value for parameter "TimeZone": "${raw}"`, '22023');
    }
    try {
        Intl.DateTimeFormat(undefined, { timeZone: str });
        return str;
    } catch {
        throw new ValidationError(`invalid value for parameter "TimeZone": "${raw}"`, '22023');
    }
}

/**
 * Validates and normalizes DateStyle.
 * @param {string} raw - DateStyle specification (e.g. 'ISO, MDY', 'Postgres, DMY')
 * @returns {string} Normalized DateStyle string
 */
function validateDateStyle(raw) {
    const tokens = String(raw)
        .split(',')
        .map(t => t.trim())
        .filter(Boolean);

    if (tokens.length === 0 || tokens.length > 2) {
        throw new ValidationError(`invalid value for parameter "DateStyle": "${raw}"`, '22023');
    }

    let format = null;
    let order = null;

    for (const token of tokens) {
        const upper = token.toUpperCase();
        if (DATESTYLE_FORMATS.has(upper) && !format) {
            format = DATESTYLE_FORMATS.get(upper);
        } else if (DATESTYLE_ORDERS.has(upper) && !order) {
            order = upper;
        } else {
            throw new ValidationError(`invalid value for parameter "DateStyle": "${raw}"`, '22023');
        }
    }

    return `${format || 'ISO'}, ${order || 'MDY'}`;
}

/**
 * Registry of all supported GUC parameters keyed by lowercase name.
 */
export const GUC_DEFINITIONS = Object.freeze({
    search_path: {
        name: 'search_path',
        type: 'string',
        defaultValue: 'public',
        readOnly: false,
        description: 'Sets the schema search order for names that are not schema-qualified.',
        validate: validateSearchPath
    },
    client_encoding: {
        name: 'client_encoding',
        type: 'string',
        defaultValue: 'UTF8',
        readOnly: false,
        description: "Sets the client's character set encoding.",
        validate: validateClientEncoding
    },
    server_encoding: {
        name: 'server_encoding',
        type: 'string',
        defaultValue: 'UTF8',
        readOnly: true,
        description: 'Sets the server (database) character set encoding.'
    },
    server_version: {
        name: 'server_version',
        type: 'string',
        defaultValue: '15.0',
        readOnly: true,
        description: 'Shows the server version.'
    },
    relational_version: {
        name: 'relational_version',
        type: 'string',
        defaultValue: RELATIONAL_VERSION,
        readOnly: true,
        description: 'Shows the Relational engine version.'
    },
    extra_float_digits: {
        name: 'extra_float_digits',
        type: 'integer',
        defaultValue: '0',
        readOnly: false,
        description: 'Sets the number of digits displayed for floating-point values.',
        validate: validateExtraFloatDigits
    },
    application_name: {
        name: 'application_name',
        type: 'string',
        defaultValue: '',
        readOnly: false,
        description: 'Sets the application name to be reported in statistics and logs.',
        validate: (raw) => validateBoundedString(raw, 'application_name')
    },
    timezone: {
        name: 'TimeZone',
        type: 'string',
        defaultValue: 'UTC',
        readOnly: false,
        description: 'Sets the time zone for displaying and interpreting time stamps.',
        validate: validateTimeZone
    },
    datestyle: {
        name: 'DateStyle',
        type: 'string',
        defaultValue: 'ISO, MDY',
        readOnly: false,
        description: 'Sets the display format for date and time values.',
        validate: validateDateStyle
    },
    standard_conforming_strings: {
        name: 'standard_conforming_strings',
        type: 'boolean',
        defaultValue: 'on',
        readOnly: false,
        description: "Causes '...' strings to treat backslashes literally.",
        validate: (raw) => validateBoolean(raw, 'standard_conforming_strings')
    },
    integer_datetimes: {
        name: 'integer_datetimes',
        type: 'boolean',
        defaultValue: 'on',
        readOnly: true,
        description: 'Shows whether datetimes are integer based.'
    },
    is_superuser: {
        name: 'is_superuser',
        type: 'boolean',
        defaultValue: 'on',
        readOnly: true,
        description: 'Shows whether the current user is a superuser.'
    },
    role: {
        name: 'role',
        type: 'string',
        defaultValue: 'none',
        readOnly: false,
        description: 'Sets the current role.',
        validate: (raw) => validateBoundedString(raw, 'role')
    },
    session_authorization: {
        name: 'session_authorization',
        type: 'string',
        defaultValue: '',
        readOnly: true,
        description: 'Sets the session user name.'
    },
    intervalstyle: {
        name: 'intervalstyle',
        type: 'enum',
        defaultValue: 'postgres',
        readOnly: false,
        description: 'Sets the display format for interval values.',
        validate: (raw) => validateEnum(raw, INTERVAL_STYLES, 'intervalstyle')
    },
    statement_timeout: {
        name: 'statement_timeout',
        type: 'integer',
        defaultValue: '0',
        readOnly: false,
        description: 'Sets the maximum allowed duration of any statement (in milliseconds).',
        validate: (raw) => validateTimeoutMs(raw, 'statement_timeout')
    },
    lock_timeout: {
        name: 'lock_timeout',
        type: 'integer',
        defaultValue: '0',
        readOnly: false,
        description: 'Sets the maximum allowed duration of any wait for a lock (in milliseconds).',
        validate: (raw) => validateTimeoutMs(raw, 'lock_timeout')
    },
    idle_in_transaction_session_timeout: {
        name: 'idle_in_transaction_session_timeout',
        type: 'integer',
        defaultValue: '0',
        readOnly: false,
        description: 'Sets the maximum allowed idle time between queries, when in a transaction (in milliseconds).',
        validate: (raw) => validateTimeoutMs(raw, 'idle_in_transaction_session_timeout')
    },
    default_transaction_isolation: {
        name: 'default_transaction_isolation',
        type: 'enum',
        defaultValue: 'read committed',
        readOnly: false,
        description: 'Sets the transaction isolation level of each new transaction.',
        validate: (raw) => validateEnum(raw, ISOLATION_LEVELS, 'default_transaction_isolation')
    },
    transaction_isolation: {
        name: 'transaction_isolation',
        type: 'enum',
        defaultValue: 'read committed',
        readOnly: false,
        description: "Sets the current transaction's isolation level.",
        validate: (raw) => validateEnum(raw, ISOLATION_LEVELS, 'transaction_isolation')
    },
    work_mem: {
        name: 'work_mem',
        type: 'integer',
        defaultValue: '4MB',
        readOnly: false,
        description: 'Sets the maximum memory to be used for query workspaces (such as hash joins) before spilling to disk.',
        validate: (raw) => validateWorkMem(raw, 'work_mem')
    },
    temp_file_limit: {
        name: 'temp_file_limit',
        type: 'integer',
        defaultValue: '-1',
        readOnly: false,
        description: 'Limits the total size of temporary spill files used by a session (in kB, -1 disables).',
        validate: (raw) => validateTempFileLimit(raw, 'temp_file_limit')
    },
    client_min_messages: {
        name: 'client_min_messages',
        type: 'enum',
        defaultValue: 'notice',
        readOnly: false,
        description: 'Sets the message levels that are sent to the client.',
        validate: (raw) => validateEnum(raw, CLIENT_MIN_MESSAGES_LEVELS, 'client_min_messages')
    },
    max_parallel_workers_per_gather: {
        name: 'max_parallel_workers_per_gather',
        type: 'integer',
        defaultValue: '2',
        readOnly: false,
        description: 'Sets the maximum number of parallel processes per executor node.',
        validate: (raw) => validateIntRange(raw, 0, 1024, 'max_parallel_workers_per_gather')
    },
    max_parallel_workers: {
        name: 'max_parallel_workers',
        type: 'integer',
        defaultValue: '8',
        readOnly: false,
        description: 'Sets the maximum number of parallel workers that can be active at one time.',
        validate: (raw) => validateIntRange(raw, 0, 1024, 'max_parallel_workers')
    },
    log_min_duration_statement: {
        name: 'log_min_duration_statement',
        type: 'integer',
        defaultValue: '-1',
        readOnly: false,
        description: 'Sets the minimum execution time (in ms) above which statements are logged (-1 disables).',
        validate: (raw) => validateLogMinDuration(raw, 'log_min_duration_statement')
    },
    synchronous_commit: {
        name: 'synchronous_commit',
        type: 'enum',
        defaultValue: 'on',
        readOnly: false,
        description: "Sets the current transaction's synchronization level.",
        validate: (raw) => validateEnum(raw, SYNCHRONOUS_COMMIT_LEVELS, 'synchronous_commit')
    },
    synchronous_standby_names: {
        name: 'synchronous_standby_names',
        type: 'string',
        defaultValue: '',
        readOnly: false,
        description: 'List of names of potential synchronous standbys.',
        validate: (raw) => validateBoundedString(raw, 'synchronous_standby_names', 1024)
    },
    default_transaction_read_only: {
        name: 'default_transaction_read_only',
        type: 'boolean',
        defaultValue: 'off',
        readOnly: false,
        description: 'Sets the default read-only status of new transactions.',
        validate: (raw) => validateBoolean(raw, 'default_transaction_read_only')
    },
    in_hot_standby: {
        name: 'in_hot_standby',
        type: 'boolean',
        defaultValue: 'off',
        readOnly: true,
        description: 'Shows whether hot standby mode is currently active.'
    }
});

/**
 * Per-session Grand Unified Configuration (GUC) registry.
 */
export class GucRegistry {
    /**
     * Creates a new GucRegistry initialized with default parameter values.
     * @param {Object.<string, *>} [initialValues] - Optional startup overrides
     */
    constructor(initialValues = {}) {
        this.values = new Map();
        for (const [key, def] of Object.entries(GUC_DEFINITIONS)) {
            this.values.set(key, def.defaultValue);
        }
        for (const [name, value] of Object.entries(initialValues)) {
            const key = String(name).toLowerCase();
            const def = GUC_DEFINITIONS[key];
            if (def && !def.readOnly && value !== undefined && value !== null) {
                this.values.set(key, def.validate ? def.validate(value, {}) : String(value));
            }
        }
    }

    /**
     * Ensures a session object has an initialized GucRegistry and synchronized searchPath.
     * @param {object|null} session - Session object
     * @returns {GucRegistry} The session's GucRegistry (or a fresh default registry if session is null)
     */
    static ensureSession(session) {
        if (!session) {
            return new GucRegistry();
        }
        if (!(session.gucs instanceof GucRegistry)) {
            session.gucs = new GucRegistry();
            if (Array.isArray(session.searchPath) && session.searchPath.length > 0) {
                session.gucs.values.set('search_path', validateSearchPath(session.searchPath));
            }
        }
        if (!session.settings) {
            session.settings = session.gucs;
        }
        if (!Array.isArray(session.searchPath) || session.searchPath.length === 0) {
            session.searchPath = session.gucs.getSearchPathArray();
        }
        return session.gucs;
    }

    /**
     * Checks whether a parameter name is registered (case-insensitive).
     * @param {string} name - Parameter name
     * @returns {boolean}
     */
    has(name) {
        return Object.hasOwn(GUC_DEFINITIONS, String(name).toLowerCase());
    }

    /**
     * Returns the definition for a parameter (case-insensitive), or null if unknown.
     * @param {string} name - Parameter name
     * @returns {object|null}
     */
    getDefinition(name) {
        const key = String(name).toLowerCase();
        return Object.hasOwn(GUC_DEFINITIONS, key) ? GUC_DEFINITIONS[key] : null;
    }

    /**
     * Gets the current string value of a parameter.
     * Throws ValidationError if the parameter is unrecognized.
     * @param {string} name - Parameter name
     * @returns {string}
     */
    get(name) {
        const key = String(name).toLowerCase();
        if (!Object.hasOwn(GUC_DEFINITIONS, key)) {
            throw new ValidationError(`unrecognized configuration parameter "${name}"`, '42704');
        }
        return this.values.get(key);
    }

    /**
     * Gets the current string value of a parameter, or null if unrecognized.
     * @param {string} name - Parameter name
     * @returns {string|null}
     */
    getOrNull(name) {
        const key = String(name).toLowerCase();
        if (!Object.hasOwn(GUC_DEFINITIONS, key)) {
            return null;
        }
        return this.values.get(key);
    }

    /**
     * Sets a parameter to a validated value.
     * Throws ValidationError if unrecognized, read-only, or invalid value.
     * @param {string} name - Parameter name
     * @param {*} value - Raw value (or array of values for list-like parameters)
     * @param {{ catalog?: object }} [context] - Optional validation context
     * @returns {string} Normalized stored value
     */
    set(name, value, context = {}) {
        const key = String(name).toLowerCase();
        if (!Object.hasOwn(GUC_DEFINITIONS, key)) {
            throw new ValidationError(`unrecognized configuration parameter "${name}"`, '42704');
        }
        const def = GUC_DEFINITIONS[key];
        if (def.readOnly) {
            throw new ValidationError(`parameter "${def.name}" cannot be changed`, '55P02');
        }
        const normalized = def.validate ? def.validate(value, context) : String(value);
        this.values.set(key, normalized);
        return normalized;
    }

    /**
     * Resets a parameter to its default value.
     * Throws ValidationError if unrecognized or read-only.
     * @param {string} name - Parameter name
     * @returns {string} Default value
     */
    reset(name) {
        const key = String(name).toLowerCase();
        if (!Object.hasOwn(GUC_DEFINITIONS, key)) {
            throw new ValidationError(`unrecognized configuration parameter "${name}"`, '42704');
        }
        const def = GUC_DEFINITIONS[key];
        if (def.readOnly) {
            throw new ValidationError(`parameter "${def.name}" cannot be changed`, '55P02');
        }
        this.values.set(key, def.defaultValue);
        return def.defaultValue;
    }

    /**
     * Sets a parameter internally (used by server startup handshake for read-only
     * session identity parameters like session_authorization).
     * @param {string} name - Parameter name
     * @param {*} value - Raw value
     * @returns {string} Stored string value
     */
    setInternal(name, value) {
        const key = String(name).toLowerCase();
        if (!Object.hasOwn(GUC_DEFINITIONS, key)) {
            throw new ValidationError(`unrecognized configuration parameter "${name}"`, '42704');
        }
        const normalized = validateBoundedString(value, name);
        this.values.set(key, normalized);
        return normalized;
    }

    /**
     * Returns a shallow copy of all current GUC values for transaction rollback.
     * @returns {Map<string, string>}
     */
    snapshot() {
        return new Map(this.values);
    }

    /**
     * Restores GUC values from a previously captured snapshot.
     * @param {Map<string, string>} snap - Snapshot map
     */
    restore(snap) {
        for (const [k, v] of snap.entries()) {
            this.values.set(k, v);
        }
    }

    /**
     * Returns all registered parameters sorted alphabetically by name.
     * @returns {Array<{ name: string, setting: string, description: string }>}
     */
    getAll() {
        return SORTED_GUC_KEYS.map(key => ({
            name: GUC_DEFINITIONS[key].name,
            setting: this.values.get(key),
            description: GUC_DEFINITIONS[key].description
        }));
    }

    /**
     * Returns the current search_path as an array of schema names.
     * @returns {string[]}
     */
    getSearchPathArray() {
        return this.get('search_path')
            .split(',')
            .map(s => s.trim())
            .filter(Boolean);
    }
}

const SORTED_GUC_KEYS = Object.freeze(Object.keys(GUC_DEFINITIONS).sort());

export const defaultGucRegistry = new GucRegistry();
