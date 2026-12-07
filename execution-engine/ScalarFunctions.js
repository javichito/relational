import { createHash } from 'node:crypto';
import ValidationError from './errors/ValidationError.js';
import { defaultRealEnv } from '../utils/env/index.js';
import {
    getCurrentUser,
    getSessionUser,
    hasRelationPrivilege,
    hasSchemaPrivilege,
    isObjectOwner,
    isSuperuser
} from './AccessControl.js';
import { checkCancellation, createUserCancelError } from './QueryCancellation.js';
import { buildAdvisoryLockKey, parseLockTimeoutMs } from './LockManager.js';
import { getSessionRegistry } from './SessionRegistry.js';
import { formatLsn, diffLsn, ZERO_LSN } from '../storage/replication/lsn.js';
import {
    BUILTIN_TYPE_OIDS,
    getTableOidFromSyntheticPkIndexOid,
    decodeConstraintOid,
    getSequenceOid
} from '../catalog/oid.js';
import { formatDefaultExpr } from '../catalog/ColumnDescriptor.js';
import { formatCreateIndexDefSql } from '../catalog/IndexDescriptor.js';
import { getPgTypeMeta, getPgTypeMetaByOid } from '../catalog/VirtualSystemTables.js';
import { reloadConfig } from '../utils/config.js';
import { getLogger } from '../utils/Logger.js';
import {
    Decimal, isDecimal, isNumeric, compareValues,
    TimestampValue, TimestampTZValue, IntervalValue,
    UuidValue, ByteaValue, JsonValue, JsonbValue, ArrayValue,
    isDate, isTime, isTimestamp, isTimestampTZ, isInterval, isTemporal,
    isUuid, isBytea, isJsonOrJsonb, isArrayValue, isEnumValue,
    parseDate, parseTime, parseTimestamp, parseTimestampTZ, parseBytea, parseJson, parseJsonb,
    getCurrentDate, toDateFromFormat, toTimestampFromFormat,
    getSessionTimeZone, formatTimestampTZ, formatArrayText,
    getZonedDateTimeParts, zonedComponentsToTimestampTz, decomposeInterval
} from './ValueUtils.js';

const ASYNC_SCALAR_FUNCTIONS = new Set([
    'NEXTVAL',
    'SETVAL',
    'SLEEP',
    'PG_SLEEP',
    'PG_PROMOTE',
    'PG_ADVISORY_LOCK',
    'PG_ADVISORY_LOCK_SHARED',
    'PG_ADVISORY_XACT_LOCK',
    'PG_ADVISORY_XACT_LOCK_SHARED'
]);

let nextAdvisorySessionSeq = 0;
let nextAdvisoryStmtTxSeq = 0;

/**
 * Ensures a session object carries a stable advisory-lock owner identifier.
 * @param {Object|null|undefined} session - Active client session
 * @returns {string}
 */
function ensureAdvisorySessionId(session) {
    if (session && typeof session === 'object') {
        if (!session._advisorySessionId) {
            session._advisorySessionId = `adv-sess-${++nextAdvisorySessionSeq}`;
        }
        return session._advisorySessionId;
    }
    return `adv-anon-${++nextAdvisorySessionSeq}`;
}

/**
 * Parses 1-argument (BIGINT) or 2-argument (INT4, INT4) advisory lock function arguments.
 * Returns null if any argument is NULL (PostgreSQL STRICT function semantics).
 * @param {Array<*>} args - Evaluated SQL arguments
 * @param {string} fnName - Calling SQL function name
 * @returns {{ key: string, classid: number, objid: number, objsubid: 1|2 }|null}
 */
function parseAdvisoryLockArgs(args, fnName) {
    if (args.length !== 1 && args.length !== 2) {
        throw new ValidationError(`${fnName.toLowerCase()} takes 1 or 2 arguments, got ${args.length}`, '42883');
    }
    if (args.some(a => a === null || a === undefined)) {
        return null;
    }
    if (args.length === 1) {
        const raw = args[0];
        if (!isNumeric(raw)) {
            throw new ValidationError(`Invalid argument type for ${fnName}: expected bigint`, '42883');
        }
        const bigKey = typeof raw === 'bigint'
            ? raw
            : (isDecimal(raw) ? BigInt(raw.trunc().toString()) : BigInt(requireInteger(raw, fnName)));
        return buildAdvisoryLockKey(bigKey);
    }
    const k1 = requireInteger(args[0], fnName);
    const k2 = requireInteger(args[1], fnName);
    return buildAdvisoryLockKey(k1, k2);
}

/**
 * Resolves LockManager, session ownership ID, and (for xact locks) transaction or
 * statement-scoped ephemeral txId for an advisory lock operation.
 * @param {Object|null} catalog - Active catalog
 * @param {Object|null} session - Active session
 * @param {boolean} isXact - True for transaction-level advisory lock functions
 * @param {boolean} registerForDisconnect - True when acquiring a session-level lock
 * @returns {{ lockManager: import('./LockManager.js').LockManager, sessionId: string, pid: number|null, txId: number|string|null, releaseImmediately: boolean }}
 */
function resolveAdvisoryContext(catalog, session, isXact, registerForDisconnect) {
    const lockManager = catalog?.getLockManager?.();
    if (!lockManager) {
        throw new ValidationError('LockManager unavailable for advisory lock operation');
    }
    const sessionId = ensureAdvisorySessionId(session);
    const pid = session?.backendPid ?? null;
    if (registerForDisconnect && session && typeof session === 'object') {
        if (!(session._advisoryLockManagers instanceof Set)) {
            session._advisoryLockManagers = new Set();
        }
        session._advisoryLockManagers.add(lockManager);
    }

    if (!isXact) {
        return { lockManager, sessionId, pid, txId: null, releaseImmediately: false };
    }
    if (session?.transaction) {
        if (!session.transaction.lockManager) {
            session.transaction.lockManager = lockManager;
        }
        return { lockManager, sessionId, pid, txId: session.transaction.txId, releaseImmediately: false };
    }
    const ephemeralTxId = `adv-stmt-${++nextAdvisoryStmtTxSeq}`;
    if (session && typeof session === 'object') {
        if (!Array.isArray(session._statementAdvisoryTxIds)) {
            session._statementAdvisoryTxIds = [];
        }
        session._statementAdvisoryTxIds.push({ lockManager, txId: ephemeralTxId });
        return { lockManager, sessionId, pid, txId: ephemeralTxId, releaseImmediately: false };
    }
    return { lockManager, sessionId, pid, txId: ephemeralTxId, releaseImmediately: true };
}

/**
 * Formats a PostgreSQL built-in type OID + `typmod` into canonical SQL syntax (`format_type`).
 * @param {number} typeOid - PostgreSQL type OID
 * @param {number|null} typmod - Type modifier (`-1` or null for unconstrained)
 * @returns {string}
 */
function formatPgType(typeOid, typmod) {
    const meta = getPgTypeMetaByOid(typeOid);
    if (!meta) {
        return '???';
    }
    if (meta.typcategory === 'A' && meta.typelem) {
        return `${formatPgType(meta.typelem, typmod)}[]`;
    }
    const mod = (typmod === null || typmod === undefined) ? -1 : typmod;
    switch (typeOid) {
        case BUILTIN_TYPE_OIDS.BOOLEAN: return 'boolean';
        case BUILTIN_TYPE_OIDS.BYTEA: return 'bytea';
        case BUILTIN_TYPE_OIDS.BIGINT: return 'bigint';
        case BUILTIN_TYPE_OIDS.SMALLINT: return 'smallint';
        case BUILTIN_TYPE_OIDS.INTEGER: return 'integer';
        case BUILTIN_TYPE_OIDS.TEXT: return 'text';
        case BUILTIN_TYPE_OIDS.JSON: return 'json';
        case BUILTIN_TYPE_OIDS.JSONB: return 'jsonb';
        case BUILTIN_TYPE_OIDS.UUID: return 'uuid';
        case BUILTIN_TYPE_OIDS.REAL: return 'real';
        case BUILTIN_TYPE_OIDS.DOUBLE_PRECISION: return 'double precision';
        case BUILTIN_TYPE_OIDS.DATE: return 'date';
        case BUILTIN_TYPE_OIDS.TIME: return 'time without time zone';
        case BUILTIN_TYPE_OIDS.TIMESTAMP: return 'timestamp without time zone';
        case BUILTIN_TYPE_OIDS.TIMESTAMPTZ: return 'timestamp with time zone';
        case BUILTIN_TYPE_OIDS.INTERVAL: return 'interval';
        case BUILTIN_TYPE_OIDS.CHAR:
            return mod >= 4 ? `character(${mod - 4})` : 'character';
        case BUILTIN_TYPE_OIDS.VARCHAR:
            return mod >= 4 ? `character varying(${mod - 4})` : 'character varying';
        case BUILTIN_TYPE_OIDS.NUMERIC: {
            if (mod >= 4) {
                const raw = mod - 4;
                const precision = (raw >> 16) & 0xffff;
                const scale = raw & 0xffff;
                return `numeric(${precision},${scale})`;
            }
            return 'numeric';
        }
        default:
            return meta.typname;
    }
}

/**
 * Strips optional double quotes and normalizes an unquoted SQL identifier to lowercase.
 * @param {string} raw
 * @returns {string}
 */
function normalizeRegclassIdent(raw) {
    const trimmed = String(raw).trim();
    if (trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2) {
        return trimmed.slice(1, -1).replace(/""/g, '"');
    }
    return trimmed.toLowerCase();
}

/**
 * Resolves a relation by OID or string name (optionally schema-qualified) for
 * `pg_relation_size`, `pg_total_relation_size`, and `pg_get_viewdef`.
 * @param {Object} catalog - Active catalog
 * @param {number|bigint|string} relArg - Relation OID or name
 * @param {string[]} searchPath - Session search_path
 * @returns {{ kind: 'table'|'view'|'index'|'pk_index'|'sequence', schema: string, name: string, descriptor: Object }|null}
 */
function resolveRelationByOidOrName(catalog, relArg, searchPath) {
    if (!catalog) return null;
    if (isNumeric(relArg)) {
        const oid = requireInteger(relArg, 'relation lookup');
        const pkTableOid = getTableOidFromSyntheticPkIndexOid(oid);
        if (pkTableOid !== null) {
            const obj = catalog.getObjectByOid?.(pkTableOid);
            if (obj?.type === 'table') {
                const t = obj.descriptor;
                return {
                    kind: 'pk_index',
                    schema: t.schema ?? 'public',
                    name: t.primaryKeyConstraintName || `${t.name}_pkey`,
                    descriptor: t
                };
            }
            return null;
        }
        const obj = catalog.getObjectByOid?.(oid);
        if (obj) {
            const desc = obj.descriptor;
            return {
                kind: obj.type,
                schema: desc.schema ?? 'public',
                name: desc.name,
                descriptor: desc
            };
        }
        if (catalog.sequences instanceof Map) {
            for (const seqKey of catalog.sequences.keys()) {
                if (getSequenceOid(seqKey) === oid) {
                    const dot = seqKey.indexOf('.');
                    return {
                        kind: 'sequence',
                        schema: dot === -1 ? 'public' : seqKey.slice(0, dot),
                        name: dot === -1 ? seqKey : seqKey.slice(dot + 1),
                        descriptor: catalog.sequences.get(seqKey)
                    };
                }
            }
        }
        return null;
    }

    const raw = valueToString(relArg).trim();
    let schemaName = null;
    let relName = null;
    if (raw.includes('.')) {
        const dotIdx = raw.indexOf('.');
        schemaName = normalizeRegclassIdent(raw.slice(0, dotIdx));
        relName = normalizeRegclassIdent(raw.slice(dotIdx + 1));
        const tbl = catalog.resolveTable?.(schemaName, relName);
        if (tbl) return { kind: 'table', schema: schemaName, name: tbl.name, descriptor: tbl };
        const view = catalog.resolveView?.(schemaName, relName);
        if (view) return { kind: 'view', schema: schemaName, name: view.name, descriptor: view };
        const idx = catalog.resolveIndex?.(schemaName, relName);
        if (idx) return { kind: 'index', schema: schemaName, name: idx.name, descriptor: idx };
        return null;
    }

    relName = normalizeRegclassIdent(raw);
    const effectiveSchemas = searchPath.includes('pg_catalog') ? searchPath : ['pg_catalog', ...searchPath];
    for (const s of effectiveSchemas) {
        const tbl = catalog.resolveTable?.(s, relName);
        if (tbl) return { kind: 'table', schema: s, name: tbl.name, descriptor: tbl };
        const view = catalog.resolveView?.(s, relName);
        if (view) return { kind: 'view', schema: s, name: view.name, descriptor: view };
        const idx = catalog.resolveIndex?.(s, relName);
        if (idx) return { kind: 'index', schema: s, name: idx.name, descriptor: idx };
    }
    return null;
}

/**
 * Estimates the on-disk byte size of a table heap or index from row count and column widths.
 * @param {Object} catalog - Active catalog
 * @param {string} schema - Schema name
 * @param {Object} table - TableDescriptor
 * @returns {bigint}
 */
function estimateTableHeapBytes(catalog, schema, table) {
    if (!table || table.isVirtual) return 0n;
    const rowCount = catalog.getRowCount?.(`${schema}.${table.name}`) || 0;
    if (rowCount <= 0) return 0n;
    let rowWidth = 24;
    for (const col of table.columns || []) {
        const meta = getPgTypeMeta(col.dataType);
        rowWidth += meta.typlen > 0 ? meta.typlen : 32;
    }
    return BigInt(Math.max(8192, rowCount * rowWidth));
}

/**
 * Estimates the on-disk byte size of a single index from its owning table's row count.
 * @param {Object} catalog - Active catalog
 * @param {string} schema - Schema name
 * @param {string} tableName - Owning table name
 * @param {number} keyCount - Number of indexed columns
 * @returns {bigint}
 */
function estimateIndexBytes(catalog, schema, tableName, keyCount) {
    const rowCount = catalog.getRowCount?.(`${schema}.${tableName}`) || 0;
    if (rowCount <= 0) return 0n;
    return BigInt(Math.max(8192, rowCount * (16 + keyCount * 8)));
}

/**
 * Checks whether a scalar function requires asynchronous execution (e.g. MANIFEST persistence or timer).
 * @param {string} functionName - Uppercase SQL function name
 * @returns {boolean}
 */
export function isAsyncScalarFunction(functionName) {
    return ASYNC_SCALAR_FUNCTIONS.has(functionName.toUpperCase());
}

/**
 * Converts a non-null SQL runtime value to its canonical string representation.
 * @param {*} val - Runtime SQL value
 * @param {Object|null} [session=null] - Active session for timezone formatting
 * @returns {string}
 */
export function valueToString(val, session = null) {
    if (isTimestampTZ(val)) {
        return formatTimestampTZ(val, getSessionTimeZone(session));
    }
    if (isArrayValue(val)) {
        return formatArrayText(val, getSessionTimeZone(session));
    }
    if (
        isTemporal(val) || isDecimal(val) || typeof val === 'bigint' ||
        isUuid(val) || isBytea(val) || isJsonOrJsonb(val)
    ) {
        return val.toString();
    }
    return String(val);
}

/**
 * Converts a runtime SQL value into a plain JS JSON-compatible value for `to_json`/`to_jsonb`.
 * @param {*} val - Runtime SQL value
 * @param {Object|null} [session=null] - Active session for timezone formatting
 * @returns {*} JSON-compatible JavaScript value
 */
export function sqlValueToJsonCompatible(val, session = null) {
    if (val === null || val === undefined) return null;
    if (isJsonOrJsonb(val)) return val.parsed;
    if (isArrayValue(val)) return val.elements.map(el => sqlValueToJsonCompatible(el, session));
    if (isDecimal(val)) return Number(val.toString());
    if (typeof val === 'bigint') return Number.isSafeInteger(Number(val)) ? Number(val) : val.toString();
    if (isTimestampTZ(val)) return formatTimestampTZ(val, getSessionTimeZone(session));
    if (isTemporal(val) || isUuid(val) || isBytea(val) || isEnumValue(val)) return val.toString();
    return val;
}

/**
 * Converts a parsed JS JSON value into PostgreSQL's `json_typeof` / `jsonb_typeof` label.
 * @param {*} parsed - Parsed JS JSON value
 * @returns {string}
 */
function jsonTypeName(parsed) {
    if (parsed === null) return 'null';
    if (Array.isArray(parsed)) return 'array';
    if (typeof parsed === 'object') return 'object';
    if (typeof parsed === 'string') return 'string';
    if (typeof parsed === 'number') return 'number';
    if (typeof parsed === 'boolean') return 'boolean';
    return 'null';
}

/**
 * Recursively strips keys with `null` values from JSON objects (preserving array nulls per PostgreSQL).
 * @param {*} parsed - Parsed JSON value
 * @returns {*} Stripped JSON value
 */
function stripJsonNulls(parsed) {
    if (Array.isArray(parsed)) {
        return parsed.map(stripJsonNulls);
    }
    if (parsed !== null && typeof parsed === 'object') {
        const out = {};
        for (const [k, v] of Object.entries(parsed)) {
            if (v !== null) {
                out[k] = stripJsonNulls(v);
            }
        }
        return out;
    }
    return parsed;
}

/**
 * Converts a SQL numeric runtime value to a finite JavaScript number.
 * @param {*} val - Runtime SQL value
 * @param {string} fnName - Calling function name for error messages
 * @returns {number}
 */
function requireNumber(val, fnName) {
    if (!isNumeric(val)) {
        throw new ValidationError(`Invalid argument type for ${fnName}: expected numeric value`, '42883');
    }
    if (isDecimal(val)) return val.toNumber();
    if (typeof val === 'bigint') return Number(val);
    return val;
}

/**
 * Converts a SQL numeric runtime value to a truncated JavaScript integer.
 * @param {*} val - Runtime SQL value
 * @param {string} fnName - Calling function name for error messages
 * @returns {number}
 */
function requireInteger(val, fnName) {
    const num = requireNumber(val, fnName);
    if (!Number.isFinite(num)) {
        throw new ValidationError(`Invalid integer argument for ${fnName}`, '22023');
    }
    return Math.trunc(num);
}

/**
 * Converts a SQL numeric runtime value to a Decimal instance.
 * @param {*} val - Runtime SQL value
 * @param {string} fnName - Calling function name for error messages
 * @returns {Decimal}
 */
function requireDecimal(val, fnName) {
    if (!isNumeric(val)) {
        throw new ValidationError(`Invalid argument type for ${fnName}: expected numeric value`, '42883');
    }
    if (isDecimal(val)) return val;
    if (typeof val === 'bigint') return new Decimal(val.toString());
    return new Decimal(val);
}

/**
 * Extracts structured calendar/clock components from a DATE, TIME, TIMESTAMP, TIMESTAMPTZ, or ISO string.
 * @param {*} source - Temporal value or ISO string
 * @param {string} fnName - Calling function name for error messages
 * @param {string} [timeZone='UTC'] - Session timezone for TIMESTAMPTZ field extraction
 * @returns {{ kind: string, year: number, month: number, day: number, hour: number, minute: number, second: number, micros: number, utcMs: number|null, offsetMinutes?: number }}
 */
function decomposeTemporal(source, fnName, timeZone = 'UTC') {
    let val = source;
    if (typeof val === 'string') {
        const s = val.trim();
        if (/^\d{4}-\d{2}-\d{2}$/.test(s)) {
            val = parseDate(s);
        } else if (/^\d{2}:\d{2}:\d{2}/.test(s)) {
            val = parseTime(s);
        } else if (/(Z|[+-]\d{2}(?::\d{2})?)$/i.test(s)) {
            val = parseTimestampTZ(s, timeZone);
        } else {
            val = parseTimestamp(s);
        }
    }

    if (isDate(val)) {
        const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(val.value);
        const year = parseInt(m[1], 10);
        const month = parseInt(m[2], 10);
        const day = parseInt(m[3], 10);
        return {
            kind: 'DATE',
            year, month, day,
            hour: 0, minute: 0, second: 0, micros: 0,
            utcMs: Date.UTC(year, month - 1, day, 0, 0, 0, 0)
        };
    }

    if (isTime(val)) {
        const m = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?$/.exec(val.value);
        const hour = parseInt(m[1], 10);
        const minute = parseInt(m[2], 10);
        const second = parseInt(m[3], 10);
        const micros = m[4] ? parseInt(m[4].slice(0, 6).padEnd(6, '0'), 10) : 0;
        return {
            kind: 'TIME',
            year: 0, month: 0, day: 0,
            hour, minute, second, micros,
            utcMs: null
        };
    }

    if (isTimestampTZ(val)) {
        return getZonedDateTimeParts(val, timeZone);
    }

    if (isTimestamp(val)) {
        const raw = val.value.replace(/Z$/, '');
        const m = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?/.exec(raw);
        if (!m) {
            throw new ValidationError(`Invalid temporal value for ${fnName}: ${val.value}`, '22007');
        }
        const year = parseInt(m[1], 10);
        const month = parseInt(m[2], 10);
        const day = parseInt(m[3], 10);
        const hour = parseInt(m[4], 10);
        const minute = parseInt(m[5], 10);
        const second = parseInt(m[6], 10);
        const micros = m[7] ? parseInt(m[7].slice(0, 6).padEnd(6, '0'), 10) : 0;
        const ms = Math.floor(micros / 1000);
        return {
            kind: 'TIMESTAMP',
            year, month, day,
            hour, minute, second, micros,
            utcMs: Date.UTC(year, month - 1, day, hour, minute, second, ms)
        };
    }

    throw new ValidationError(`Invalid temporal argument for ${fnName}`, '42883');
}

/**
 * Computes the ISO 8601 week number (1..53) for a UTC calendar date.
 * @param {number} year
 * @param {number} month - 1..12
 * @param {number} day - 1..31
 * @returns {number}
 */
function getIsoWeek(year, month, day) {
    const d = new Date(Date.UTC(year, month - 1, day));
    const dayNum = d.getUTCDay() || 7;
    d.setUTCDate(d.getUTCDate() + 4 - dayNum);
    const yearStart = new Date(Date.UTC(d.getUTCFullYear(), 0, 1));
    return Math.ceil((((d - yearStart) / 86400000) + 1) / 7);
}

/**
 * Evaluates EXTRACT(field FROM source) and DATE_PART(field, source).
 * @param {string} field - Unit name (case-insensitive)
 * @param {*} source - Temporal value
 * @param {string} fnName - 'EXTRACT' or 'DATE_PART'
 * @param {string} [timeZone='UTC'] - Session timezone for TIMESTAMPTZ evaluation
 * @returns {number}
 */
function evaluateExtract(field, source, fnName, timeZone = 'UTC') {
    const unit = String(field).trim().toLowerCase();

    if (isInterval(source)) {
        const iv = decomposeInterval(source);
        switch (unit) {
            case 'year':
            case 'years': return iv.years;
            case 'month':
            case 'months': return iv.months;
            case 'day':
            case 'days': return iv.days;
            case 'hour':
            case 'hours': return iv.hours;
            case 'minute':
            case 'minutes': return iv.minutes;
            case 'second':
            case 'seconds': return iv.seconds;
            case 'epoch':
                return iv.years * 31557600 + iv.months * 2592000 + iv.days * 86400 +
                    iv.hours * 3600 + iv.minutes * 60 + iv.seconds;
            default:
                throw new ValidationError(`interval units "${field}" not recognized`, '22023');
        }
    }

    const parts = decomposeTemporal(source, fnName, timeZone);
    const totalSeconds = parts.second + parts.micros / 1_000_000;

    switch (unit) {
        case 'year':
        case 'years':
            return parts.year;
        case 'month':
        case 'months':
            return parts.month;
        case 'day':
        case 'days':
            return parts.day;
        case 'hour':
        case 'hours':
            return parts.hour;
        case 'minute':
        case 'minutes':
            return parts.minute;
        case 'second':
        case 'seconds':
            return totalSeconds;
        case 'millisecond':
        case 'milliseconds':
            return parts.second * 1000 + parts.micros / 1000;
        case 'microsecond':
        case 'microseconds':
            return parts.second * 1_000_000 + parts.micros;
        case 'dow': {
            if (parts.kind === 'TIME') throw new ValidationError('TIME has no day of week', '22023');
            return new Date(Date.UTC(parts.year, parts.month - 1, parts.day)).getUTCDay();
        }
        case 'isodow': {
            if (parts.kind === 'TIME') throw new ValidationError('TIME has no ISO day of week', '22023');
            const dow = new Date(Date.UTC(parts.year, parts.month - 1, parts.day)).getUTCDay();
            return dow === 0 ? 7 : dow;
        }
        case 'doy': {
            if (parts.kind === 'TIME') throw new ValidationError('TIME has no day of year', '22023');
            const start = Date.UTC(parts.year, 0, 1);
            const cur = Date.UTC(parts.year, parts.month - 1, parts.day);
            return Math.floor((cur - start) / 86400000) + 1;
        }
        case 'week': {
            if (parts.kind === 'TIME') throw new ValidationError('TIME has no week', '22023');
            return getIsoWeek(parts.year, parts.month, parts.day);
        }
        case 'quarter':
            if (parts.kind === 'TIME') throw new ValidationError('TIME has no quarter', '22023');
            return Math.floor((parts.month - 1) / 3) + 1;
        case 'decade':
            return Math.floor(parts.year / 10);
        case 'century':
            return parts.year > 0 ? Math.ceil(parts.year / 100) : Math.floor(parts.year / 100);
        case 'millennium':
            return parts.year > 0 ? Math.ceil(parts.year / 1000) : Math.floor(parts.year / 1000);
        case 'epoch': {
            if (parts.kind === 'TIME') {
                return parts.hour * 3600 + parts.minute * 60 + totalSeconds;
            }
            const baseSec = Math.floor(parts.utcMs / 1000);
            const subSec = (parts.micros % 1_000_000) / 1_000_000;
            return baseSec + subSec;
        }
        case 'timezone': {
            if (parts.kind !== 'TIMESTAMPTZ') {
                throw new ValidationError(`timestamp units "${field}" not recognized`, '22023');
            }
            return parts.offsetMinutes * 60;
        }
        case 'timezone_hour': {
            if (parts.kind !== 'TIMESTAMPTZ') {
                throw new ValidationError(`timestamp units "${field}" not recognized`, '22023');
            }
            return Math.trunc(parts.offsetMinutes / 60);
        }
        case 'timezone_minute': {
            if (parts.kind !== 'TIMESTAMPTZ') {
                throw new ValidationError(`timestamp units "${field}" not recognized`, '22023');
            }
            return parts.offsetMinutes % 60;
        }
        default:
            throw new ValidationError(`timestamp units "${field}" not recognized`, '22023');
    }
}

/**
 * Pads an integer with leading zeros to a fixed width.
 * @param {number} n
 * @param {number} [width=2]
 * @returns {string}
 */
function padZero(n, width = 2) {
    return String(n).padStart(width, '0');
}

/**
 * Evaluates DATE_TRUNC(field, source).
 * @param {string} field - Precision unit name
 * @param {*} source - Temporal value or string
 * @param {string} [timeZone='UTC'] - Session timezone for TIMESTAMPTZ truncation
 * @returns {TimestampValue|TimestampTZValue}
 */
function evaluateDateTrunc(field, source, timeZone = 'UTC') {
    const unit = String(field).trim().toLowerCase();
    const parts = decomposeTemporal(source, 'DATE_TRUNC', timeZone);
    if (parts.kind === 'TIME') {
        throw new ValidationError('DATE_TRUNC is not supported on TIME values', '22023');
    }

    let { year, month, day, hour, minute, second, micros } = parts;
    switch (unit) {
        case 'millennium':
            year = Math.floor((year - 1) / 1000) * 1000 + 1;
            month = 1; day = 1; hour = 0; minute = 0; second = 0; micros = 0;
            break;
        case 'century':
            year = Math.floor((year - 1) / 100) * 100 + 1;
            month = 1; day = 1; hour = 0; minute = 0; second = 0; micros = 0;
            break;
        case 'decade':
            year = Math.floor(year / 10) * 10;
            month = 1; day = 1; hour = 0; minute = 0; second = 0; micros = 0;
            break;
        case 'year':
            month = 1; day = 1; hour = 0; minute = 0; second = 0; micros = 0;
            break;
        case 'quarter':
            month = Math.floor((month - 1) / 3) * 3 + 1;
            day = 1; hour = 0; minute = 0; second = 0; micros = 0;
            break;
        case 'month':
            day = 1; hour = 0; minute = 0; second = 0; micros = 0;
            break;
        case 'week': {
            const d = new Date(Date.UTC(year, month - 1, day));
            const isoDow = d.getUTCDay() === 0 ? 7 : d.getUTCDay();
            d.setUTCDate(d.getUTCDate() - (isoDow - 1));
            year = d.getUTCFullYear();
            month = d.getUTCMonth() + 1;
            day = d.getUTCDate();
            hour = 0; minute = 0; second = 0; micros = 0;
            break;
        }
        case 'day':
            hour = 0; minute = 0; second = 0; micros = 0;
            break;
        case 'hour':
            minute = 0; second = 0; micros = 0;
            break;
        case 'minute':
            second = 0; micros = 0;
            break;
        case 'second':
            micros = 0;
            break;
        case 'milliseconds':
            micros = Math.floor(micros / 1000) * 1000;
            break;
        case 'microseconds':
            break;
        default:
            throw new ValidationError(`timestamp units "${field}" not recognized`, '22023');
    }

    if (parts.kind === 'TIMESTAMPTZ') {
        return zonedComponentsToTimestampTz({ year, month, day, hour, minute, second, micros }, timeZone);
    }
    const frac = micros > 0 ? `.${padZero(micros, 6)}` : '';
    const base = `${padZero(year, 4)}-${padZero(month)}-${padZero(day)}T${padZero(hour)}:${padZero(minute)}:${padZero(second)}${frac}`;
    return new TimestampValue(base);
}

/**
 * Evaluates PostgreSQL symbolic calendar difference AGE(ts1 [, ts2]).
 * @param {*} arg1 - First timestamp/date
 * @param {*} [arg2] - Optional second timestamp/date (defaults to CURRENT_DATE when omitted)
 * @param {string} [timeZone='UTC'] - Session timezone
 * @returns {IntervalValue}
 */
function evaluateAge(arg1, arg2 = undefined, timeZone = 'UTC', env = defaultRealEnv) {
    let later;
    let earlier;
    if (arg2 === undefined) {
        later = decomposeTemporal(getCurrentDate(new Date(env.clock.now()), timeZone), 'AGE', timeZone);
        earlier = decomposeTemporal(arg1, 'AGE', timeZone);
    } else {
        later = decomposeTemporal(arg1, 'AGE', timeZone);
        earlier = decomposeTemporal(arg2, 'AGE', timeZone);
    }

    let negative = false;
    if (later.utcMs < earlier.utcMs || (later.utcMs === earlier.utcMs && later.micros < earlier.micros)) {
        negative = true;
        const tmp = later;
        later = earlier;
        earlier = tmp;
    }

    let years = later.year - earlier.year;
    let months = later.month - earlier.month;
    let days = later.day - earlier.day;
    let hours = later.hour - earlier.hour;
    let minutes = later.minute - earlier.minute;
    let seconds = later.second - earlier.second;

    if (seconds < 0) { seconds += 60; minutes -= 1; }
    if (minutes < 0) { minutes += 60; hours -= 1; }
    if (hours < 0) { hours += 24; days -= 1; }
    if (days < 0) {
        // Borrow days from the month preceding later's month
        const prevMonthDays = new Date(Date.UTC(later.year, later.month - 1, 0)).getUTCDate();
        days += prevMonthDays;
        months -= 1;
    }
    if (months < 0) { months += 12; years -= 1; }

    const sign = negative ? '-' : '';
    const tokens = [];
    if (years !== 0) tokens.push(`${sign}${years} ${years === 1 ? 'year' : 'years'}`);
    if (months !== 0) tokens.push(`${sign}${months} ${months === 1 ? 'mon' : 'mons'}`);
    if (days !== 0) tokens.push(`${sign}${days} ${days === 1 ? 'day' : 'days'}`);
    if (hours !== 0 || minutes !== 0 || seconds !== 0 || tokens.length === 0) {
        tokens.push(`${sign}${padZero(hours)}:${padZero(minutes)}:${padZero(seconds)}`);
    }
    return new IntervalValue(tokens.join(' '));
}

/**
 * Strips characters in `charSet` from the start, end, or both ends of `str`.
 * @param {string} str
 * @param {string} chars
 * @param {'LEADING'|'TRAILING'|'BOTH'} mode
 * @returns {string}
 */
function trimChars(str, chars, mode) {
    const set = new Set([...chars]);
    const arr = [...str];
    let start = 0;
    let end = arr.length;
    if (mode === 'LEADING' || mode === 'BOTH') {
        while (start < end && set.has(arr[start])) start++;
    }
    if (mode === 'TRAILING' || mode === 'BOTH') {
        while (end > start && set.has(arr[end - 1])) end--;
    }
    return arr.slice(start, end).join('');
}

/**
 * Resolves the sequence name for a table column via `pg_get_serial_sequence(table_name, column_name)`.
 * @param {string} tableNameArg - Table name (bare or schema-qualified)
 * @param {string} colNameArg - Column name
 * @param {import('../catalog/Catalog.js').Catalog|null} catalog
 * @param {string[]} searchPath
 * @returns {string|null}
 */
function resolveSerialSequenceName(tableNameArg, colNameArg, catalog, searchPath) {
    if (!catalog) {
        throw new ValidationError('Catalog unavailable for pg_get_serial_sequence');
    }
    const stripQuotes = (s) => s.trim().replace(/^"(.+)"$/, '$1').toLowerCase();
    const rawTable = String(tableNameArg).trim();
    let resolvedSchema;
    let tableDesc;
    if (rawTable.includes('.')) {
        const dotIdx = rawTable.indexOf('.');
        resolvedSchema = stripQuotes(rawTable.slice(0, dotIdx));
        const bareTable = stripQuotes(rawTable.slice(dotIdx + 1));
        tableDesc = catalog.resolveTable(resolvedSchema, bareTable);
    } else {
        const bareTable = stripQuotes(rawTable);
        const found = catalog.resolveTableBySearchPath(bareTable, searchPath);
        if (found) {
            resolvedSchema = found.schema;
            tableDesc = found.table;
        }
    }
    if (!tableDesc) {
        throw new ValidationError(`relation "${tableNameArg}" does not exist`, '42P01');
    }
    const targetCol = stripQuotes(String(colNameArg));
    const col = tableDesc.columns.find(c => c.name.toLowerCase() === targetCol);
    if (!col) {
        throw new ValidationError(`column "${colNameArg}" of relation "${tableDesc.name}" does not exist`, '42703');
    }
    if (!col.isSerial) {
        return null;
    }
    return col.sequenceName || `${resolvedSchema}.${tableDesc.name}_${col.name}_seq`;
}

/**
 * Locates the schema and owning table for a serial-backed sequence key (`schema.seq_name`).
 * @param {Object} catalog - Database catalog or transactional overlay
 * @param {string} seqKey - Canonical sequence key
 * @returns {{ schemaName: string, schema: Object, table: Object }|null}
 */
function findSequenceOwnerTable(catalog, seqKey) {
    const seqRec = catalog?.sequences?.get?.(seqKey);
    if (seqRec?.ownedBy && catalog?.resolveTable) {
        const sName = seqRec.ownedBy.schema ?? 'public';
        const tbl = catalog.resolveTable(sName, seqRec.ownedBy.table);
        if (tbl) {
            return { schemaName: sName, schema: catalog.getSchema?.(sName) ?? null, table: tbl };
        }
    }
    if (!catalog?.schemas) {
        return null;
    }
    for (const [schemaName, schema] of catalog.schemas.entries()) {
        for (const table of schema.tables.values()) {
            for (const col of table.columns || []) {
                const candidateKey = col.sequenceName || (col.isSerial ? `${schemaName}.${table.name}_${col.name}_seq` : null);
                if (candidateKey === seqKey) {
                    return { schemaName, schema, table };
                }
            }
        }
    }
    return null;
}

/**
 * Enforces sequence access privileges (`nextval`, `currval`, `setval`): the active role must be
 * superuser, owning table owner, or hold schema `USAGE` plus `USAGE` (`INSERT`/`UPDATE`) for
 * `nextval`/`currval` or `UPDATE` for `setval` on the owning table.
 * @param {Object} catalog - Database catalog
 * @param {string} seqKey - Canonical `schema.seq` key
 * @param {string} seqName - Original SQL sequence argument for diagnostics
 * @param {Object|null} session - Active session state
 * @param {'USAGE'|'UPDATE'} requiredPriv - Required sequence operation privilege
 */
function assertSequencePrivilege(catalog, seqKey, seqName, session, requiredPriv) {
    const roleLookup = typeof catalog?.getRole === 'function' ? catalog : null;
    if (!roleLookup) {
        return;
    }
    const activeRole = getCurrentUser(session);
    if (isSuperuser(roleLookup, activeRole)) {
        return;
    }
    const ownerInfo = findSequenceOwnerTable(catalog, seqKey);
    if (ownerInfo) {
        const { schema, table } = ownerInfo;
        if (schema && !hasSchemaPrivilege(roleLookup, schema, activeRole, 'USAGE')) {
            throw new ValidationError(`permission denied for schema ${schema.name}`, '42501');
        }
        const isOwner = isObjectOwner(roleLookup, activeRole, table.owner);
        const hasUpdate = hasRelationPrivilege(roleLookup, table, activeRole, 'UPDATE');
        const hasInsert = hasRelationPrivilege(roleLookup, table, activeRole, 'INSERT');
        const allowed = requiredPriv === 'UPDATE'
            ? (isOwner || hasUpdate)
            : (isOwner || hasUpdate || hasInsert);
        if (!allowed) {
            throw new ValidationError(`permission denied for sequence ${seqName}`, '42501');
        }
        return;
    }
    const seqRec = catalog?.sequences?.get?.(seqKey);
    const dotIdx = seqKey.indexOf('.');
    const schemaName = dotIdx !== -1 ? seqKey.slice(0, dotIdx) : 'public';
    const schema = typeof catalog.getSchema === 'function' ? catalog.getSchema(schemaName) : null;
    if (schema && !hasSchemaPrivilege(roleLookup, schema, activeRole, 'USAGE')) {
        throw new ValidationError(`permission denied for schema ${schema.name}`, '42501');
    }
    const seqOwner = seqRec?.owner || schema?.owner;
    if (!schema || !isObjectOwner(roleLookup, activeRole, seqOwner)) {
        throw new ValidationError(`permission denied for sequence ${seqName}`, '42501');
    }
}

/**
 * Evaluates a synchronous scalar SQL function. Returns `{ handled: true, value }` when
 * `functionName` is recognized, or `{ handled: false }` otherwise.
 * @param {string} functionName - Uppercase SQL function name
 * @param {Array<*>} args - Already-evaluated argument values
 * @param {{ tables?: Object, session?: Object|null }} [ctx={}] - Execution context
 * @returns {{ handled: boolean, value?: * }}
 */
export function evaluateScalarFunction(functionName, args, ctx = {}) {
    const { tables, session } = ctx;
    const catalog = tables?.catalog || null;
    const searchPath = session?.searchPath || ['public'];

    switch (functionName) {
        // ==================== String Functions ====================
        case 'ASCII': {
            if (args.length !== 1) {
                throw new ValidationError(`ASCII takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            const str = valueToString(args[0]);
            return { handled: true, value: str.length === 0 ? 0 : str.codePointAt(0) };
        }
        case 'CONCAT': {
            if (args.length < 1) {
                throw new ValidationError('CONCAT requires at least 1 argument', '42883');
            }
            let out = '';
            for (const a of args) {
                if (a !== null && a !== undefined) {
                    out += valueToString(a, session);
                }
            }
            return { handled: true, value: out };
        }
        case 'CONCAT_WS': {
            if (args.length < 1) {
                throw new ValidationError('CONCAT_WS requires at least 1 argument', '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            const sep = valueToString(args[0], session);
            const parts = [];
            for (let i = 1; i < args.length; i++) {
                if (args[i] !== null && args[i] !== undefined) {
                    parts.push(valueToString(args[i], session));
                }
            }
            return { handled: true, value: parts.join(sep) };
        }
        case 'MD5': {
            if (args.length !== 1) {
                throw new ValidationError(`MD5 takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            return { handled: true, value: createHash('md5').update(valueToString(args[0])).digest('hex') };
        }
        case 'SUBSTR':
        case 'SUBSTRING': {
            if (args.length < 2 || args.length > 3) {
                throw new ValidationError(`${functionName} takes 2 or 3 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const start = requireInteger(args[1], functionName);
            if (args.length === 2) {
                const startIdx = Math.max(0, start - 1);
                return { handled: true, value: str.slice(startIdx) };
            }
            const len = requireInteger(args[2], functionName);
            if (len < 0) {
                throw new ValidationError('negative substring length not allowed', '22011');
            }
            const endPos = start + len - 1;
            if (len === 0 || endPos < 1) return { handled: true, value: '' };
            const actualStart = Math.max(1, start);
            const actualLen = endPos - actualStart + 1;
            return { handled: true, value: str.slice(actualStart - 1, actualStart - 1 + actualLen) };
        }
        case 'TRIM':
        case 'BTRIM': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`${functionName} takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const chars = args.length === 2 ? valueToString(args[1]) : ' ';
            return { handled: true, value: trimChars(valueToString(args[0]), chars, 'BOTH') };
        }
        case 'LTRIM': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`LTRIM takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const chars = args.length === 2 ? valueToString(args[1]) : ' ';
            return { handled: true, value: trimChars(valueToString(args[0]), chars, 'LEADING') };
        }
        case 'RTRIM': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`RTRIM takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const chars = args.length === 2 ? valueToString(args[1]) : ' ';
            return { handled: true, value: trimChars(valueToString(args[0]), chars, 'TRAILING') };
        }
        case 'REPLACE': {
            if (args.length !== 3) {
                throw new ValidationError(`REPLACE takes 3 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const from = valueToString(args[1]);
            const to = valueToString(args[2]);
            if (from === '') return { handled: true, value: str };
            return { handled: true, value: str.split(from).join(to) };
        }
        case 'POSITION': {
            if (args.length !== 2) {
                throw new ValidationError(`POSITION takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const substr = valueToString(args[0]);
            const str = valueToString(args[1]);
            return { handled: true, value: str.indexOf(substr) + 1 };
        }
        case 'STRPOS': {
            if (args.length !== 2) {
                throw new ValidationError(`STRPOS takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const substr = valueToString(args[1]);
            return { handled: true, value: str.indexOf(substr) + 1 };
        }
        case 'LEFT': {
            if (args.length !== 2) {
                throw new ValidationError(`LEFT takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const n = requireInteger(args[1], 'LEFT');
            if (n >= 0) return { handled: true, value: str.slice(0, n) };
            return { handled: true, value: str.slice(0, Math.max(0, str.length + n)) };
        }
        case 'RIGHT': {
            if (args.length !== 2) {
                throw new ValidationError(`RIGHT takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const n = requireInteger(args[1], 'RIGHT');
            if (n === 0) return { handled: true, value: '' };
            if (n > 0) return { handled: true, value: str.slice(Math.max(0, str.length - n)) };
            return { handled: true, value: str.slice(Math.min(str.length, -n)) };
        }
        case 'LPAD':
        case 'RPAD': {
            if (args.length < 2 || args.length > 3) {
                throw new ValidationError(`${functionName} takes 2 or 3 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const targetLen = requireInteger(args[1], functionName);
            const fill = args.length === 3 ? valueToString(args[2]) : ' ';
            if (targetLen <= 0) return { handled: true, value: '' };
            if (str.length >= targetLen) return { handled: true, value: str.slice(0, targetLen) };
            if (fill.length === 0) return { handled: true, value: str };
            const needed = targetLen - str.length;
            const pad = fill.repeat(Math.ceil(needed / fill.length)).slice(0, needed);
            return { handled: true, value: functionName === 'LPAD' ? pad + str : str + pad };
        }
        case 'REPEAT': {
            if (args.length !== 2) {
                throw new ValidationError(`REPEAT takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const n = requireInteger(args[1], 'REPEAT');
            if (n <= 0) return { handled: true, value: '' };
            return { handled: true, value: str.repeat(n) };
        }
        case 'REVERSE': {
            if (args.length !== 1) {
                throw new ValidationError(`REVERSE takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            return { handled: true, value: [...valueToString(args[0])].reverse().join('') };
        }
        case 'SPLIT_PART': {
            if (args.length !== 3) {
                throw new ValidationError(`SPLIT_PART takes 3 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const delim = valueToString(args[1]);
            const field = requireInteger(args[2], 'SPLIT_PART');
            if (field === 0) {
                throw new ValidationError('field position must not be zero', '22023');
            }
            if (delim === '') {
                return { handled: true, value: (field === 1 || field === -1) ? str : '' };
            }
            const parts = str.split(delim);
            const idx = field > 0 ? field - 1 : parts.length + field;
            return { handled: true, value: (idx >= 0 && idx < parts.length) ? parts[idx] : '' };
        }
        case 'INITCAP': {
            if (args.length !== 1) {
                throw new ValidationError(`INITCAP takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            const init = valueToString(args[0])
                .toLowerCase()
                .replace(/(^|[^a-zA-Z0-9])([a-zA-Z])/g, (_, sep, ch) => sep + ch.toUpperCase());
            return { handled: true, value: init };
        }

        // ==================== Math Functions ====================
        case 'ROUND': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`ROUND takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const dec = requireDecimal(args[0], 'ROUND');
            const places = args.length === 2 ? requireInteger(args[1], 'ROUND') : 0;
            if (places >= 0) {
                return { handled: true, value: dec.toDecimalPlaces(places, Decimal.ROUND_HALF_UP) };
            }
            const factor = new Decimal(10).pow(-places);
            return { handled: true, value: dec.div(factor).toDecimalPlaces(0, Decimal.ROUND_HALF_UP).times(factor) };
        }
        case 'CEIL':
        case 'CEILING': {
            if (args.length !== 1) {
                throw new ValidationError(`${functionName} takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (isDecimal(args[0])) return { handled: true, value: args[0].ceil() };
            const res = Math.ceil(requireNumber(args[0], functionName));
            return { handled: true, value: Object.is(res, -0) ? 0 : res };
        }
        case 'FLOOR': {
            if (args.length !== 1) {
                throw new ValidationError(`FLOOR takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (isDecimal(args[0])) return { handled: true, value: args[0].floor() };
            const res = Math.floor(requireNumber(args[0], 'FLOOR'));
            return { handled: true, value: Object.is(res, -0) ? 0 : res };
        }
        case 'TRUNC':
        case 'TRUNCATE': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`${functionName} takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const dec = requireDecimal(args[0], functionName);
            const places = args.length === 2 ? requireInteger(args[1], functionName) : 0;
            if (places >= 0) {
                return { handled: true, value: dec.toDecimalPlaces(places, Decimal.ROUND_DOWN) };
            }
            const factor = new Decimal(10).pow(-places);
            return { handled: true, value: dec.div(factor).toDecimalPlaces(0, Decimal.ROUND_DOWN).times(factor) };
        }
        case 'POWER':
        case 'POW': {
            if (args.length !== 2) {
                throw new ValidationError(`${functionName} takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const base = requireNumber(args[0], functionName);
            const exp = requireNumber(args[1], functionName);
            const res = Math.pow(base, exp);
            if (!Number.isFinite(res)) {
                throw new ValidationError('invalid argument for power function', '2201E');
            }
            return { handled: true, value: res };
        }
        case 'SQRT': {
            if (args.length !== 1) {
                throw new ValidationError(`SQRT takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            const n = requireNumber(args[0], 'SQRT');
            if (n < 0) {
                throw new ValidationError('cannot take square root of a negative number', '2201F');
            }
            return { handled: true, value: Math.sqrt(n) };
        }
        case 'SIGN': {
            if (args.length !== 1) {
                throw new ValidationError(`SIGN takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (isDecimal(args[0])) {
                if (args[0].isZero()) return { handled: true, value: 0 };
                return { handled: true, value: args[0].isNegative() ? -1 : 1 };
            }
            const n = requireNumber(args[0], 'SIGN');
            return { handled: true, value: n > 0 ? 1 : (n < 0 ? -1 : 0) };
        }
        case 'RANDOM': {
            if (args.length !== 0) {
                throw new ValidationError('RANDOM takes no arguments', '42883');
            }
            const env = session?._env || defaultRealEnv;
            return { handled: true, value: env.rng.nextFloat() };
        }
        case 'LN': {
            if (args.length !== 1) {
                throw new ValidationError(`LN takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            const n = requireNumber(args[0], 'LN');
            if (n <= 0) {
                throw new ValidationError('cannot take logarithm of zero or a negative number', '2201E');
            }
            return { handled: true, value: Math.log(n) };
        }
        case 'LOG': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`LOG takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            if (args.length === 1) {
                const n = requireNumber(args[0], 'LOG');
                if (n <= 0) {
                    throw new ValidationError('cannot take logarithm of zero or a negative number', '2201E');
                }
                return { handled: true, value: Math.log10(n) };
            }
            const base = requireNumber(args[0], 'LOG');
            const num = requireNumber(args[1], 'LOG');
            if (base <= 0 || base === 1 || num <= 0) {
                throw new ValidationError('cannot take logarithm of zero or a negative number', '2201E');
            }
            return { handled: true, value: Math.log(num) / Math.log(base) };
        }

        // ==================== Date/Time Functions ====================
        case 'EXTRACT':
        case 'DATE_PART': {
            if (args.length !== 2) {
                throw new ValidationError(`${functionName} takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined || args[1] === null || args[1] === undefined) {
                return { handled: true, value: null };
            }
            return { handled: true, value: evaluateExtract(args[0], args[1], functionName, getSessionTimeZone(session)) };
        }
        case 'DATE_TRUNC': {
            if (args.length !== 2) {
                throw new ValidationError(`DATE_TRUNC takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined || args[1] === null || args[1] === undefined) {
                return { handled: true, value: null };
            }
            return { handled: true, value: evaluateDateTrunc(args[0], args[1], getSessionTimeZone(session)) };
        }
        case 'AGE': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`AGE takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) return { handled: true, value: null };
            const tz = getSessionTimeZone(session);
            const env = session?._env || defaultRealEnv;
            return { handled: true, value: args.length === 1 ? evaluateAge(args[0], undefined, tz, env) : evaluateAge(args[0], args[1], tz, env) };
        }
        case 'TO_DATE': {
            if (args.length !== 2) {
                throw new ValidationError(`TO_DATE takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined || args[1] === null || args[1] === undefined) {
                return { handled: true, value: null };
            }
            return { handled: true, value: toDateFromFormat(valueToString(args[0]), valueToString(args[1])) };
        }
        case 'TO_TIMESTAMP': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`TO_TIMESTAMP takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.some(a => a === null || a === undefined)) {
                return { handled: true, value: null };
            }
            if (args.length === 1) {
                const epochSec = requireNumber(args[0], 'TO_TIMESTAMP');
                const d = new Date(epochSec * 1000);
                if (isNaN(d.getTime())) {
                    throw new ValidationError(`timestamp out of range: ${epochSec}`, '22008');
                }
                return { handled: true, value: new TimestampTZValue(d.toISOString()) };
            }
            return { handled: true, value: toTimestampFromFormat(valueToString(args[0]), valueToString(args[1])) };
        }

        // ==================== Conditional Functions ====================
        case 'GREATEST':
        case 'LEAST': {
            if (args.length < 1) {
                throw new ValidationError(`${functionName} requires at least 1 argument`, '42883');
            }
            let best = null;
            for (const val of args) {
                if (val === null || val === undefined) continue;
                if (best === null) {
                    best = val;
                } else {
                    const cmp = compareValues(val, best);
                    if ((functionName === 'GREATEST' && cmp > 0) || (functionName === 'LEAST' && cmp < 0)) {
                        best = val;
                    }
                }
            }
            return { handled: true, value: best };
        }

        // ==================== Session Functions ====================
        case 'CURRENT_SCHEMA': {
            if (args.length !== 0) {
                throw new ValidationError('CURRENT_SCHEMA takes no arguments', '42883');
            }
            if (catalog) {
                const found = searchPath.find(s => Boolean(catalog.getSchema(s)));
                return { handled: true, value: found ?? null };
            }
            return { handled: true, value: searchPath[0] ?? 'public' };
        }
        case 'CURRENT_SCHEMAS': {
            if (args.length !== 1) {
                throw new ValidationError(`CURRENT_SCHEMAS takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (typeof args[0] !== 'boolean') {
                throw new ValidationError('CURRENT_SCHEMAS argument must be boolean', '42804');
            }
            const includeImplicit = args[0];
            const active = [];
            if (includeImplicit && !searchPath.includes('pg_catalog')) {
                active.push('pg_catalog');
            }
            for (const s of searchPath) {
                if (!catalog || catalog.getSchema(s)) {
                    active.push(s);
                }
            }
            return { handled: true, value: `{${active.join(',')}}` };
        }
        case 'CURRENT_USER': {
            if (args.length !== 0) {
                throw new ValidationError(`${functionName} takes no arguments`, '42883');
            }
            return { handled: true, value: getCurrentUser(session) };
        }
        case 'SESSION_USER': {
            if (args.length !== 0) {
                throw new ValidationError(`${functionName} takes no arguments`, '42883');
            }
            return { handled: true, value: getSessionUser(session) };
        }

        // ==================== Sync Sequence Functions ====================
        case 'PG_GET_SERIAL_SEQUENCE': {
            if (args.length !== 2) {
                throw new ValidationError(`pg_get_serial_sequence takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined || args[1] === null || args[1] === undefined) {
                return { handled: true, value: null };
            }
            return { handled: true, value: resolveSerialSequenceName(args[0], args[1], catalog, searchPath) };
        }
        case 'CURRVAL': {
            if (args.length !== 1) {
                throw new ValidationError(`currval takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (!catalog) {
                throw new ValidationError('Catalog unavailable for currval');
            }
            const seqName = valueToString(args[0]);
            const seq = catalog.getSequence(seqName, searchPath);
            if (!seq) {
                throw new ValidationError(`relation "${seqName}" does not exist`, '42P01');
            }
            assertSequencePrivilege(catalog, seq.key, seqName, session, 'USAGE');
            if (session) {
                if (!session.sequenceValues || !session.sequenceValues.has(seq.key)) {
                    throw new ValidationError(`currval of sequence "${seqName}" is not yet defined in this session`, '55000');
                }
                return { handled: true, value: session.sequenceValues.get(seq.key) };
            }
            if (!seq.isCalled) {
                throw new ValidationError(`currval of sequence "${seqName}" is not yet defined in this session`, '55000');
            }
            return { handled: true, value: seq.value };
        }
        case 'LASTVAL': {
            if (args.length !== 0) {
                throw new ValidationError(`lastval takes 0 arguments, got ${args.length}`, '42883');
            }
            if (session?.lastSequenceValue == null) {
                throw new ValidationError('lastval is not yet defined in this session', '55000');
            }
            return { handled: true, value: session.lastSequenceValue };
        }
        case 'PG_NOTIFY': {
            if (args.length !== 2) {
                throw new ValidationError(`pg_notify takes 2 arguments, got ${args.length}`, '42883');
            }
            if (catalog?.getReplicationManager?.()?.isStandby?.() || session?.databaseManager?.isStandby?.()) {
                throw new ValidationError('cannot execute pg_notify() in a read-only transaction', '25006');
            }
            const channel = args[0] === null || args[0] === undefined ? '' : valueToString(args[0], session);
            const payload = args[1] === null || args[1] === undefined ? '' : valueToString(args[1], session);
            const dbName = session?.currentDatabase || catalog?.getDatabaseName?.() || 'relational';
            getSessionRegistry().queueOrPublishNotification(session, channel, payload, dbName);
            return { handled: true, value: '' };
        }

        // ==================== UUID Functions ====================
        case 'GEN_RANDOM_UUID': {
            if (args.length !== 0) {
                throw new ValidationError('gen_random_uuid takes no arguments', '42883');
            }
            const env = session?._env || defaultRealEnv;
            return { handled: true, value: new UuidValue(env.rng.randomUUID()) };
        }

        // ==================== BYTEA Functions ====================
        case 'OCTET_LENGTH': {
            if (args.length !== 1) {
                throw new ValidationError(`octet_length takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (isBytea(args[0])) return { handled: true, value: args[0].buffer.length };
            return { handled: true, value: Buffer.byteLength(valueToString(args[0]), 'utf8') };
        }
        case 'GET_BYTE': {
            if (args.length !== 2) {
                throw new ValidationError(`get_byte takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[1] === null || args[0] === undefined || args[1] === undefined) {
                return { handled: true, value: null };
            }
            const b = parseBytea(args[0]);
            const idx = requireInteger(args[1], 'GET_BYTE');
            if (idx < 0 || idx >= b.buffer.length) {
                throw new ValidationError(`index ${idx} out of valid range, 0..${b.buffer.length - 1}`, '2202E');
            }
            return { handled: true, value: b.buffer[idx] };
        }
        case 'ENCODE': {
            if (args.length !== 2) {
                throw new ValidationError(`encode takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[1] === null || args[0] === undefined || args[1] === undefined) {
                return { handled: true, value: null };
            }
            const b = parseBytea(args[0]);
            const fmt = valueToString(args[1]).toLowerCase();
            if (fmt === 'hex') return { handled: true, value: b.buffer.toString('hex') };
            if (fmt === 'base64') return { handled: true, value: b.buffer.toString('base64') };
            if (fmt === 'escape') {
                let out = '';
                for (const byte of b.buffer) {
                    if (byte === 0x5c) out += '\\\\';
                    else if (byte >= 0x20 && byte <= 0x7e) out += String.fromCharCode(byte);
                    else out += `\\${byte.toString(8).padStart(3, '0')}`;
                }
                return { handled: true, value: out };
            }
            throw new ValidationError(`unrecognized encoding: "${fmt}"`, '22023');
        }
        case 'DECODE': {
            if (args.length !== 2) {
                throw new ValidationError(`decode takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[1] === null || args[0] === undefined || args[1] === undefined) {
                return { handled: true, value: null };
            }
            const raw = valueToString(args[0]);
            const fmt = valueToString(args[1]).toLowerCase();
            if (fmt === 'hex') {
                const clean = raw.replace(/\s+/g, '');
                if (clean.length % 2 !== 0 || !/^[0-9a-fA-F]*$/.test(clean)) {
                    throw new ValidationError('invalid hexadecimal data for decode', '22P02');
                }
                return { handled: true, value: new ByteaValue(Buffer.from(clean, 'hex')) };
            }
            if (fmt === 'base64') {
                return { handled: true, value: new ByteaValue(Buffer.from(raw, 'base64')) };
            }
            if (fmt === 'escape') {
                return { handled: true, value: parseBytea(raw) };
            }
            throw new ValidationError(`unrecognized encoding: "${fmt}"`, '22023');
        }

        // ==================== JSON / JSONB Functions ====================
        case 'JSON_TYPEOF':
        case 'JSONB_TYPEOF': {
            if (args.length !== 1) {
                throw new ValidationError(`${functionName.toLowerCase()} takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            const parsed = isJsonOrJsonb(args[0]) ? args[0].parsed : parseJson(args[0]).parsed;
            return { handled: true, value: jsonTypeName(parsed) };
        }
        case 'JSON_ARRAY_LENGTH':
        case 'JSONB_ARRAY_LENGTH': {
            if (args.length !== 1) {
                throw new ValidationError(`${functionName.toLowerCase()} takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            const parsed = isJsonOrJsonb(args[0]) ? args[0].parsed : parseJson(args[0]).parsed;
            if (!Array.isArray(parsed)) {
                throw new ValidationError('cannot get array length of a non-array', '22023');
            }
            return { handled: true, value: parsed.length };
        }
        case 'TO_JSON': {
            if (args.length !== 1) {
                throw new ValidationError(`to_json takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            const compat = sqlValueToJsonCompatible(args[0]);
            return { handled: true, value: new JsonValue(JSON.stringify(compat), compat) };
        }
        case 'TO_JSONB': {
            if (args.length !== 1) {
                throw new ValidationError(`to_jsonb takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            return { handled: true, value: new JsonbValue(sqlValueToJsonCompatible(args[0])) };
        }
        case 'JSONB_BUILD_OBJECT': {
            if (args.length % 2 !== 0) {
                throw new ValidationError('argument list must have even number of elements', '22023');
            }
            const obj = {};
            for (let i = 0; i < args.length; i += 2) {
                if (args[i] === null || args[i] === undefined) {
                    throw new ValidationError('key value must not be null', '22004');
                }
                obj[valueToString(args[i])] = sqlValueToJsonCompatible(args[i + 1]);
            }
            return { handled: true, value: new JsonbValue(obj) };
        }
        case 'JSONB_BUILD_ARRAY': {
            const arr = args.map(sqlValueToJsonCompatible);
            return { handled: true, value: new JsonbValue(arr) };
        }
        case 'JSONB_STRIP_NULLS': {
            if (args.length !== 1) {
                throw new ValidationError(`jsonb_strip_nulls takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            const jb = parseJsonb(args[0]);
            return { handled: true, value: new JsonbValue(stripJsonNulls(jb.parsed)) };
        }

        // ==================== ARRAY Functions ====================
        case 'CARDINALITY': {
            if (args.length !== 1) {
                throw new ValidationError(`cardinality takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (!isArrayValue(args[0])) {
                throw new ValidationError('cardinality argument must be an array', '42883');
            }
            return { handled: true, value: args[0].elements.length };
        }
        case 'ARRAY_LENGTH': {
            if (args.length !== 2) {
                throw new ValidationError(`array_length takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[1] === null || args[0] === undefined || args[1] === undefined) {
                return { handled: true, value: null };
            }
            if (!isArrayValue(args[0])) {
                throw new ValidationError('array_length first argument must be an array', '42883');
            }
            const dim = requireInteger(args[1], 'ARRAY_LENGTH');
            if (dim !== 1 || args[0].elements.length === 0) {
                return { handled: true, value: null };
            }
            return { handled: true, value: args[0].elements.length };
        }
        case 'ARRAY_APPEND': {
            if (args.length !== 2) {
                throw new ValidationError(`array_append takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: new ArrayValue([args[1] ?? null], 'ANY') };
            }
            if (!isArrayValue(args[0])) {
                throw new ValidationError('array_append first argument must be an array', '42883');
            }
            return { handled: true, value: new ArrayValue([...args[0].elements, args[1] ?? null], args[0].elementType) };
        }
        case 'ARRAY_PREPEND': {
            if (args.length !== 2) {
                throw new ValidationError(`array_prepend takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[1] === null || args[1] === undefined) {
                return { handled: true, value: new ArrayValue([args[0] ?? null], 'ANY') };
            }
            if (!isArrayValue(args[1])) {
                throw new ValidationError('array_prepend second argument must be an array', '42883');
            }
            return { handled: true, value: new ArrayValue([args[0] ?? null, ...args[1].elements], args[1].elementType) };
        }
        case 'ARRAY_CAT': {
            if (args.length !== 2) {
                throw new ValidationError(`array_cat takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: args[1] ?? null };
            if (args[1] === null || args[1] === undefined) return { handled: true, value: args[0] };
            if (!isArrayValue(args[0]) || !isArrayValue(args[1])) {
                throw new ValidationError('array_cat arguments must be arrays', '42883');
            }
            const elemType = args[0].elementType !== 'ANY' ? args[0].elementType : args[1].elementType;
            return { handled: true, value: new ArrayValue([...args[0].elements, ...args[1].elements], elemType) };
        }
        case 'ARRAY_REMOVE': {
            if (args.length !== 2) {
                throw new ValidationError(`array_remove takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (!isArrayValue(args[0])) {
                throw new ValidationError('array_remove first argument must be an array', '42883');
            }
            const target = args[1] ?? null;
            const kept = args[0].elements.filter(el =>
                target === null ? (el !== null && el !== undefined) : (el === null || el === undefined || compareValues(el, target) !== 0)
            );
            return { handled: true, value: new ArrayValue(kept, args[0].elementType) };
        }
        case 'ARRAY_POSITION': {
            if (args.length < 2 || args.length > 3) {
                throw new ValidationError(`array_position takes 2 or 3 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            if (!isArrayValue(args[0])) {
                throw new ValidationError('array_position first argument must be an array', '42883');
            }
            const startOneBased = args.length === 3
                ? (args[2] === null || args[2] === undefined ? null : requireInteger(args[2], 'ARRAY_POSITION'))
                : 1;
            if (startOneBased === null) return { handled: true, value: null };
            const target = args[1] ?? null;
            const startIdx = Math.max(0, startOneBased - 1);
            for (let i = startIdx; i < args[0].elements.length; i++) {
                const el = args[0].elements[i];
                if (target === null) {
                    if (el === null || el === undefined) return { handled: true, value: i + 1 };
                } else if (el !== null && el !== undefined && compareValues(el, target) === 0) {
                    return { handled: true, value: i + 1 };
                }
            }
            return { handled: true, value: null };
        }
        case 'ARRAY_TO_STRING': {
            if (args.length < 2 || args.length > 3) {
                throw new ValidationError(`array_to_string takes 2 or 3 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[1] === null || args[0] === undefined || args[1] === undefined) {
                return { handled: true, value: null };
            }
            if (!isArrayValue(args[0])) {
                throw new ValidationError('array_to_string first argument must be an array', '42883');
            }
            const delim = valueToString(args[1]);
            const hasNullRepl = args.length === 3 && args[2] !== null && args[2] !== undefined;
            const nullRepl = hasNullRepl ? valueToString(args[2]) : null;
            const out = [];
            for (const el of args[0].elements) {
                if (el === null || el === undefined) {
                    if (hasNullRepl) out.push(nullRepl);
                } else {
                    out.push(valueToString(el));
                }
            }
            return { handled: true, value: out.join(delim) };
        }
        case 'STRING_TO_ARRAY': {
            if (args.length < 2 || args.length > 3) {
                throw new ValidationError(`string_to_array takes 2 or 3 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return { handled: true, value: null };
            const str = valueToString(args[0]);
            const delim = (args[1] === null || args[1] === undefined) ? null : valueToString(args[1]);
            const hasNullStr = args.length === 3 && args[2] !== null && args[2] !== undefined;
            const nullStr = hasNullStr ? valueToString(args[2]) : null;
            let rawParts;
            if (str.length === 0) {
                rawParts = [];
            } else if (delim === null) {
                rawParts = [...str];
            } else if (delim.length === 0) {
                rawParts = [str];
            } else {
                rawParts = str.split(delim);
            }
            const elems = rawParts.map(p => (hasNullStr && p === nullStr ? null : p));
            return { handled: true, value: new ArrayValue(elems, 'TEXT') };
        }
        case 'PG_IS_IN_RECOVERY': {
            if (args.length !== 0) {
                throw new ValidationError(`pg_is_in_recovery takes 0 arguments, got ${args.length}`, '42883');
            }
            const replMgr = tables?.catalog?.getReplicationManager?.();
            return { handled: true, value: Boolean(replMgr?.isInRecovery?.()) };
        }
        case 'PG_CURRENT_WAL_LSN': {
            if (args.length !== 0) {
                throw new ValidationError(`pg_current_wal_lsn takes 0 arguments, got ${args.length}`, '42883');
            }
            const replMgr = tables?.catalog?.getReplicationManager?.();
            if (replMgr?.isInRecovery?.()) {
                throw new ValidationError(
                    'recovery is in progress: WAL control functions cannot be executed during recovery',
                    '55000'
                );
            }
            return { handled: true, value: formatLsn(replMgr ? replMgr.getCurrentLsn() : ZERO_LSN) };
        }
        case 'PG_LAST_WAL_RECEIVE_LSN': {
            if (args.length !== 0) {
                throw new ValidationError(`pg_last_wal_receive_lsn takes 0 arguments, got ${args.length}`, '42883');
            }
            const replMgr = tables?.catalog?.getReplicationManager?.();
            if (!replMgr?.isStandby?.()) {
                return { handled: true, value: null };
            }
            const lsn = replMgr.walReceiver?.receivedLsn ?? replMgr.getFlushedLsn();
            return { handled: true, value: formatLsn(lsn) };
        }
        case 'PG_LAST_WAL_REPLAY_LSN': {
            if (args.length !== 0) {
                throw new ValidationError(`pg_last_wal_replay_lsn takes 0 arguments, got ${args.length}`, '42883');
            }
            const replMgr = tables?.catalog?.getReplicationManager?.();
            if (!replMgr?.isStandby?.()) {
                return { handled: true, value: null };
            }
            return { handled: true, value: formatLsn(replMgr.getReplayedLsn()) };
        }
        case 'PG_WAL_LSN_DIFF': {
            if (args.length !== 2) {
                throw new ValidationError(`pg_wal_lsn_diff takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[1] === null || args[0] === undefined || args[1] === undefined) {
                return { handled: true, value: null };
            }
            return { handled: true, value: diffLsn(valueToString(args[0]), valueToString(args[1])) };
        }
        case 'PG_RELOAD_CONF': {
            if (args.length !== 0) {
                throw new ValidationError(`pg_reload_conf takes 0 arguments, got ${args.length}`, '42883');
            }
            const user = getCurrentUser(session);
            if (typeof catalog?.getRole === 'function') {
                const role = catalog.getRole(user);
                if (!role?.isSuperuser) {
                    throw new ValidationError('permission denied for function pg_reload_conf', '42501');
                }
            }
            try {
                return { handled: true, value: Boolean(reloadConfig()) };
            } catch (err) {
                getLogger().child({ component: 'config' }).error('pg_reload_conf failed', {
                    error: err.message
                });
                return { handled: true, value: false };
            }
        }

        // ==================== pg_catalog Helper & Backend Functions ====================
        case 'FORMAT_TYPE': {
            if (args.length !== 2) {
                throw new ValidationError(`format_type takes 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            const typeOid = requireInteger(args[0], 'FORMAT_TYPE');
            const typmod = (args[1] === null || args[1] === undefined) ? -1 : requireInteger(args[1], 'FORMAT_TYPE');
            if (catalog) {
                const customObj = catalog.getObjectByOid?.(typeOid);
                if (customObj?.type === 'type' && customObj.descriptor) {
                    const desc = customObj.descriptor;
                    return {
                        handled: true,
                        value: desc.schema === 'public' ? desc.name : `${desc.schema}.${desc.name}`
                    };
                }
            }
            return { handled: true, value: formatPgType(typeOid, typmod) };
        }
        case 'PG_GET_EXPR': {
            if (args.length < 2 || args.length > 3) {
                throw new ValidationError(`pg_get_expr takes 2 or 3 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined || args[1] === null || args[1] === undefined) {
                return { handled: true, value: null };
            }
            return { handled: true, value: valueToString(args[0], session) };
        }
        case 'PG_GET_INDEXDEF': {
            if (args.length !== 1 && args.length !== 3) {
                throw new ValidationError(`pg_get_indexdef takes 1 or 3 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            const indexOid = requireInteger(args[0], 'PG_GET_INDEXDEF');
            const colNo = args.length === 3 && args[1] !== null && args[1] !== undefined
                ? requireInteger(args[1], 'PG_GET_INDEXDEF')
                : 0;
            if (!catalog) {
                return { handled: true, value: null };
            }
            const pkTableOid = getTableOidFromSyntheticPkIndexOid(indexOid);
            if (pkTableOid !== null) {
                const obj = catalog.getObjectByOid?.(pkTableOid);
                if (obj?.type === 'table' && !obj.descriptor.isVirtual) {
                    const t = obj.descriptor;
                    const pkCols = typeof t.getPrimaryKeyColumns === 'function'
                        ? t.getPrimaryKeyColumns()
                        : (t.primaryKey ? [t.primaryKey] : []);
                    if (pkCols.length > 0) {
                        if (colNo > 0) {
                            return { handled: true, value: pkCols[colNo - 1] ?? null };
                        }
                        const pkName = t.primaryKeyConstraintName || `${t.name}_pkey`;
                        const schemaName = t.schema ?? 'public';
                        return {
                            handled: true,
                            value: `CREATE UNIQUE INDEX ${pkName} ON ${schemaName}.${t.name} USING btree (${pkCols.join(', ')})`
                        };
                    }
                }
                return { handled: true, value: null };
            }
            const obj = catalog.getObjectByOid?.(indexOid);
            if (obj?.type === 'index') {
                const idx = obj.descriptor;
                if (colNo > 0) {
                    const colName = idx.columns[colNo - 1];
                    if (colName !== null && colName !== undefined) {
                        return { handled: true, value: colName };
                    }
                    return { handled: true, value: idx.expressions?.[colNo - 1]?.sql ?? null };
                }
                return {
                    handled: true,
                    value: formatCreateIndexDefSql(idx)
                };
            }
            return { handled: true, value: null };
        }
        case 'PG_GET_CONSTRAINTDEF': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`pg_get_constraintdef takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            const conOid = requireInteger(args[0], 'PG_GET_CONSTRAINTDEF');
            const decoded = decodeConstraintOid(conOid);
            if (!decoded || !catalog) {
                return { handled: true, value: null };
            }
            const obj = catalog.getObjectByOid?.(decoded.tableOid);
            if (!obj || obj.type !== 'table' || obj.descriptor.isVirtual) {
                return { handled: true, value: null };
            }
            const table = obj.descriptor;
            const tableSchema = table.schema ?? 'public';
            const defs = [];
            const pkCols = typeof table.getPrimaryKeyColumns === 'function'
                ? table.getPrimaryKeyColumns()
                : (table.primaryKey ? [table.primaryKey] : []);
            if (pkCols.length > 0) {
                defs.push(`PRIMARY KEY (${pkCols.join(', ')})`);
            }
            for (const fk of table.foreignKeys || []) {
                const refSchema = fk.refSchema ?? tableSchema;
                const refTarget = refSchema === 'public' ? fk.refTable : `${refSchema}.${fk.refTable}`;
                let sql = `FOREIGN KEY (${fk.columns.join(', ')}) REFERENCES ${refTarget}(${fk.refColumns.join(', ')})`;
                const onUp = String(fk.onUpdate || 'NO ACTION').toUpperCase();
                const onDel = String(fk.onDelete || 'NO ACTION').toUpperCase();
                if (onUp !== 'NO ACTION') sql += ` ON UPDATE ${onUp}`;
                if (onDel !== 'NO ACTION') sql += ` ON DELETE ${onDel}`;
                if (fk.deferrable) {
                    sql += fk.initiallyDeferred ? ' DEFERRABLE INITIALLY DEFERRED' : ' DEFERRABLE';
                }
                defs.push(sql);
            }
            for (const idx of table.indexes.values()) {
                if (!idx.unique) continue;
                defs.push(`UNIQUE (${idx.columns.join(', ')})`);
            }
            for (const chk of table.checkConstraints || []) {
                defs.push(`CHECK (${formatDefaultExpr(chk.expression) ?? ''})`);
            }
            return { handled: true, value: defs[decoded.slot] ?? null };
        }
        case 'PG_GET_VIEWDEF': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`pg_get_viewdef takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            if (!catalog) {
                return { handled: true, value: null };
            }
            const resolved = resolveRelationByOidOrName(catalog, args[0], searchPath);
            if (!resolved) {
                if (typeof args[0] === 'string') {
                    throw new ValidationError(`relation "${args[0]}" does not exist`, '42P01');
                }
                return { handled: true, value: null };
            }
            if (resolved.kind !== 'view') {
                return { handled: true, value: null };
            }
            return { handled: true, value: resolved.descriptor.querySql ?? null };
        }
        case 'PG_TABLE_IS_VISIBLE': {
            if (args.length !== 1) {
                throw new ValidationError(`pg_table_is_visible takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            if (!catalog) {
                return { handled: true, value: false };
            }
            const relid = requireInteger(args[0], 'PG_TABLE_IS_VISIBLE');
            const resolved = resolveRelationByOidOrName(catalog, relid, searchPath);
            if (!resolved) {
                return { handled: true, value: null };
            }
            const effectivePath = searchPath.includes('pg_catalog')
                ? [...searchPath]
                : ['pg_catalog', ...searchPath];
            const targetIdx = effectivePath.indexOf(resolved.schema);
            if (targetIdx === -1) {
                return { handled: true, value: false };
            }
            // Relation is hidden if an earlier schema on search_path defines an object with the same name
            for (let i = 0; i < targetIdx; i++) {
                const earlierSchema = effectivePath[i];
                if (earlierSchema === resolved.schema) continue;
                const sDesc = catalog.getSchema?.(earlierSchema);
                if (!sDesc) continue;
                if (
                    sDesc.tables?.has(resolved.name) ||
                    sDesc.views?.has(resolved.name) ||
                    (catalog.sequences instanceof Map && catalog.sequences.has(`${earlierSchema}.${resolved.name}`))
                ) {
                    return { handled: true, value: false };
                }
            }
            return { handled: true, value: true };
        }
        case 'OBJ_DESCRIPTION': {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`obj_description takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            return { handled: true, value: null };
        }
        case 'COL_DESCRIPTION': {
            if (args.length !== 2) {
                throw new ValidationError(`col_description takes 2 arguments, got ${args.length}`, '42883');
            }
            return { handled: true, value: null };
        }
        case 'PG_RELATION_SIZE':
        case 'PG_TOTAL_RELATION_SIZE': {
            const maxArgs = functionName === 'PG_RELATION_SIZE' ? 2 : 1;
            if (args.length < 1 || args.length > maxArgs) {
                throw new ValidationError(`${functionName.toLowerCase()} takes ${maxArgs === 1 ? '1 argument' : '1 or 2 arguments'}, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            if (!catalog) {
                return { handled: true, value: 0n };
            }
            const resolved = resolveRelationByOidOrName(catalog, args[0], searchPath);
            if (!resolved) {
                if (!isNumeric(args[0])) {
                    throw new ValidationError(`relation "${args[0]}" does not exist`, '42P01');
                }
                return { handled: true, value: null };
            }
            if (resolved.kind === 'view') {
                return { handled: true, value: 0n };
            }
            if (resolved.kind === 'sequence') {
                return { handled: true, value: 8192n };
            }
            if (resolved.kind === 'index') {
                const idx = resolved.descriptor;
                return { handled: true, value: estimateIndexBytes(catalog, resolved.schema, idx.tableName, idx.columns.length) };
            }
            if (resolved.kind === 'pk_index') {
                const tbl = resolved.descriptor;
                const pkCols = typeof tbl.getPrimaryKeyColumns === 'function'
                    ? tbl.getPrimaryKeyColumns()
                    : (tbl.primaryKey ? [tbl.primaryKey] : []);
                return { handled: true, value: estimateIndexBytes(catalog, resolved.schema, tbl.name, Math.max(1, pkCols.length)) };
            }
            const tbl = resolved.descriptor;
            let bytes = estimateTableHeapBytes(catalog, resolved.schema, tbl);
            if (functionName === 'PG_TOTAL_RELATION_SIZE' && !tbl.isVirtual) {
                const pkCols = typeof tbl.getPrimaryKeyColumns === 'function'
                    ? tbl.getPrimaryKeyColumns()
                    : (tbl.primaryKey ? [tbl.primaryKey] : []);
                if (pkCols.length > 0) {
                    bytes += estimateIndexBytes(catalog, resolved.schema, tbl.name, pkCols.length);
                }
                for (const idx of tbl.indexes?.values?.() || []) {
                    bytes += estimateIndexBytes(catalog, resolved.schema, tbl.name, idx.columns.length);
                }
            }
            return { handled: true, value: bytes };
        }
        case 'PG_BACKEND_PID': {
            if (args.length !== 0) {
                throw new ValidationError(`pg_backend_pid takes 0 arguments, got ${args.length}`, '42883');
            }
            return { handled: true, value: session?.backendPid ?? process.pid };
        }
        case 'PG_CANCEL_BACKEND':
        case 'PG_TERMINATE_BACKEND': {
            if (args.length !== 1) {
                throw new ValidationError(`${functionName.toLowerCase()} takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) {
                return { handled: true, value: null };
            }
            const targetPid = requireInteger(args[0], functionName);
            const registry = getSessionRegistry();
            const targetEntry = registry.getSessionEntry(targetPid);
            if (!targetEntry) {
                return { handled: true, value: false };
            }
            const activeRole = getCurrentUser(session);
            const targetRole = targetEntry.session?.currentRole || targetEntry.session?.user || 'postgres';
            const callerIsSuper = typeof catalog?.getRole === 'function'
                ? isSuperuser(catalog, activeRole)
                : activeRole === 'postgres';
            if (!callerIsSuper && activeRole !== targetRole) {
                const verb = functionName === 'PG_CANCEL_BACKEND' ? 'canceled' : 'terminated';
                throw new ValidationError(
                    `must be a member of the role whose ${functionName === 'PG_CANCEL_BACKEND' ? 'query is being' : 'process is being'} ${verb} or member of pg_signal_backend`,
                    '42501'
                );
            }
            if (functionName === 'PG_CANCEL_BACKEND') {
                const controller = targetEntry.session?.activeQueryController;
                if (controller && !controller.signal.aborted) {
                    controller.abort(createUserCancelError());
                }
                return { handled: true, value: true };
            }
            return { handled: true, value: registry.terminateSession(targetPid) };
        }

        // ==================== Non-Blocking Advisory Lock Functions ====================
        case 'PG_TRY_ADVISORY_LOCK':
        case 'PG_TRY_ADVISORY_LOCK_SHARED':
        case 'PG_TRY_ADVISORY_XACT_LOCK':
        case 'PG_TRY_ADVISORY_XACT_LOCK_SHARED': {
            const keyInfo = parseAdvisoryLockArgs(args, functionName);
            if (!keyInfo) {
                return { handled: true, value: null };
            }
            const isXact = functionName.includes('_XACT_');
            const mode = functionName.endsWith('_SHARED') ? 'SHARE' : 'EXCLUSIVE';
            const advCtx = resolveAdvisoryContext(catalog, session, isXact, !isXact);
            const granted = advCtx.lockManager.tryAcquireAdvisoryLock(advCtx.sessionId, keyInfo, mode, {
                isXact,
                txId: advCtx.txId,
                pid: advCtx.pid
            });
            if (granted && advCtx.releaseImmediately) {
                advCtx.lockManager.releaseTransactionAdvisoryLocks(advCtx.txId);
            }
            return { handled: true, value: granted };
        }
        case 'PG_ADVISORY_UNLOCK':
        case 'PG_ADVISORY_UNLOCK_SHARED': {
            const keyInfo = parseAdvisoryLockArgs(args, functionName);
            if (!keyInfo) {
                return { handled: true, value: null };
            }
            const mode = functionName === 'PG_ADVISORY_UNLOCK_SHARED' ? 'SHARE' : 'EXCLUSIVE';
            const advCtx = resolveAdvisoryContext(catalog, session, false, false);
            return { handled: true, value: advCtx.lockManager.releaseAdvisoryLock(advCtx.sessionId, keyInfo, mode) };
        }
        case 'PG_ADVISORY_UNLOCK_ALL': {
            if (args.length !== 0) {
                throw new ValidationError(`pg_advisory_unlock_all takes 0 arguments, got ${args.length}`, '42883');
            }
            const advCtx = resolveAdvisoryContext(catalog, session, false, false);
            advCtx.lockManager.releaseAllSessionAdvisoryLocks(advCtx.sessionId, false);
            return { handled: true, value: null };
        }

        default:
            return { handled: false };
    }
}

/**
 * Evaluates an asynchronous scalar SQL function (`NEXTVAL`, `SETVAL`, `SLEEP`, `PG_SLEEP`).
 * @param {string} functionName - Uppercase SQL function name
 * @param {Array<*>} args - Already-evaluated argument values
 * @param {{ tables?: Object, session?: Object|null }} [ctx={}] - Execution context
 * @returns {Promise<*>}
 */
export async function evaluateAsyncScalarFunction(functionName, args, ctx = {}) {
    const { tables, session } = ctx;
    const catalog = tables?.catalog || null;
    const searchPath = session?.searchPath || ['public'];

    switch (functionName) {
        case 'NEXTVAL': {
            if (args.length !== 1) {
                throw new ValidationError(`nextval takes 1 argument, got ${args.length}`, '42883');
            }
            if (catalog?.getReplicationManager?.()?.isStandby?.() || session?.databaseManager?.isStandby?.()) {
                throw new ValidationError('cannot execute nextval() in a read-only transaction', '25006');
            }
            if (args[0] === null || args[0] === undefined) return null;
            if (!catalog) {
                throw new ValidationError('Catalog unavailable for nextval');
            }
            const seqName = valueToString(args[0]);
            const resolvedSeq = typeof catalog.resolveSequenceKey === 'function'
                ? catalog.resolveSequenceKey(seqName, searchPath)
                : null;
            if (!resolvedSeq) {
                throw new ValidationError(`relation "${seqName}" does not exist`, '42P01');
            }
            assertSequencePrivilege(catalog, resolvedSeq.key, seqName, session, 'USAGE');
            const { key, value } = await catalog.nextval(seqName, searchPath);
            if (session) {
                if (!session.sequenceValues) session.sequenceValues = new Map();
                session.sequenceValues.set(key, value);
                session.lastSequenceValue = value;
            }
            return value;
        }
        case 'SETVAL': {
            if (args.length < 2 || args.length > 3) {
                throw new ValidationError(`setval takes 2 or 3 arguments, got ${args.length}`, '42883');
            }
            if (catalog?.getReplicationManager?.()?.isStandby?.() || session?.databaseManager?.isStandby?.()) {
                throw new ValidationError('cannot execute setval() in a read-only transaction', '25006');
            }
            if (args.some(a => a === null || a === undefined)) return null;
            if (!catalog) {
                throw new ValidationError('Catalog unavailable for setval');
            }
            const seqName = valueToString(args[0]);
            const nextVal = typeof args[1] === 'bigint' ? args[1] : BigInt(requireInteger(args[1], 'SETVAL'));
            let isCalled = true;
            if (args.length === 3) {
                if (typeof args[2] !== 'boolean') {
                    throw new ValidationError('setval third argument must be boolean', '42804');
                }
                isCalled = args[2];
            }
            const resolvedSeq = typeof catalog.resolveSequenceKey === 'function'
                ? catalog.resolveSequenceKey(seqName, searchPath)
                : null;
            if (!resolvedSeq) {
                throw new ValidationError(`relation "${seqName}" does not exist`, '42P01');
            }
            assertSequencePrivilege(catalog, resolvedSeq.key, seqName, session, 'UPDATE');
            const { key, value } = await catalog.setval(seqName, nextVal, isCalled, searchPath);
            if (session && isCalled) {
                if (!session.sequenceValues) session.sequenceValues = new Map();
                session.sequenceValues.set(key, value);
                session.lastSequenceValue = value;
            }
            return value;
        }
        case 'SLEEP':
        case 'PG_SLEEP': {
            if (args.length !== 1) {
                throw new ValidationError(`${functionName} takes 1 argument, got ${args.length}`, '42883');
            }
            if (args[0] === null || args[0] === undefined) return null;
            const seconds = requireNumber(args[0], functionName);
            if (!Number.isFinite(seconds)) {
                throw new ValidationError(`Invalid duration for ${functionName}`, '22023');
            }
            checkCancellation(session);
            if (seconds > 0) {
                const ms = Math.round(seconds * 1000);
                const env = session?._env || defaultRealEnv;
                const signal = session?.activeQueryController?.signal;
                await new Promise((resolve, reject) => {
                    if (signal?.aborted) {
                        reject(signal.reason || createUserCancelError());
                        return;
                    }
                    let timer = null;
                    const onAbort = () => {
                        if (timer) {
                            env.clock.clearTimeout(timer);
                            timer = null;
                        }
                        reject(signal.reason || createUserCancelError());
                    };
                    timer = env.clock.setTimeout(() => {
                        signal?.removeEventListener('abort', onAbort);
                        resolve();
                    }, ms);
                    signal?.addEventListener('abort', onAbort, { once: true });
                });
            }
            return null;
        }
        case 'PG_PROMOTE': {
            if (args.length > 2) {
                throw new ValidationError(`pg_promote takes at most 2 arguments, got ${args.length}`, '42883');
            }
            const user = getCurrentUser(session);
            if (typeof catalog?.getRole === 'function') {
                const role = catalog.getRole(user);
                if (!role?.isSuperuser) {
                    throw new ValidationError('permission denied for function pg_promote', '42501');
                }
            }
            const replMgr = catalog?.getReplicationManager?.();
            if (!replMgr) {
                return false;
            }
            const res = await replMgr.promote();
            return Boolean(res?.promoted);
        }
        case 'PG_ADVISORY_LOCK':
        case 'PG_ADVISORY_LOCK_SHARED':
        case 'PG_ADVISORY_XACT_LOCK':
        case 'PG_ADVISORY_XACT_LOCK_SHARED': {
            const keyInfo = parseAdvisoryLockArgs(args, functionName);
            if (!keyInfo) {
                return null;
            }
            const isXact = functionName.includes('_XACT_');
            const mode = functionName.endsWith('_SHARED') ? 'SHARE' : 'EXCLUSIVE';
            const advCtx = resolveAdvisoryContext(catalog, session, isXact, !isXact);
            const timeoutMs = parseLockTimeoutMs(session?.gucs?.getOrNull?.('lock_timeout'));
            const signal = session?.activeQueryController?.signal ?? null;
            await advCtx.lockManager.acquireAdvisoryLock(advCtx.sessionId, keyInfo, mode, {
                isXact,
                txId: advCtx.txId,
                pid: advCtx.pid,
                timeoutMs,
                signal
            });
            if (advCtx.releaseImmediately) {
                advCtx.lockManager.releaseTransactionAdvisoryLocks(advCtx.txId);
            }
            return null;
        }
        default: {
            const syncRes = evaluateScalarFunction(functionName, args, ctx);
            if (syncRes.handled) return syncRes.value;
            throw new Error(`Unknown function: ${functionName}`);
        }
    }
}
