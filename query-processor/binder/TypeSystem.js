
/**
 * Centralized Type System for the Query Processor.
 * Handles type categories, compatibility, and return type inference.
 */

export const TypeCategories = {
    NUMERIC: ['INTEGER', 'SMALLINT', 'BIGINT', 'REAL', 'DOUBLE PRECISION', 'FLOAT', 'FLOAT4', 'FLOAT8', 'DOUBLE', 'NUMERIC', 'DECIMAL', 'INT'],
    STRING: ['VARCHAR', 'TEXT', 'STRING', 'BPCHAR', 'CHAR', 'CHARACTER', 'CHARACTER VARYING'],
    TEMPORAL: ['DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'INTERVAL'],
    BOOLEAN: ['BOOLEAN']
};

/**
 * Checks if a type belongs to a specific category.
 */
export const isNumeric = (type) => TypeCategories.NUMERIC.includes(type?.toUpperCase());
export const isText = (type) => TypeCategories.STRING.includes(type?.toUpperCase());
export const isTemporal = (type) => TypeCategories.TEMPORAL.includes(type?.toUpperCase());
export const isBoolean = (type) => TypeCategories.BOOLEAN.includes(type?.toUpperCase());

/** @param {string|null|undefined} type @returns {boolean} */
export const isUuid = (type) => type?.toUpperCase() === 'UUID';

/** @param {string|null|undefined} type @returns {boolean} */
export const isBytea = (type) => type?.toUpperCase() === 'BYTEA';

/** @param {string|null|undefined} type @returns {boolean} */
export const isJson = (type) => {
    const u = type?.toUpperCase();
    return u === 'JSON' || u === 'JSONB';
};

/**
 * Type guard checking whether a SQL type name refers to a built-in scalar or typed array type.
 * Custom user-defined types (such as schema-qualified `ENUM`s like `public.mood`) return false.
 * @param {string|null|undefined} type - SQL type name
 * @returns {boolean}
 */
export const isBuiltinType = (type) => {
    if (!type || typeof type !== 'string') return false;
    const upper = type.trim().toUpperCase();
    if (upper.endsWith('[]')) {
        return isBuiltinType(upper.slice(0, -2).trim());
    }
    return (
        TypeCategories.NUMERIC.includes(upper) ||
        TypeCategories.STRING.includes(upper) ||
        TypeCategories.TEMPORAL.includes(upper) ||
        TypeCategories.BOOLEAN.includes(upper) ||
        ['UUID', 'BYTEA', 'JSON', 'JSONB', 'ANY', 'NULL', 'UNKNOWN', 'VOID', 'SERIAL', 'BIGSERIAL', 'SMALLSERIAL', 'REGCLASS'].includes(upper)
    );
};

/**
 * Type guard checking whether a canonical SQL type name represents a user-defined enum (`schema.name`).
 * @param {string|null|undefined} type - SQL type name
 * @returns {boolean}
 */
export const isEnumTypeName = (type) => {
    if (!type || typeof type !== 'string') return false;
    const trimmed = type.trim();
    return !isArrayType(trimmed) && !isBuiltinType(trimmed);
};

/** @param {string|null|undefined} type @returns {boolean} */
export const isArrayType = (type) => typeof type === 'string' && type.trim().endsWith('[]');

/**
 * Extracts the element type name from an array SQL type (`INTEGER[]` -> `INTEGER`).
 * @param {string|null|undefined} type - Array SQL type name
 * @returns {string|null}
 */
export const getArrayElementType = (type) => {
    if (!isArrayType(type)) return null;
    return type.trim().slice(0, -2).trim().toUpperCase();
};

/**
 * Wraps an element SQL type name into its corresponding array type (`INTEGER` -> `INTEGER[]`).
 * @param {string|null|undefined} elemType - Element SQL type name
 * @returns {string}
 */
export const makeArrayType = (elemType) => `${(elemType || 'ANY').toUpperCase()}[]`;

const DATE_TIMESTAMP_TYPES = new Set(['DATE', 'TIMESTAMP', 'TIMESTAMPTZ']);
const INTEGER_DAY_OFFSET_TYPES = new Set(['INTEGER', 'INT', 'SMALLINT', 'BIGINT']);

/**
 * Checks whether two temporal SQL type names can be directly compared (identical type,
 * or any pair across DATE, TIMESTAMP, and TIMESTAMPTZ per PostgreSQL widening semantics).
 * @param {string} leftType
 * @param {string} rightType
 * @returns {boolean}
 */
export function isComparableTemporalPair(leftType, rightType) {
    if (!leftType || !rightType) return false;
    const l = leftType.toUpperCase();
    const r = rightType.toUpperCase();
    if (!isTemporal(l) || !isTemporal(r)) return false;
    if (l === r) return true;
    return DATE_TIMESTAMP_TYPES.has(l) && DATE_TIMESTAMP_TYPES.has(r);
}

/**
 * Resolves the result SQL data type for temporal addition or subtraction.
 * Returns `null` when the operand types do not form a valid temporal `+`/`-` combination.
 * @param {string} operator - Binary operator (`+`, `-`, `PLUS`, `MINUS`)
 * @param {string|null|undefined} leftType - Left operand SQL type
 * @param {string|null|undefined} rightType - Right operand SQL type
 * @returns {string|null} Resulting SQL type, or `null` if invalid
 */
export function resolveTemporalArithmeticType(operator, leftType, rightType) {
    const isPlus = operator === '+' || operator === 'PLUS';
    const isMinus = operator === '-' || operator === 'MINUS';
    if (!isPlus && !isMinus) return null;

    const l = leftType ? leftType.toUpperCase() : 'UNKNOWN';
    const r = rightType ? rightType.toUpperCase() : 'UNKNOWN';
    const lUnknown = l === 'NULL' || l === 'UNKNOWN';
    const rUnknown = r === 'NULL' || r === 'UNKNOWN';

    if (lUnknown && rUnknown) return 'UNKNOWN';
    if (lUnknown) {
        if (r === 'INTERVAL') return 'UNKNOWN';
        if (r === 'DATE' && isPlus) return 'DATE';
        return isTemporal(r) ? r : null;
    }
    if (rUnknown) {
        if (l === 'DATE') return 'UNKNOWN';
        return isTemporal(l) ? l : null;
    }

    if (l === 'INTERVAL' && r === 'INTERVAL') return 'INTERVAL';
    if (isPlus && l === 'INTERVAL' && ['DATE', 'TIMESTAMP', 'TIMESTAMPTZ', 'TIME'].includes(r)) {
        return r === 'DATE' ? 'TIMESTAMP' : r;
    }
    if (['DATE', 'TIMESTAMP', 'TIMESTAMPTZ', 'TIME'].includes(l) && r === 'INTERVAL') {
        return l === 'DATE' ? 'TIMESTAMP' : l;
    }
    if (l === 'DATE' && INTEGER_DAY_OFFSET_TYPES.has(r)) return 'DATE';
    if (isPlus && INTEGER_DAY_OFFSET_TYPES.has(l) && r === 'DATE') return 'DATE';
    if (isMinus && l === 'DATE' && r === 'DATE') return 'INTEGER';
    if (isMinus && ['TIMESTAMP', 'TIMESTAMPTZ'].includes(l) && ['TIMESTAMP', 'TIMESTAMPTZ'].includes(r)) {
        return 'INTERVAL';
    }
    return null;
}

/**
 * Checks if two types are compatible for assignment or comparison.
 * @param {string} targetType 
 * @param {string} sourceType 
 * @returns {boolean}
 */
export function isCompatible(targetType, sourceType) {
    if (!targetType || !sourceType) return true;

    const target = targetType.toUpperCase();
    const source = sourceType.toUpperCase();

    if (target === source) return true;
    if (target === 'ANY' || target === 'NULL' || target === 'UNKNOWN' || source === 'NULL' || source === 'UNKNOWN') return true;

    // Numeric vs Numeric
    if (isNumeric(target) && isNumeric(source)) return true;

    // String vs String
    if (isText(target) && isText(source)) return true;

    // String to Numeric (Implicit Cast)
    if (isNumeric(target) && isText(source)) return true;

    // String to Temporal (Implicit Cast)
    if (isTemporal(target) && isText(source)) return true;

    // Extended core types: UUID, BYTEA, JSON/JSONB, ENUM, and typed ARRAY compatibility
    if ((isUuid(target) || isBytea(target) || isJson(target) || isArrayType(target)) && isText(source)) {
        return true;
    }
    // Untyped string literals ('STRING') coerce implicitly to user-defined enums; typed TEXT columns require explicit CAST
    if (isEnumTypeName(target) && source === 'STRING') {
        return true;
    }
    if ((target === 'JSON' || target === 'JSONB') && (source === 'JSON' || source === 'JSONB')) {
        return true;
    }
    if (isArrayType(target) && isArrayType(source)) {
        const te = getArrayElementType(target);
        const se = getArrayElementType(source);
        if (se === 'ANY' || te === 'ANY' || se === 'NULL' || se === 'UNKNOWN') return true;
        return isCompatible(te, se);
    }

    // TIMESTAMP <-> TIMESTAMPTZ and DATE -> TIMESTAMP/TIMESTAMPTZ compatibility (PostgreSQL semantics)
    if (
        (target === 'TIMESTAMP' && source === 'TIMESTAMPTZ') ||
        (target === 'TIMESTAMPTZ' && source === 'TIMESTAMP') ||
        ((target === 'TIMESTAMP' || target === 'TIMESTAMPTZ') && source === 'DATE')
    ) {
        return true;
    }

    return false;
}

/**
 * Checks whether a value of `sourceType` can be assigned to a column of `targetType`
 * in INSERT, UPDATE, or DEFAULT contexts (PostgreSQL assignment cast semantics).
 * Allows scalar/temporal-to-text assignment casts without relaxing comparison compatibility.
 * @param {string} targetType - Target column SQL type
 * @param {string} sourceType - Source expression SQL type
 * @returns {boolean}
 */
export function isAssignable(targetType, sourceType) {
    if (isCompatible(targetType, sourceType)) {
        return true;
    }
    if (!targetType || !sourceType) return true;
    const target = targetType.toUpperCase();
    const source = sourceType.toUpperCase();
    if (isArrayType(target) && isArrayType(source)) {
        const te = getArrayElementType(target);
        const se = getArrayElementType(source);
        if (se === 'ANY' || te === 'ANY' || se === 'NULL' || se === 'UNKNOWN') return true;
        return isAssignable(te, se);
    }
    return isText(target) && (
        isNumeric(source) || isBoolean(source) || isTemporal(source) ||
        isUuid(source) || isBytea(source) || isJson(source) || isArrayType(source) || isEnumTypeName(source)
    );
}

/**
 * Checks whether two bound expression SQL types share the same canonical hash-equality
 * domain (`serializeKeyValue`) so hash join / semi-join / anti-join matching agrees
 * with runtime `evaluateExpression` equality semantics.
 *
 * @param {string|null|undefined} leftType
 * @param {string|null|undefined} rightType
 * @returns {boolean}
 */
export function areHashKeyTypesCompatible(leftType, rightType) {
    if (!leftType || !rightType) return true;
    const l = leftType.toUpperCase();
    const r = rightType.toUpperCase();
    if (l === r) return true;
    if (l === 'ANY' || r === 'ANY' || l === 'UNKNOWN' || r === 'UNKNOWN' || l === 'NULL' || r === 'NULL') {
        return true;
    }
    if (isNumeric(l) && isNumeric(r)) return true;
    if (isText(l) && isText(r)) return true;
    if (isBoolean(l) && isBoolean(r)) return true;
    return false;
}

/**
 * Infers the return type of a function based on its name and arguments.
 */
export function inferFunctionReturnType(funcName, argTypes = []) {
    const name = funcName.toUpperCase();

    // Aggregates
    if (name === 'COUNT') return 'INTEGER';
    if (['AVG', 'SUM', 'STDDEV', 'STDDEV_SAMP', 'STDDEV_POP', 'VARIANCE', 'VAR_SAMP', 'VAR_POP'].includes(name)) {
        return 'NUMERIC';
    }
    if (['MIN', 'MAX'].includes(name)) return argTypes[0] || 'ANY';
    if (name === 'STRING_AGG') return 'TEXT';
    if (name === 'ARRAY_AGG') {
        const rawElem = argTypes[0];
        if (!rawElem || rawElem === 'NULL' || rawElem === 'UNKNOWN' || rawElem === 'ANY') {
            return 'ANY[]';
        }
        const elemType = rawElem.toUpperCase() === 'STRING' ? 'TEXT' : rawElem;
        return makeArrayType(elemType);
    }
    if (name === 'JSON_AGG' || name === 'JSON_OBJECT_AGG') return 'JSON';
    if (name === 'JSONB_AGG' || name === 'JSONB_OBJECT_AGG') return 'JSONB';
    if (['BOOL_AND', 'EVERY', 'BOOL_OR'].includes(name)) return 'BOOLEAN';

    // Math
    if (name === 'ABS') return argTypes[0] || 'ANY';
    if (name === 'MOD') {
        const [left, right] = argTypes;
        if (left === 'NUMERIC' || left === 'DECIMAL' || right === 'NUMERIC' || right === 'DECIMAL') {
            return 'NUMERIC';
        }
        return 'INTEGER';
    }
    if (['ROUND', 'CEIL', 'CEILING', 'FLOOR', 'TRUNC', 'TRUNCATE'].includes(name)) return 'NUMERIC';
    if (['POWER', 'POW', 'SQRT', 'RANDOM', 'LN', 'LOG'].includes(name)) return 'DOUBLE PRECISION';
    if (name === 'SIGN') return 'INTEGER';

    // String
    if ([
        'CONCAT', 'CONCAT_WS', 'MD5', 'SUBSTR', 'SUBSTRING',
        'TRIM', 'BTRIM', 'LTRIM', 'RTRIM', 'REPLACE',
        'LEFT', 'RIGHT', 'LPAD', 'RPAD', 'REPEAT', 'REVERSE',
        'SPLIT_PART', 'INITCAP', 'UPPER', 'LOWER'
    ].includes(name)) {
        return 'TEXT';
    }
    if (['ASCII', 'POSITION', 'STRPOS', 'LENGTH', 'CHAR_LENGTH', 'CHARACTER_LENGTH'].includes(name)) {
        return 'INTEGER';
    }

    // Temporal & Utility
    if (name === 'CURRENT_TIMESTAMP' || name === 'NOW') return 'TIMESTAMPTZ';
    if (name === 'TO_TIMESTAMP') return 'TIMESTAMP';
    if (name === 'CURRENT_DATE' || name === 'TO_DATE') return 'DATE';
    if (name === 'CURRENT_TIME') return 'TIME';
    if (name === 'EXTRACT' || name === 'DATE_PART') return 'DOUBLE PRECISION';
    if (name === 'DATE_TRUNC') return argTypes[1]?.toUpperCase() === 'TIMESTAMPTZ' ? 'TIMESTAMPTZ' : 'TIMESTAMP';
    if (name === 'AGE') return 'INTERVAL';
    if (name === 'SLEEP' || name === 'PG_SLEEP') return 'TEXT';

    // Sequences
    if (['NEXTVAL', 'CURRVAL', 'SETVAL', 'LASTVAL'].includes(name)) return 'BIGINT';
    if (name === 'PG_GET_SERIAL_SEQUENCE' || name === 'PG_NOTIFY') return 'TEXT';

    // Conditional
    if (name === 'GREATEST' || name === 'LEAST') {
        return argTypes.find(t => t && t !== 'NULL' && t !== 'UNKNOWN') || 'ANY';
    }

    // Session & metadata
    if ([
        'VERSION', 'CURRENT_SETTING', 'PG_GET_USERBYID',
        'CURRENT_DATABASE', 'CURRENT_SCHEMA', 'CURRENT_SCHEMAS',
        'CURRENT_USER', 'SESSION_USER',
        'FORMAT_TYPE', 'PG_GET_EXPR', 'PG_GET_INDEXDEF',
        'PG_GET_CONSTRAINTDEF', 'PG_GET_VIEWDEF',
        'OBJ_DESCRIPTION', 'COL_DESCRIPTION'
    ].includes(name)) {
        return 'TEXT';
    }
    if (['PG_TABLE_IS_VISIBLE', 'PG_CANCEL_BACKEND', 'PG_TERMINATE_BACKEND'].includes(name)) {
        return 'BOOLEAN';
    }
    if (name === 'PG_BACKEND_PID') {
        return 'INTEGER';
    }
    if (name === 'PG_RELATION_SIZE' || name === 'PG_TOTAL_RELATION_SIZE') {
        return 'BIGINT';
    }

    // Advisory locks
    if ([
        'PG_TRY_ADVISORY_LOCK', 'PG_TRY_ADVISORY_LOCK_SHARED',
        'PG_TRY_ADVISORY_XACT_LOCK', 'PG_TRY_ADVISORY_XACT_LOCK_SHARED',
        'PG_ADVISORY_UNLOCK', 'PG_ADVISORY_UNLOCK_SHARED'
    ].includes(name)) {
        return 'BOOLEAN';
    }
    if ([
        'PG_ADVISORY_LOCK', 'PG_ADVISORY_LOCK_SHARED',
        'PG_ADVISORY_XACT_LOCK', 'PG_ADVISORY_XACT_LOCK_SHARED',
        'PG_ADVISORY_UNLOCK_ALL'
    ].includes(name)) {
        return 'TEXT';
    }

    // UUID
    if (name === 'GEN_RANDOM_UUID') return 'UUID';

    // BYTEA
    if (name === 'OCTET_LENGTH' || name === 'GET_BYTE') return 'INTEGER';
    if (name === 'ENCODE') return 'TEXT';
    if (name === 'DECODE') return 'BYTEA';

    // JSON / JSONB
    if (name === 'JSON_TYPEOF' || name === 'JSONB_TYPEOF') return 'TEXT';
    if (name === 'JSON_ARRAY_LENGTH' || name === 'JSONB_ARRAY_LENGTH') return 'INTEGER';
    if (name === 'TO_JSON') return 'JSON';
    if (['TO_JSONB', 'JSONB_BUILD_OBJECT', 'JSONB_BUILD_ARRAY', 'JSONB_STRIP_NULLS'].includes(name)) return 'JSONB';

    // ARRAY
    if (['CARDINALITY', 'ARRAY_LENGTH', 'ARRAY_POSITION'].includes(name)) return 'INTEGER';
    if (name === 'ARRAY_TO_STRING') return 'TEXT';
    if (name === 'STRING_TO_ARRAY') return 'TEXT[]';
    if (name === 'ARRAY_APPEND' || name === 'ARRAY_PREPEND' || name === 'ARRAY_REMOVE') {
        const arrType = argTypes[0];
        if (isArrayType(arrType)) return arrType.toUpperCase();
        const elemType = argTypes[1];
        return elemType && elemType !== 'NULL' && elemType !== 'UNKNOWN' ? makeArrayType(elemType) : 'ANY[]';
    }
    if (name === 'ARRAY_CAT') {
        if (isArrayType(argTypes[0]) && getArrayElementType(argTypes[0]) !== 'ANY') return argTypes[0].toUpperCase();
        if (isArrayType(argTypes[1])) return argTypes[1].toUpperCase();
        return 'ANY[]';
    }

    // Streaming Replication / WAL Inspection / Admin Control
    if (name === 'PG_IS_IN_RECOVERY' || name === 'PG_PROMOTE' || name === 'PG_RELOAD_CONF') return 'BOOLEAN';
    if (name === 'PG_CURRENT_WAL_LSN' || name === 'PG_LAST_WAL_RECEIVE_LSN' || name === 'PG_LAST_WAL_REPLAY_LSN') return 'TEXT';
    if (name === 'PG_WAL_LSN_DIFF') return 'BIGINT';

    return 'ANY';
}

/**
 * Infers the PostgreSQL-compatible SQL return type of a window function call.
 * Ranking functions and window `COUNT` return `BIGINT`; `SUM`/`AVG` return `NUMERIC`;
 * navigation functions and `MIN`/`MAX` preserve their argument type.
 * @param {string} funcName - Window function name
 * @param {Array<string|null|undefined>} [argTypes=[]] - Bound argument SQL types
 * @returns {string}
 */
export function inferWindowFunctionReturnType(funcName, argTypes = []) {
    const name = funcName.toUpperCase();
    if (['ROW_NUMBER', 'RANK', 'DENSE_RANK', 'NTILE', 'COUNT'].includes(name)) {
        return 'BIGINT';
    }
    if (name === 'SUM' || name === 'AVG') {
        return 'NUMERIC';
    }
    if (['MIN', 'MAX', 'FIRST_VALUE', 'LAST_VALUE', 'NTH_VALUE'].includes(name)) {
        return argTypes[0] || 'ANY';
    }
    if (name === 'LAG' || name === 'LEAD') {
        return argTypes.find(t => t && t !== 'NULL' && t !== 'UNKNOWN' && t !== 'ANY') || argTypes[0] || 'ANY';
    }
    return 'ANY';
}

/**
 * Resolves the result type of `expr AT TIME ZONE tz`.
 * `TIMESTAMP`/`DATE` -> `TIMESTAMPTZ`; `TIMESTAMPTZ`/string/unknown -> `TIMESTAMP`.
 * Returns `null` when the operand type does not support `AT TIME ZONE`.
 * @param {string|null|undefined} sourceType - Bound data type of the left operand
 * @returns {string|null}
 */
export function resolveAtTimeZoneType(sourceType) {
    const upper = (sourceType || '').toUpperCase();
    if (upper === 'TIMESTAMP' || upper === 'DATE' || !upper || upper === 'NULL') {
        return 'TIMESTAMPTZ';
    }
    if (upper === 'TIMESTAMPTZ' || upper === 'UNKNOWN' || upper === 'ANY' || TypeCategories.STRING.includes(upper)) {
        return 'TIMESTAMP';
    }
    return null;
}
