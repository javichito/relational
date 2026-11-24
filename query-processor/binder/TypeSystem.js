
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
    return isText(target) && (isNumeric(source) || isBoolean(source) || isTemporal(source));
}

/**
 * Infers the return type of a function based on its name and arguments.
 */
export function inferFunctionReturnType(funcName, argTypes = []) {
    const name = funcName.toUpperCase();

    // Aggregates
    if (name === 'COUNT') return 'INTEGER';
    if (name === 'AVG' || name === 'SUM') return 'NUMERIC';
    if (['MIN', 'MAX'].includes(name)) return argTypes[0] || 'ANY';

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
    if (name === 'CURRENT_TIMESTAMP' || name === 'NOW' || name === 'TO_TIMESTAMP') return 'TIMESTAMP';
    if (name === 'CURRENT_DATE' || name === 'TO_DATE') return 'DATE';
    if (name === 'CURRENT_TIME') return 'TIME';
    if (name === 'EXTRACT' || name === 'DATE_PART') return 'DOUBLE PRECISION';
    if (name === 'DATE_TRUNC') return argTypes[1]?.toUpperCase() === 'TIMESTAMPTZ' ? 'TIMESTAMPTZ' : 'TIMESTAMP';
    if (name === 'AGE') return 'INTERVAL';
    if (name === 'SLEEP' || name === 'PG_SLEEP') return 'TEXT';

    // Sequences
    if (['NEXTVAL', 'CURRVAL', 'SETVAL'].includes(name)) return 'BIGINT';
    if (name === 'PG_GET_SERIAL_SEQUENCE') return 'TEXT';

    // Conditional
    if (name === 'GREATEST' || name === 'LEAST') {
        return argTypes.find(t => t && t !== 'NULL' && t !== 'UNKNOWN') || 'ANY';
    }

    // Session & metadata
    if ([
        'VERSION', 'CURRENT_SETTING', 'PG_GET_USERBYID',
        'CURRENT_DATABASE', 'CURRENT_SCHEMA', 'CURRENT_SCHEMAS',
        'CURRENT_USER', 'SESSION_USER'
    ].includes(name)) {
        return 'TEXT';
    }

    return 'ANY';
}
