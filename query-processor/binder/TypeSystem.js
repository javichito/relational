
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

    return false;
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

    // Scalar functions compatibility
    if (name === 'VERSION' || name === 'CURRENT_SETTING' || name === 'PG_GET_USERBYID' || name === 'CURRENT_DATABASE') return 'TEXT';

    return 'ANY';
}
