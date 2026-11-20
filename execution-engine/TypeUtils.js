/**
 * Type classification utilities for SQL data types.
 * These operate on type NAME strings (e.g., 'INTEGER', 'BIGINT'),
 * not runtime values. For runtime value checks, see ValueUtils.js.
 */

export const NUMERIC_TYPES = new Set([
    'INTEGER', 'INT', 'SMALLINT', 'BIGINT', 'NUMBER',
    'NUMERIC', 'DECIMAL', 'REAL', 'DOUBLE PRECISION', 'FLOAT', 'FLOAT4', 'FLOAT8', 'DOUBLE'
]);

export const TEMPORAL_TYPES = new Set([
    'DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'INTERVAL'
]);

export const TEXT_TYPES = new Set([
    'STRING', 'TEXT', 'VARCHAR', 'CHAR'
]);

/**
 * Checks if a type name is a numeric type.
 * @param {string} typeName - The SQL type name
 * @returns {boolean}
 */
export const isNumericType = (typeName) => NUMERIC_TYPES.has(typeName);

/**
 * Checks if a type name is a temporal type.
 * @param {string} typeName - The SQL type name
 * @returns {boolean}
 */
export const isTemporalType = (typeName) => TEMPORAL_TYPES.has(typeName);

/**
 * Checks if a type name is a text type.
 * @param {string} typeName - The SQL type name
 * @returns {boolean}
 */
export const isTextType = (typeName) => TEXT_TYPES.has(typeName);

/**
 * Normalizes a type name to a canonical form for equality comparison.
 * All numeric types -> 'NUMERIC', all text types -> 'TEXT', others unchanged.
 * @param {string} typeName - The SQL type name
 * @returns {string} - The normalized type name
 */
export const normalizeTypeName = (typeName) => {
    if (NUMERIC_TYPES.has(typeName)) return 'NUMERIC';
    if (TEXT_TYPES.has(typeName)) return 'TEXT';
    return typeName;
};
