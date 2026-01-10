import Decimal from 'decimal.js';

Decimal.set({ toExpNeg: -1000, toExpPos: 1000 });

/**
 * Checks if a value is a Decimal instance.
 * @param {*} val - The value to check.
 * @returns {boolean} True if the value is a Decimal instance.
 */
export const isDecimal = (val) => val instanceof Decimal;

/**
 * Checks if a value is numeric (number or Decimal).
 * @param {*} val - The value to check.
 * @returns {boolean} True if the value is a number or Decimal.
 */
export const isNumeric = (val) => typeof val === 'number' || isDecimal(val);

/**
 * Converts a value to its storage representation.
 * Decimals are serialized as { __decimal: "stringValue" } for exact precision.
 * @param {*} val - The value to convert.
 * @returns {*} The storage-safe representation.
 */
export const toStorageValue = (val) => {
    if (isDecimal(val)) {
        return { __decimal: val.toString() };
    }
    return val;
};

/**
 * Converts a storage value back to its runtime representation.
 * Detects { __decimal: "..." } and restores as Decimal instance.
 * @param {*} val - The stored value.
 * @returns {*} The runtime representation.
 */
export const fromStorageValue = (val) => {
    if (val && typeof val === 'object' && '__decimal' in val) {
        return new Decimal(val.__decimal);
    }
    return val;
};

/**
 * Converts a row array's values from storage format.
 * @param {Array} row - The row array from storage.
 * @returns {Array} Row with Decimals restored.
 */
export const fromStorageRow = (row) => {
    if (!Array.isArray(row)) return row;
    return row.map(fromStorageValue);
};

/**
 * Converts a row array's values to storage format.
 * @param {Array} row - The row array to store.
 * @returns {Array} Row with Decimals serialized.
 */
export const toStorageRow = (row) => {
    if (!Array.isArray(row)) return row;
    return row.map(toStorageValue);
};

/**
 * Converts a value to JSON-serializable format for client responses.
 * Decimals are converted to strings to preserve arbitrary precision (PostgreSQL-style).
 * @param {*} val - The value to convert.
 * @returns {*} JSON-serializable representation.
 */
export const toOutputValue = (val) => {
    if (isDecimal(val)) {
        return val.toString();
    }
    return val;
};

/**
 * Determines the type string for a runtime value.
 * @param {*} val - The value to check.
 * @returns {string} Type name for wire protocol.
 */
export const getValueType = (val) => {
    if (val === null || val === undefined) return 'NULL';
    if (isDecimal(val)) return 'NUMERIC';
    if (typeof val === 'number') return 'INTEGER';
    if (typeof val === 'boolean') return 'BOOLEAN';
    if (typeof val === 'string') return 'STRING';
    return 'UNKNOWN';
};

/**
 * Compares two values, handling Decimal types correctly.
 * Returns -1 if a < b, 0 if a === b, 1 if a > b.
 * @param {*} a - First value.
 * @param {*} b - Second value.
 * @returns {number} Comparison result.
 */
export const compareValues = (a, b) => {
    // Handle Decimal comparisons using Decimal.js methods
    if (isDecimal(a) || isDecimal(b)) {
        const decA = isDecimal(a) ? a : new Decimal(a);
        const decB = isDecimal(b) ? b : new Decimal(b);
        if (decA.lt(decB)) return -1;
        if (decA.gt(decB)) return 1;
        return 0;
    }
    // Standard JavaScript comparison for other types
    if (a < b) return -1;
    if (a > b) return 1;
    return 0;
};

export { Decimal };
