/**
 * Recursively collects all referenced column names from an unbound expression AST
 * (e.g. CHECK constraint expressions).
 * @param {Object|null|undefined} node - Expression AST node
 * @param {Set<string>} [out=new Set()] - Accumulator set of lowercase column names
 * @returns {Set<string>}
 */
export function collectColumnRefsInExpr(node, out = new Set()) {
    if (!node || typeof node !== 'object') {
        return out;
    }
    if (Array.isArray(node)) {
        for (const item of node) {
            collectColumnRefsInExpr(item, out);
        }
        return out;
    }
    if (node.type === 'IDENTIFIER' && typeof node.value === 'string') {
        out.add(node.value);
        return out;
    }
    if (node.type === 'SCOPED_IDENTIFIER' && typeof node.attribute === 'string' && node.attribute !== '*') {
        out.add(node.attribute);
        return out;
    }
    if (node.type === 'BoundColumn' && typeof node.column === 'string') {
        out.add(node.column);
        return out;
    }
    for (const [key, val] of Object.entries(node)) {
        if (key === '_boundExpr') continue;
        if (val && typeof val === 'object') {
            collectColumnRefsInExpr(val, out);
        }
    }
    return out;
}

/**
 * Returns a deep-cloned expression AST with all references to `oldColumnName`
 * renamed to `newColumnName`, clearing any cached bound expression.
 * @param {Object|null|undefined} node - Expression AST node
 * @param {string} oldColumnName - Existing column name
 * @param {string} newColumnName - New column name
 * @returns {*}
 */
export function renameColumnInExpr(node, oldColumnName, newColumnName) {
    if (node === null || node === undefined || typeof node !== 'object') {
        return node;
    }
    if (Array.isArray(node)) {
        return node.map(item => renameColumnInExpr(item, oldColumnName, newColumnName));
    }
    if (node.type === 'IDENTIFIER' && node.value === oldColumnName) {
        return { ...node, value: newColumnName };
    }
    if (node.type === 'SCOPED_IDENTIFIER' && node.attribute === oldColumnName) {
        return { ...node, attribute: newColumnName };
    }
    if (node.type === 'BoundColumn' && node.column === oldColumnName) {
        return { ...node, column: newColumnName };
    }
    const out = {};
    for (const [key, val] of Object.entries(node)) {
        if (key === '_boundExpr') continue;
        out[key] = renameColumnInExpr(val, oldColumnName, newColumnName);
    }
    return out;
}

/**
 * Returns a deep-cloned expression AST with all `SCOPED_IDENTIFIER` table references
 * matching `oldTableName` renamed to `newTableName`, clearing any cached bound expression.
 * @param {Object|null|undefined} node - Expression AST node
 * @param {string} oldTableName - Existing table name
 * @param {string} newTableName - New table name
 * @returns {*}
 */
export function renameTableInExpr(node, oldTableName, newTableName) {
    if (node === null || node === undefined || typeof node !== 'object') {
        return node;
    }
    if (Array.isArray(node)) {
        return node.map(item => renameTableInExpr(item, oldTableName, newTableName));
    }
    if (node.type === 'SCOPED_IDENTIFIER' && node.table === oldTableName) {
        return { ...node, table: newTableName };
    }
    if (node.type === 'BoundColumn' && node.table === oldTableName) {
        return { ...node, table: newTableName };
    }
    const out = {};
    for (const [key, val] of Object.entries(node)) {
        if (key === '_boundExpr') continue;
        out[key] = renameTableInExpr(val, oldTableName, newTableName);
    }
    return out;
}
