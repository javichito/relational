import ValidationError from "../../execution-engine/errors/ValidationError.js";

/**
 * BindingContext - Manages scope resolution for identifier binding.
 * 
 * Handles:
 * - Table aliases (e.g., "FROM users u")
 * - Column visibility
 * - CTEs (Common Table Expressions) - valid for future use
 */
export class BindingContext {
    constructor(parent = null) {
        this.parent = parent;
        this.tables = new Map(); // alias -> TableDescriptor
    }

    /**
     * Register a table in the current scope.
     * @param {string} alias - The name to reference the table by (table name or alias)
     * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} table - The table schema
     */
    registerTable(alias, table) {
        const normalizedAlias = alias.toLowerCase();
        if (this.tables.has(normalizedAlias)) {
            throw new ValidationError(`Table name '${alias}' specified more than once`);
        }
        this.tables.set(normalizedAlias, table);
    }

    /**
     * Resolve a table by name/alias.
     * @param {string} name 
     * @returns {import('../../catalog/TableDescriptor.js').TableDescriptor|null}
     */
    resolveTable(name) {
        const normalizedName = name.toLowerCase();
        if (this.tables.has(normalizedName)) {
            return this.tables.get(normalizedName);
        }
        if (this.parent) {
            if (typeof this.parent.resolveTable === 'function') {
                return this.parent.resolveTable(name);
            }
            if (typeof this.parent.getTable === 'function') {
                return this.parent.getTable(name);
            }
        }
        return null;
    }

    /**
     * Resolve a column reference.
     * @param {string} columnName 
     * @param {string|null} tableName - Optional table qualifier
     * @returns {{ table: import('../../catalog/TableDescriptor.js').TableDescriptor, column: import('../../catalog/ColumnDescriptor.js').ColumnDescriptor }}
     */
    resolveColumn(columnName, tableName = null) {
        const normalizedColName = columnName.toLowerCase();

        if (tableName) {
            const table = this.resolveTable(tableName);
            if (!table) {
                throw new ValidationError(`Unknown table: ${tableName}`);
            }
            const column = table.columns.find(c => c.name.toLowerCase() === normalizedColName);
            if (!column) {
                throw new ValidationError(`Unknown column: ${columnName} in table ${tableName}`);
            }
            return { table, column, alias: tableName.toLowerCase() };
        }

        // Unqualified lookup: search all tables in scope
        let match = null;

        for (const [alias, table] of this.tables) {
            const column = table.columns.find(c => c.name.toLowerCase() === normalizedColName);
            if (column) {
                if (match) {
                    throw new ValidationError(`Column reference '${columnName}' is ambiguous`);
                }
                match = { table, column, alias };
            }
        }

        if (match) return match;

        if (this.parent && typeof this.parent.resolveColumn === 'function') {
            return this.parent.resolveColumn(columnName);
        }

        throw new ValidationError(`Unknown column: ${columnName}`);
    }

    /**
     * Get all columns in the current scope, optionally filtered by table alias.
     * Used for SELECT * expansion.
     * @param {string|null} targetTableAlias
     * @returns {Array<{table: string, column: string, dataType: string}>}
     */
    getAllColumns(targetTableAlias = null) {
        const results = [];

        if (targetTableAlias) {
            const normalizedAlias = targetTableAlias.toLowerCase();
            const table = this.tables.get(normalizedAlias);

            if (!table) {
                if (this.parent && typeof this.parent.getAllColumns === 'function') {
                    return this.parent.getAllColumns(targetTableAlias);
                }
                throw new ValidationError(`Unknown table: ${targetTableAlias}`);
            }

            table.columns.forEach(col => {
                results.push({
                    table: normalizedAlias,
                    column: col.name,
                    dataType: col.dataType
                });
            });
            return results;
        }

        // All tables in the current scope
        for (const [alias, table] of this.tables) {
            table.columns.forEach(col => {
                results.push({
                    table: alias,
                    column: col.name,
                    dataType: col.dataType
                });
            });
        }

        return results;
    }
}
