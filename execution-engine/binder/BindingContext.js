import ValidationError from "../errors/ValidationError.js";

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
        if (this.tables.has(alias)) {
            throw new ValidationError(`Table name '${alias}' specified more than once`);
        }
        this.tables.set(alias, table);
    }

    /**
     * Resolve a table by name/alias.
     * @param {string} name 
     * @returns {import('../../catalog/TableDescriptor.js').TableDescriptor|null}
     */
    resolveTable(name) {
        if (this.tables.has(name)) {
            return this.tables.get(name);
        }
        if (this.parent) {
            return this.parent.resolveTable(name);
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
        if (tableName) {
            const table = this.resolveTable(tableName);
            if (!table) {
                throw new ValidationError(`Unknown table: ${tableName}`);
            }
            const column = table.columns.find(c => c.name === columnName);
            if (!column) {
                throw new ValidationError(`Unknown column: ${columnName} in table ${tableName}`);
            }
            return { table, column };
        }

        // Unqualified lookup: search all tables in scope
        let match = null;

        for (const table of this.tables.values()) {
            const column = table.columns.find(c => c.name === columnName);
            if (column) {
                if (match) {
                    throw new ValidationError(`Column reference '${columnName}' is ambiguous`);
                }
                match = { table, column };
            }
        }

        if (match) return match;

        if (this.parent) {
            return this.parent.resolveColumn(columnName);
        }

        throw new ValidationError(`Unknown column: ${columnName}`);
    }
}
