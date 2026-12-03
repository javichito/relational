import ValidationError from "../../execution-engine/errors/ValidationError.js";

/**
 * BindingContext - Manages scope resolution for identifier binding.
 * 
 * Handles:
 * - Table aliases (e.g., "FROM users u")
 * - Column visibility
 * - Scoped CTEs (Common Table Expressions)
 */
export class BindingContext {
    constructor(parent = null) {
        this.parent = parent;
        // Store entries as an array so tables with the same name in different schemas can coexist in scope
        this.tables = [];
        this.cteMap = new Map();
    }

    /**
     * Register a CTE definition in the current scope.
     * @param {string} name - Unqualified CTE name
     * @param {Object} cteEntry - Bound CTE descriptor
     */
    registerCte(name, cteEntry) {
        const normalizedName = name.toLowerCase();
        if (this.cteMap.has(normalizedName)) {
            throw new ValidationError(`WITH query name "${name}" specified more than once`, '42P07');
        }
        this.cteMap.set(normalizedName, cteEntry);
    }

    /**
     * Resolve a CTE definition by unqualified name in this scope or an enclosing BindingContext.
     * @param {string} name - Unqualified CTE name
     * @returns {Object|null}
     */
    resolveCte(name) {
        const normalizedName = name.toLowerCase();
        if (this.cteMap.has(normalizedName)) {
            return this.cteMap.get(normalizedName);
        }
        if (this.parent instanceof BindingContext) {
            return this.parent.resolveCte(name);
        }
        return null;
    }

    /**
     * Register a table in the current scope.
     * @param {string} alias - The name to reference the table by (table name or alias)
     * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} table - The table schema
     * @param {string} [schemaName='public'] - Resolved schema name for the table
     */
    registerTable(alias, table, schemaName = 'public') {
        const normalizedAlias = alias.toLowerCase();
        const normalizedSchema = (schemaName || 'public').toLowerCase();
        const duplicate = this.tables.some(
            entry => entry.alias === normalizedAlias && entry.schema === normalizedSchema
        );
        if (duplicate) {
            throw new ValidationError(`Table name '${alias}' specified more than once`, '42712');
        }
        this.tables.push({ alias: normalizedAlias, schema: normalizedSchema, table });
    }

    /**
     * Find matching table entries in the current scope by alias and optional schema.
     * @param {string} name - Table name or alias
     * @param {string|null} [schemaName=null] - Optional schema qualifier
     * @returns {Array<{ alias: string, schema: string, table: import('../../catalog/TableDescriptor.js').TableDescriptor }>}
     */
    _findMatchingTables(name, schemaName = null) {
        const normalizedName = name.toLowerCase();
        const normalizedSchema = schemaName ? schemaName.toLowerCase() : null;
        return this.tables.filter(
            entry => entry.alias === normalizedName && (!normalizedSchema || entry.schema === normalizedSchema)
        );
    }

    /**
     * Resolve a table by name/alias and optional schema.
     * @param {string} name - Table name or alias
     * @param {string|null} [schemaName=null] - Optional schema qualifier
     * @returns {import('../../catalog/TableDescriptor.js').TableDescriptor|null}
     */
    resolveTable(name, schemaName = null) {
        const matches = this._findMatchingTables(name, schemaName);
        if (matches.length > 1) {
            throw new ValidationError(`Table reference '${name}' is ambiguous`, '42P09');
        }
        if (matches.length === 1) {
            return matches[0].table;
        }
        // Only delegate to parent when it is an enclosing BindingContext (subquery scope), not a Catalog
        if (this.parent instanceof BindingContext) {
            return this.parent.resolveTable(name, schemaName);
        }
        return null;
    }

    /**
     * Resolve a column reference.
     * @param {string} columnName - Column name
     * @param {string|null} [tableName=null] - Optional table qualifier
     * @param {string|null} [schemaName=null] - Optional schema qualifier
     * @returns {{ table: import('../../catalog/TableDescriptor.js').TableDescriptor, column: import('../../catalog/ColumnDescriptor.js').ColumnDescriptor, alias: string, schema: string, outerLevel: number }}
     */
    resolveColumn(columnName, tableName = null, schemaName = null) {
        const normalizedColName = columnName.toLowerCase();

        if (tableName) {
            const matches = this._findMatchingTables(tableName, schemaName);
            if (matches.length > 1) {
                throw new ValidationError(`Table reference '${tableName}' is ambiguous`, '42P09');
            }
            if (matches.length === 1) {
                const { table, alias, schema } = matches[0];
                const column = table.columns.find(c => c.name.toLowerCase() === normalizedColName);
                if (!column) {
                    const qualifiedTable = schemaName ? `${schemaName}.${tableName}` : tableName;
                    throw new ValidationError(`Unknown column: ${columnName} in table ${qualifiedTable}`, '42703');
                }
                return { table, column, alias, schema, outerLevel: 0 };
            }
            if (this.parent instanceof BindingContext) {
                const resolved = this.parent.resolveColumn(columnName, tableName, schemaName);
                return { ...resolved, outerLevel: resolved.outerLevel + 1 };
            }
            const qualifiedTable = schemaName ? `${schemaName}.${tableName}` : tableName;
            throw new ValidationError(`Unknown table: ${qualifiedTable}`, '42P01');
        }

        // Unqualified lookup: search all tables in scope
        let match = null;

        for (const { alias, schema, table } of this.tables) {
            const column = table.columns.find(c => c.name.toLowerCase() === normalizedColName);
            if (column) {
                if (match) {
                    throw new ValidationError(`Column reference '${columnName}' is ambiguous`, '42702');
                }
                match = { table, column, alias, schema, outerLevel: 0 };
            }
        }

        if (match) return match;

        if (this.parent instanceof BindingContext) {
            const resolved = this.parent.resolveColumn(columnName);
            return { ...resolved, outerLevel: resolved.outerLevel + 1 };
        }

        throw new ValidationError(`Unknown column: ${columnName}`, '42703');
    }

    /**
     * Get all columns in the current scope, optionally filtered by table alias and schema.
     * Used for SELECT * expansion.
     * @param {string|null} [targetTableAlias=null] - Optional table alias or name
     * @param {string|null} [targetSchemaName=null] - Optional schema qualifier
     * @returns {Array<{table: string, schema: string, column: string, dataType: string, maxLength: number|null}>}
     */
    getAllColumns(targetTableAlias = null, targetSchemaName = null) {
        const results = [];

        if (targetTableAlias) {
            const matches = this._findMatchingTables(targetTableAlias, targetSchemaName);
            if (matches.length > 1) {
                throw new ValidationError(`Table reference '${targetTableAlias}' is ambiguous`, '42P09');
            }
            if (matches.length === 0) {
                if (this.parent instanceof BindingContext) {
                    return this.parent.getAllColumns(targetTableAlias, targetSchemaName);
                }
                const qualifiedTable = targetSchemaName ? `${targetSchemaName}.${targetTableAlias}` : targetTableAlias;
                throw new ValidationError(`Unknown table: ${qualifiedTable}`, '42P01');
            }

            const { alias, schema, table } = matches[0];
            table.columns.forEach(col => {
                results.push({
                    table: alias,
                    schema,
                    column: col.name,
                    dataType: col.dataType,
                    maxLength: col.maxLength ?? null,
                    precision: col.precision ?? null,
                    scale: col.scale ?? null
                });
            });
            return results;
        }

        // All tables in the current scope
        for (const { alias, schema, table } of this.tables) {
            table.columns.forEach(col => {
                results.push({
                    table: alias,
                    schema,
                    column: col.name,
                    dataType: col.dataType,
                    maxLength: col.maxLength ?? null,
                    precision: col.precision ?? null,
                    scale: col.scale ?? null
                });
            });
        }

        return results;
    }
}
