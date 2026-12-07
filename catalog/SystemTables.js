import { ConstraintDescriptor } from './ConstraintDescriptor.js';
import { formatColumnTypeDisplay } from './ColumnDescriptor.js';
import { formatIndexColumnsDisplay } from './IndexDescriptor.js';

/**
 * SystemTables - Virtual table provider for schema introspection.
 *
 * Generates introspection results from Catalog state on-demand.
 * All methods are pure reads with zero side effects.
 */
export class SystemTables {
    /**
     * List user tables across all schemas.
     * @param {import('./Catalog.js').Catalog} catalog
     * @param {((schema: Object, table: Object) => boolean)|null} [isTableVisible=null] - Optional RBAC visibility predicate
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getTablesList(catalog, isTableVisible = null) {
        const rows = [];
        for (const schemaName of catalog.listSchemas().sort()) {
            const schema = isTableVisible ? catalog.getSchema(schemaName) : null;
            for (const tableName of catalog.listTables(schemaName).sort()) {
                if (isTableVisible) {
                    const table = catalog.resolveTable(schemaName, tableName);
                    if (!schema || !table || !isTableVisible(schema, table)) {
                        continue;
                    }
                }
                rows.push([schemaName, tableName]);
            }
        }
        return {
            rows,
            columnNames: ['schema_name', 'table_name'],
            columnTypes: ['TEXT', 'TEXT']
        };
    }

    /**
     * List columns for a given table.
     * @param {import('./Catalog.js').Catalog} catalog
     * @param {string} tableName - Table name, optionally schema-qualified (e.g. 'schema.table')
     * @param {string} [schemaName='public'] - Default schema name
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getColumnsList(catalog, tableName, schemaName = 'public') {
        let schema = schemaName;
        let tableOnly = tableName;
        if (tableName.includes('.')) {
            const parts = tableName.split('.');
            schema = parts[0];
            tableOnly = parts[1];
        }

        const table = catalog.resolveTable(schema, tableOnly);
        if (!table) return null;

        const rows = table.columns.map((col, idx) => [
            idx + 1,
            col.name,
            formatColumnTypeDisplay(col),
            col.notNull || col.primaryKey ? 'YES' : 'NO',
            col.primaryKey ? 'YES' : 'NO'
        ]);

        return {
            rows,
            columnNames: ['ordinal_position', 'column_name', 'data_type', 'is_not_null', 'is_primary_key'],
            columnTypes: ['INTEGER', 'TEXT', 'TEXT', 'TEXT', 'TEXT']
        };
    }

    /**
     * List indexes, optionally filtered by table.
     * @param {import('./Catalog.js').Catalog} catalog
     * @param {string} [tableName] - Optional table name, optionally schema-qualified (e.g. 'schema.table')
     * @param {string} [schemaName='public'] - Default schema name
     * @param {((schema: Object, table: Object) => boolean)|null} [isTableVisible=null] - Optional RBAC visibility predicate
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getIndexesList(catalog, tableName = null, schemaName = 'public', isTableVisible = null) {
        let indexes;
        if (tableName) {
            let schema = schemaName;
            let tableOnly = tableName;
            if (tableName.includes('.')) {
                const parts = tableName.split('.');
                schema = parts[0];
                tableOnly = parts[1];
            }
            const table = catalog.resolveTable(schema, tableOnly);
            if (!table) return null;
            indexes = catalog.getIndexesForTable(tableOnly, schema);
        } else {
            // If no table name is specified, list all indexes in the catalog
            indexes = catalog.listIndexes();
            if (isTableVisible) {
                indexes = indexes.filter((idx) => {
                    const idxSchema = idx.schema || 'public';
                    const schema = catalog.getSchema(idxSchema);
                    const table = catalog.resolveTable(idxSchema, idx.tableName);
                    return Boolean(schema && table && isTableVisible(schema, table));
                });
            }
        }

        indexes.sort((a, b) => a.name.localeCompare(b.name) || (a.schema || 'public').localeCompare(b.schema || 'public'));

        const rows = indexes.map(idx => [
            idx.name,
            idx.tableName,
            formatIndexColumnsDisplay(idx),
            idx.unique ? 'YES' : 'NO'
        ]);

        return {
            rows,
            columnNames: ['index_name', 'table_name', 'columns', 'is_unique'],
            columnTypes: ['TEXT', 'TEXT', 'TEXT', 'TEXT']
        };
    }

    /**
     * List constraints, optionally filtered by table.
     * @param {import('./Catalog.js').Catalog} catalog
     * @param {string} [tableName] - Optional table name, optionally schema-qualified (e.g. 'schema.table')
     * @param {string} [schemaName='public'] - Default schema name
     * @param {((schema: Object, table: Object) => boolean)|null} [isTableVisible=null] - Optional RBAC visibility predicate
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getConstraintsList(catalog, tableName = null, schemaName = 'public', isTableVisible = null) {
        let constraints = [];
        if (tableName) {
            let schema = schemaName;
            let tableOnly = tableName;
            if (tableName.includes('.')) {
                const parts = tableName.split('.');
                schema = parts[0];
                tableOnly = parts[1];
            }
            const table = catalog.resolveTable(schema, tableOnly);
            if (!table) return null;
            constraints = ConstraintDescriptor.deriveFromTable(table);
        } else {
            for (const schema of catalog.schemas.values()) {
                for (const table of schema.tables.values()) {
                    if (isTableVisible && !isTableVisible(schema, table)) {
                        continue;
                    }
                    constraints.push(...ConstraintDescriptor.deriveFromTable(table));
                }
            }
        }

        constraints.sort((a, b) => a.name.localeCompare(b.name));

        const rows = constraints.map(c => [
            c.name,
            c.tableName,
            c.constraintType,
            c.columns.join(', ')
        ]);

        return {
            rows,
            columnNames: ['constraint_name', 'table_name', 'constraint_type', 'columns'],
            columnTypes: ['TEXT', 'TEXT', 'TEXT', 'TEXT']
        };
    }

    /**
     * Describe a table: combined columns, constraints, and indexes view.
     * @param {import('./Catalog.js').Catalog} catalog
     * @param {string} tableName - Table name, optionally schema-qualified (e.g. 'schema.table')
     * @param {string} [schemaName='public'] - Default schema name
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static describeTable(catalog, tableName, schemaName = 'public') {
        let schema = schemaName;
        let tableOnly = tableName;
        if (tableName.includes('.')) {
            const parts = tableName.split('.');
            schema = parts[0];
            tableOnly = parts[1];
        }

        const table = catalog.resolveTable(schema, tableOnly);
        if (!table) return null;

        const constraints = ConstraintDescriptor.deriveFromTable(table);
        const constraintMap = new Map();
        for (const c of constraints) {
            for (const col of c.columns) {
                if (!constraintMap.has(col)) {
                    constraintMap.set(col, []);
                }
                constraintMap.get(col).push(c.constraintType);
            }
        }

        const indexes = catalog.getIndexesForTable(tableOnly, schema);
        const indexMap = new Map();
        for (const idx of indexes) {
            for (const col of idx.columns) {
                if (!indexMap.has(col)) {
                    indexMap.set(col, []);
                }
                indexMap.get(col).push(idx.name);
            }
        }

        const rows = table.columns.map(col => {
            const colConstraints = constraintMap.get(col.name) || [];
            const colIndexes = indexMap.get(col.name) || [];
            return [
                col.name,
                formatColumnTypeDisplay(col),
                col.notNull || col.primaryKey ? 'YES' : 'NO',
                colConstraints.join(', ') || null,
                colIndexes.join(', ') || null
            ];
        });

        return {
            rows,
            columnNames: ['column_name', 'data_type', 'is_not_null', 'constraints', 'indexes'],
            columnTypes: ['TEXT', 'TEXT', 'TEXT', 'TEXT', 'TEXT']
        };
    }

    /**
     * List all schemas in the catalog (for \dn equivalent).
     * @param {import('./Catalog.js').Catalog} catalog
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getSchemasList(catalog) {
        const schemaNames = catalog.listSchemas().sort();
        return {
            rows: schemaNames.map(name => [name]),
            columnNames: ['schema_name'],
            columnTypes: ['TEXT']
        };
    }

    /**
     * List all databases in the cluster.
     * @param {string[]} databaseNames - Registered database names
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getDatabasesList(databaseNames) {
        const sorted = [...databaseNames].sort();
        return {
            rows: sorted.map(name => [name]),
            columnNames: ['database_name'],
            columnTypes: ['TEXT']
        };
    }
}
