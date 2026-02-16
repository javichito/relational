import { ConstraintDescriptor } from './ConstraintDescriptor.js';

/**
 * SystemTables - Virtual table provider for schema introspection.
 *
 * Generates introspection results from Catalog state on-demand.
 * All methods are pure reads with zero side effects.
 */
export class SystemTables {
    /**
     * List all user tables.
     * @param {import('./Catalog.js').Catalog} catalog
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getTablesList(catalog) {
        const tableNames = catalog.listTables().sort();
        return {
            rows: tableNames.map(name => [name]),
            columnNames: ['table_name'],
            columnTypes: ['TEXT']
        };
    }

    /**
     * List columns for a given table.
     * @param {import('./Catalog.js').Catalog} catalog
     * @param {string} tableName
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getColumnsList(catalog, tableName) {
        const table = catalog.getTable(tableName);
        if (!table) return null;

        const rows = table.columns.map((col, idx) => [
            idx + 1,
            col.name,
            col.maxLength ? `${col.dataType}(${col.maxLength})` : col.dataType,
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
     * @param {string} [tableName] - Optional table name filter
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getIndexesList(catalog, tableName = null) {
        let indexes;
        if (tableName) {
            const table = catalog.getTable(tableName);
            if (!table) return null;
            indexes = catalog.getIndexesForTable(tableName);
        } else {
            indexes = [...catalog.indexes.values()];
        }

        indexes.sort((a, b) => a.name.localeCompare(b.name));

        const rows = indexes.map(idx => [
            idx.name,
            idx.tableName,
            idx.columns.join(', '),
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
     * @param {string} [tableName] - Optional table name filter
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static getConstraintsList(catalog, tableName = null) {
        let constraints = [];
        if (tableName) {
            const table = catalog.getTable(tableName);
            if (!table) return null;
            constraints = ConstraintDescriptor.deriveFromTable(table);
        } else {
            for (const table of catalog.tables.values()) {
                constraints.push(...ConstraintDescriptor.deriveFromTable(table));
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
     * @param {string} tableName
     * @returns {{ rows: Array, columnNames: string[], columnTypes: string[] }}
     */
    static describeTable(catalog, tableName) {
        const table = catalog.getTable(tableName);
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

        const indexes = catalog.getIndexesForTable(tableName);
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
                col.maxLength ? `${col.dataType}(${col.maxLength})` : col.dataType,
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
}
