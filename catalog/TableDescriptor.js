import { ColumnDescriptor } from './ColumnDescriptor.js';

/**
 * TableDescriptor - Encapsulates table metadata.
 * 
 * Mutable container for table schema with column and index tracking.
 */
export class TableDescriptor {
    /**
     * @param {string} name - Table name
     * @param {ColumnDescriptor[]} columns - Column definitions
     * @param {string|null} primaryKey - Primary key column name
     * @param {string} [schema='public'] - Schema name
     * @param {number|null} [oid=null] - Persistent object identifier
     * @param {boolean} [isVirtual=false] - Whether this is a built-in virtual system table
     * @param {Object} [options={}] - Optional constraint metadata
     * @param {string|null} [options.primaryKeyConstraintName=null] - Explicit PRIMARY KEY constraint name
     * @param {Array<{name: string, columns: string[], refSchema: string, refTable: string, refColumns: string[], onDelete: string, onUpdate: string}>} [options.foreignKeys=[]] - Foreign key constraints
     */
    constructor(name, columns, primaryKey = null, schema = 'public', oid = null, isVirtual = false, options = {}) {
        this.name = name;
        this.columns = columns;
        this.primaryKey = primaryKey;
        this.schema = schema;
        this.oid = oid;
        this.isVirtual = isVirtual;
        this.primaryKeyConstraintName = options.primaryKeyConstraintName ?? null;
        this.foreignKeys = Array.isArray(options.foreignKeys)
            ? options.foreignKeys.map(fk => ({
                name: fk.name,
                columns: [...fk.columns],
                refSchema: fk.refSchema ?? schema,
                refTable: fk.refTable,
                refColumns: [...fk.refColumns],
                onDelete: fk.onDelete ?? 'NO ACTION',
                onUpdate: fk.onUpdate ?? 'NO ACTION'
            }))
            : [];
        this.indexes = new Map();
    }

    /**
     * Get column by name.
     * @param {string} name - Column name
     * @returns {ColumnDescriptor|null}
     */
    getColumn(name) {
        return this.columns.find(c => c.name === name) ?? null;
    }

    /**
     * Get primary key column descriptor.
     * @returns {ColumnDescriptor|null}
     */
    getPKColumn() {
        return this.primaryKey ? this.getColumn(this.primaryKey) : null;
    }

    /**
     * Add an index to this table.
     * @param {IndexDescriptor} index
     */
    addIndex(index) {
        this.indexes.set(index.name, index);
    }

    /**
     * Remove an index from this table.
     * @param {string} indexName
     */
    removeIndex(indexName) {
        this.indexes.delete(indexName);
    }

    /**
     * Serialize for manifest storage.
     */
    toJSON() {
        return {
            name: this.name,
            columns: this.columns.map(c => c.toJSON()),
            primaryKey: this.primaryKey,
            schema: this.schema,
            oid: this.oid,
            ...(this.primaryKeyConstraintName && { primaryKeyConstraintName: this.primaryKeyConstraintName }),
            ...(this.foreignKeys.length > 0 && { foreignKeys: this.foreignKeys })
        };
    }

    /**
     * Deserialize from manifest storage.
     * @param {Object} json
     * @returns {TableDescriptor}
     */
    static fromJSON(json) {
        const columns = json.columns.map(c => ColumnDescriptor.fromJSON(c));
        return new TableDescriptor(
            json.name,
            columns,
            json.primaryKey,
            json.schema ?? 'public',
            json.oid ?? null,
            false,
            {
                primaryKeyConstraintName: json.primaryKeyConstraintName ?? null,
                foreignKeys: json.foreignKeys ?? []
            }
        );
    }
}
