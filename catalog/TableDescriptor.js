import { ColumnDescriptor, serializeDefaultExpr, deserializeDefaultExpr } from './ColumnDescriptor.js';
import {
    serializeAclMap,
    deserializeAclMap,
    cloneAclMap
} from '../execution-engine/AccessControl.js';

/**
 * TableDescriptor - Encapsulates table metadata.
 * 
 * Mutable container for table schema with column and index tracking.
 */
export class TableDescriptor {
    /**
     * @param {string} name - Table name
     * @param {ColumnDescriptor[]} columns - Column definitions
     * @param {string|string[]|null} primaryKey - Primary key column name (or column list)
     * @param {string} [schema='public'] - Schema name
     * @param {number|null} [oid=null] - Persistent object identifier
     * @param {boolean} [isVirtual=false] - Whether this is a built-in virtual system table
     * @param {Object} [options={}] - Optional constraint, owner, and ACL metadata
     * @param {string[]|null} [options.primaryKeyColumns=null] - Ordered primary key column names
     * @param {string|null} [options.primaryKeyConstraintName=null] - Explicit PRIMARY KEY constraint name
     * @param {Array<{name: string, columns: string[], refSchema: string, refTable: string, refColumns: string[], onDelete: string, onUpdate: string}>} [options.foreignKeys=[]] - Foreign key constraints
     */
    constructor(name, columns, primaryKey = null, schema = 'public', oid = null, isVirtual = false, options = {}) {
        this.name = name;
        this.columns = columns;
        if (Array.isArray(options.primaryKeyColumns)) {
            this.primaryKeyColumns = [...options.primaryKeyColumns];
        } else if (Array.isArray(primaryKey)) {
            this.primaryKeyColumns = [...primaryKey];
        } else if (typeof primaryKey === 'string' && primaryKey.length > 0) {
            this.primaryKeyColumns = [primaryKey];
        } else {
            this.primaryKeyColumns = columns.filter(c => c.primaryKey).map(c => c.name);
        }
        this.primaryKey = this.primaryKeyColumns.length === 1 ? this.primaryKeyColumns[0] : null;
        this.schema = schema;
        this.oid = oid;
        this.isVirtual = isVirtual;
        this.owner = options.owner || 'postgres';
        this.acl = options.acl
            ? (options.acl instanceof Map ? cloneAclMap(options.acl) : deserializeAclMap(options.acl))
            : new Map();
        this.grantOptions = options.grantOptions
            ? (options.grantOptions instanceof Map
                ? cloneAclMap(options.grantOptions)
                : deserializeAclMap(options.grantOptions))
            : new Map();
        this.primaryKeyConstraintName = options.primaryKeyConstraintName ?? null;
        this.foreignKeys = Array.isArray(options.foreignKeys)
            ? options.foreignKeys.map(fk => ({
                name: fk.name,
                columns: [...fk.columns],
                refSchema: fk.refSchema ?? schema,
                refTable: fk.refTable,
                refColumns: [...fk.refColumns],
                onDelete: fk.onDelete ?? 'NO ACTION',
                onUpdate: fk.onUpdate ?? 'NO ACTION',
                ...(fk.deferrable ? { deferrable: true } : {}),
                ...(fk.initiallyDeferred ? { initiallyDeferred: true } : {})
            }))
            : [];
        this.checkConstraints = Array.isArray(options.checkConstraints)
            ? options.checkConstraints.map(cc => ({
                name: cc.name,
                expression: deserializeDefaultExpr(cc.expression)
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
     * Get primary key column names in declared order (`[]`, `[col]`, or `[col1, col2, ...]`).
     * @returns {string[]}
     */
    getPrimaryKeyColumns() {
        return [...this.primaryKeyColumns];
    }

    /**
     * Get primary key column descriptors in declared order.
     * @returns {ColumnDescriptor[]}
     */
    getPKColumns() {
        return this.primaryKeyColumns.map(name => this.getColumn(name)).filter(Boolean);
    }

    /**
     * Get primary key column descriptor for single-column primary keys.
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
     * @returns {Object}
     */
    toJSON() {
        return {
            name: this.name,
            columns: this.columns.map(c => c.toJSON()),
            primaryKey: this.primaryKey,
            ...(this.primaryKeyColumns.length > 0 && { primaryKeyColumns: [...this.primaryKeyColumns] }),
            schema: this.schema,
            oid: this.oid,
            owner: this.owner,
            ...(this.acl.size > 0 && { acl: serializeAclMap(this.acl) }),
            ...(this.grantOptions.size > 0 && { grantOptions: serializeAclMap(this.grantOptions) }),
            ...(this.primaryKeyConstraintName && { primaryKeyConstraintName: this.primaryKeyConstraintName }),
            ...(this.foreignKeys.length > 0 && { foreignKeys: this.foreignKeys }),
            ...(this.checkConstraints.length > 0 && {
                checkConstraints: this.checkConstraints.map(cc => ({
                    name: cc.name,
                    expression: serializeDefaultExpr(cc.expression)
                }))
            })
        };
    }

    /**
     * Deserialize from manifest storage.
     * Supports legacy manifests that only recorded scalar `primaryKey`.
     * @param {Object} json
     * @returns {TableDescriptor}
     */
    static fromJSON(json) {
        const columns = json.columns.map(c => ColumnDescriptor.fromJSON(c));
        const primaryKeyColumns = Array.isArray(json.primaryKeyColumns)
            ? json.primaryKeyColumns
            : (json.primaryKey ? [json.primaryKey] : columns.filter(c => c.primaryKey).map(c => c.name));
        return new TableDescriptor(
            json.name,
            columns,
            json.primaryKey ?? (primaryKeyColumns.length === 1 ? primaryKeyColumns[0] : null),
            json.schema ?? 'public',
            json.oid ?? null,
            false,
            {
                primaryKeyColumns,
                primaryKeyConstraintName: json.primaryKeyConstraintName ?? null,
                foreignKeys: json.foreignKeys ?? [],
                checkConstraints: json.checkConstraints ?? [],
                owner: json.owner ?? 'postgres',
                acl: json.acl ?? null,
                grantOptions: json.grantOptions ?? null
            }
        );
    }
}
