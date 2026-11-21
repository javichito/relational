import { ColumnDescriptor } from './ColumnDescriptor.js';

/**
 * ViewDescriptor - Encapsulates metadata for a persisted SQL view.
 */
export class ViewDescriptor {
    /**
     * @param {string} name - View name
     * @param {string} querySql - Original SQL query defining the view
     * @param {ColumnDescriptor[]} columns - Derived output column descriptors
     * @param {string} [schema='public'] - Schema name
     * @param {number|null} [oid=null] - Persistent object identifier
     * @param {string[]|null} [columnAliases=null] - Optional explicit column alias list
     */
    constructor(name, querySql, columns = [], schema = 'public', oid = null, columnAliases = null) {
        this.name = name;
        this.querySql = querySql;
        this.columns = columns;
        this.schema = schema;
        this.oid = oid;
        this.columnAliases = Array.isArray(columnAliases) ? [...columnAliases] : null;
        this.isView = true;
    }

    /**
     * Serialize view metadata for MANIFEST persistence.
     * @returns {Object}
     */
    toJSON() {
        return {
            name: this.name,
            querySql: this.querySql,
            columns: this.columns.map(c => c.toJSON()),
            schema: this.schema,
            oid: this.oid,
            ...(this.columnAliases && { columnAliases: [...this.columnAliases] })
        };
    }

    /**
     * Deserialize view metadata from MANIFEST JSON.
     * @param {Object} json
     * @returns {ViewDescriptor}
     */
    static fromJSON(json) {
        const columns = (json.columns || []).map(c => ColumnDescriptor.fromJSON(c));
        return new ViewDescriptor(
            json.name,
            json.querySql,
            columns,
            json.schema ?? 'public',
            json.oid ?? null,
            json.columnAliases ?? null
        );
    }
}
