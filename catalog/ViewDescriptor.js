import { ColumnDescriptor } from './ColumnDescriptor.js';
import {
    serializeAclMap,
    deserializeAclMap,
    cloneAclMap
} from '../execution-engine/AccessControl.js';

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
     * @param {Object} [options={}] - Ownership and ACL metadata
     */
    constructor(name, querySql, columns = [], schema = 'public', oid = null, columnAliases = null, options = {}) {
        this.name = name;
        this.querySql = querySql;
        this.columns = columns;
        this.schema = schema;
        this.oid = oid;
        this.columnAliases = Array.isArray(columnAliases) ? [...columnAliases] : null;
        this.isView = true;
        this.owner = options.owner || 'postgres';
        this.acl = options.acl
            ? (options.acl instanceof Map ? cloneAclMap(options.acl) : deserializeAclMap(options.acl))
            : new Map();
        this.grantOptions = options.grantOptions
            ? (options.grantOptions instanceof Map
                ? cloneAclMap(options.grantOptions)
                : deserializeAclMap(options.grantOptions))
            : new Map();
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
            owner: this.owner,
            ...(this.acl.size > 0 && { acl: serializeAclMap(this.acl) }),
            ...(this.grantOptions.size > 0 && { grantOptions: serializeAclMap(this.grantOptions) }),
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
            json.columnAliases ?? null,
            {
                owner: json.owner ?? 'postgres',
                acl: json.acl ?? null,
                grantOptions: json.grantOptions ?? null
            }
        );
    }
}
