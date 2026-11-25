import { TableDescriptor } from './TableDescriptor.js';
import {
    createDefaultPublicSchemaAcl,
    createDefaultVirtualSchemaAcl,
    serializeAclMap,
    deserializeAclMap,
    cloneAclMap
} from '../execution-engine/AccessControl.js';

/**
 * SchemaDescriptor - Encapsulates schema metadata.
 * 
 * Mutable container for schema with tables tracking.
 */
export class SchemaDescriptor {
    /**
     * Initialize a schema descriptor.
     * @param {string} name - Schema name
     * @param {Map<string, TableDescriptor>} [tables] - Optional map of tables
     * @param {number|null} [oid=null] - Persistent object identifier
     * @param {boolean} [isVirtual=false] - Whether this is a built-in virtual system schema
     * @param {Map<string, import('./ViewDescriptor.js').ViewDescriptor>} [views] - Optional map of views
     * @param {Object} [options={}] - Ownership and ACL metadata
     */
    constructor(name, tables = new Map(), oid = null, isVirtual = false, views = new Map(), options = {}) {
        this.name = name;
        this.tables = tables;
        this.views = views;
        this.oid = oid;
        this.isVirtual = isVirtual;
        this.owner = options.owner || 'postgres';
        if (options.acl !== undefined && options.acl !== null) {
            this.acl = options.acl instanceof Map ? cloneAclMap(options.acl) : deserializeAclMap(options.acl);
        } else if (isVirtual) {
            this.acl = createDefaultVirtualSchemaAcl();
        } else if (name === 'public') {
            this.acl = createDefaultPublicSchemaAcl();
        } else {
            this.acl = new Map();
        }
        this.grantOptions = options.grantOptions
            ? (options.grantOptions instanceof Map
                ? cloneAclMap(options.grantOptions)
                : deserializeAclMap(options.grantOptions))
            : new Map();
        this.aclModified = Boolean(options.aclModified);
    }

    /**
     * Serialize schema descriptor to JSON for manifest storage.
     * @returns {Object}
     */
    toJSON() {
        return {
            name: this.name,
            oid: this.oid,
            owner: this.owner,
            acl: serializeAclMap(this.acl),
            grantOptions: serializeAclMap(this.grantOptions),
            aclModified: this.aclModified,
            tables: Array.from(this.tables.entries()).map(([k, v]) => [k, v.toJSON()])
        };
    }

    /**
     * Deserialize schema descriptor from JSON representation.
     * @param {Object} json - JSON object
     * @returns {SchemaDescriptor}
     */
    static fromJSON(json) {
        const tables = new Map();
        if (json.tables) {
            for (const [k, v] of json.tables) {
                tables.set(k, TableDescriptor.fromJSON(v));
            }
        }
        return new SchemaDescriptor(json.name, tables, json.oid ?? null, false, new Map(), {
            owner: json.owner ?? 'postgres',
            acl: json.acl !== undefined ? json.acl : null,
            grantOptions: json.grantOptions ?? null,
            aclModified: Boolean(json.aclModified)
        });
    }
}
