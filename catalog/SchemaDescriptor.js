import { TableDescriptor } from './TableDescriptor.js';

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
     */
    constructor(name, tables = new Map()) {
        this.name = name;
        this.tables = tables;
    }

    /**
     * Serialize schema descriptor to JSON for manifest storage.
     * @returns {Object}
     */
    toJSON() {
        return {
            name: this.name,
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
        return new SchemaDescriptor(json.name, tables);
    }
}
