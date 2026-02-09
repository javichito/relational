/**
 * IndexDescriptor - Encapsulates index metadata.
 * 
 * Immutable value object representing an index's schema definition.
 */
export class IndexDescriptor {
    /**
     * @param {Object} def - Index definition
     * @param {string} def.name - Index name
     * @param {string} def.tableName - Table this index belongs to
     * @param {string[]} def.columns - Indexed column names
     * @param {string[]} [def.includeColumns=[]] - INCLUDE columns (covering index)
     * @param {boolean} [def.unique=false] - UNIQUE constraint
     */
    constructor(def) {
        this.name = def.name;
        this.tableName = def.tableName;
        this.columns = Object.freeze([...def.columns]);
        this.includeColumns = Object.freeze([...(def.includeColumns || [])]);
        this.unique = def.unique ?? false;
        Object.freeze(this);
    }

    toJSON() {
        return {
            name: this.name,
            tableName: this.tableName,
            columns: [...this.columns],
            includeColumns: [...this.includeColumns],
            unique: this.unique
        };
    }

    static fromJSON(json) {
        return new IndexDescriptor(json);
    }
}
