/**
 * ColumnDescriptor - Encapsulates column metadata.
 * 
 * Immutable value object representing a column's schema definition.
 */
export class ColumnDescriptor {
    /**
     * @param {Object} def - Column definition
     * @param {string} def.name - Column name
     * @param {string} def.dataType - Data type (INTEGER, TEXT, etc.)
     * @param {boolean} [def.notNull=false] - NOT NULL constraint
     * @param {boolean} [def.primaryKey=false] - Is primary key column
     * @param {number} [def.maxLength] - Max length for VARCHAR/CHAR
     */
    constructor(def) {
        this.name = def.name;
        this.dataType = def.dataType;
        this.notNull = def.notNull ?? false;
        this.primaryKey = def.primaryKey ?? false;
        this.maxLength = def.maxLength ?? null;
        Object.freeze(this);
    }

    toJSON() {
        return {
            name: this.name,
            dataType: this.dataType,
            notNull: this.notNull,
            primaryKey: this.primaryKey,
            ...(this.maxLength !== null && { maxLength: this.maxLength })
        };
    }

    static fromJSON(json) {
        return new ColumnDescriptor(json);
    }
}
