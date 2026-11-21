/**
 * ConstraintDescriptor - Encapsulates constraint metadata.
 *
 * Immutable value object representing a constraint's schema definition.
 * Constraints are derived from existing catalog state (ColumnDescriptor flags
 * and IndexDescriptor.unique) rather than persisted separately.
 */
export class ConstraintDescriptor {
    /**
     * @param {Object} def - Constraint definition
     * @param {string} def.name - Constraint name
     * @param {string} def.tableName - Table this constraint belongs to
     * @param {'PRIMARY_KEY'|'NOT_NULL'|'UNIQUE'|'FOREIGN_KEY'} def.constraintType - Constraint type
     * @param {string[]} def.columns - Constrained column names
     */
    constructor(def) {
        this.name = def.name;
        this.tableName = def.tableName;
        this.constraintType = def.constraintType;
        this.columns = Object.freeze([...def.columns]);
        Object.freeze(this);
    }

    /**
     * Serialize for JSON output.
     * @returns {Object}
     */
    toJSON() {
        return {
            name: this.name,
            tableName: this.tableName,
            constraintType: this.constraintType,
            columns: [...this.columns]
        };
    }

    /**
     * Deserialize from JSON.
     * @param {Object} json
     * @returns {ConstraintDescriptor}
     */
    static fromJSON(json) {
        return new ConstraintDescriptor(json);
    }

    /**
     * Derive all constraints for a table from its catalog metadata.
     * @param {import('./TableDescriptor.js').TableDescriptor} table - Table descriptor
     * @returns {ConstraintDescriptor[]}
     */
    static deriveFromTable(table) {
        const constraints = [];

        // PRIMARY KEY constraint (single-column or composite)
        const pkCols = typeof table.getPrimaryKeyColumns === 'function'
            ? table.getPrimaryKeyColumns()
            : (table.primaryKey ? [table.primaryKey] : []);
        if (pkCols.length > 0) {
            constraints.push(new ConstraintDescriptor({
                name: table.primaryKeyConstraintName || `${table.name}_pkey`,
                tableName: table.name,
                constraintType: 'PRIMARY_KEY',
                columns: pkCols
            }));
        }

        // NOT NULL constraints (exclude PK column since PK implies NOT NULL)
        for (const col of table.columns) {
            if (col.notNull && !col.primaryKey) {
                constraints.push(new ConstraintDescriptor({
                    name: `${table.name}_${col.name}_not_null`,
                    tableName: table.name,
                    constraintType: 'NOT_NULL',
                    columns: [col.name]
                }));
            }
        }

        // UNIQUE constraints from indexes
        for (const index of table.indexes.values()) {
            if (index.unique) {
                constraints.push(new ConstraintDescriptor({
                    name: index.name,
                    tableName: table.name,
                    constraintType: 'UNIQUE',
                    columns: [...index.columns]
                }));
            }
        }

        // FOREIGN KEY constraints
        if (Array.isArray(table.foreignKeys)) {
            for (const fk of table.foreignKeys) {
                constraints.push(new ConstraintDescriptor({
                    name: fk.name,
                    tableName: table.name,
                    constraintType: 'FOREIGN_KEY',
                    columns: [...fk.columns]
                }));
            }
        }

        return constraints;
    }
}
