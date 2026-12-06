export default class ValidationError extends Error {
    /**
     * Creates a semantic/validation error with an optional PostgreSQL SQLSTATE code
     * and optional structured PgWire ErrorResponse metadata fields.
     * @param {string} message - Human-readable error message
     * @param {string|null} [sqlState=null] - 5-character PostgreSQL SQLSTATE code
     * @param {Object|null} [details=null] - Optional structured fields (`detail`, `hint`, `position`, `schemaName`, `tableName`, `columnName`, `constraintName`)
     */
    constructor(message, sqlState = null, details = null) {
        super(message);
        if (sqlState) {
            this.sqlState = sqlState;
        }
        if (details && typeof details === 'object') {
            if (details.detail !== undefined && details.detail !== null) {
                this.detail = String(details.detail);
            }
            if (details.hint !== undefined && details.hint !== null) {
                this.hint = String(details.hint);
            }
            if (details.position !== undefined && details.position !== null) {
                this.position = details.position;
            }
            if (details.schemaName !== undefined && details.schemaName !== null) {
                this.schemaName = String(details.schemaName);
            }
            if (details.tableName !== undefined && details.tableName !== null) {
                this.tableName = String(details.tableName);
            }
            if (details.columnName !== undefined && details.columnName !== null) {
                this.columnName = String(details.columnName);
            }
            if (details.constraintName !== undefined && details.constraintName !== null) {
                this.constraintName = String(details.constraintName);
            }
        }
    }
}
