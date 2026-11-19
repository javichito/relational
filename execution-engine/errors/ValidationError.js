export default class ValidationError extends Error {
    /**
     * Creates a semantic/validation error with an optional PostgreSQL SQLSTATE code.
     * @param {string} message - Human-readable error message
     * @param {string|null} [sqlState=null] - 5-character PostgreSQL SQLSTATE code
     */
    constructor(message, sqlState = null) {
        super(message);
        if (sqlState) {
            this.sqlState = sqlState;
        }
    }
}
