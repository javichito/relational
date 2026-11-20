import ValidationError from './ValidationError.js';

export default class DivisionByZeroError extends ValidationError {
    /**
     * Creates a division-by-zero error carrying PostgreSQL SQLSTATE 22012.
     * @param {string} message - Human-readable error message
     */
    constructor(message) {
        super(message, '22012');
    }
}
