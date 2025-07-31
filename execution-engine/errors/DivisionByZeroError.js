import ValidationError from './ValidationError.js';

export default class DivisionByZeroError extends ValidationError {
    constructor(message) {
        super(message);
    }
}