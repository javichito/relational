import { TOKEN_TYPES, Token } from "./token.js";

export default class Lexer {
    constructor(input) {
        this.input = input;
        this.position = 0;
        this.currentChar = input[0];
    }

    advance() {
        this.position++;
        this.currentChar = this.input[this.position];
    }

    peek() {
        return this.input[this.position];
    }

    skipWhitespace() {
        while (this.currentChar && /\s/.test(this.currentChar)) {
            this.advance();
        }
    }

    number() {
        let value = '';
        let hasDecimal = false;

        if (this.currentChar === '-') {
            value += this.currentChar;
            this.advance();
        }

        while (this.currentChar && /\d/.test(this.currentChar)) {
            value += this.currentChar;
            this.advance();
        }

        // Handle decimal point for NUMERIC types
        if (this.currentChar === '.' && /\d/.test(this.input[this.position + 1])) {
            hasDecimal = true;
            value += this.currentChar;
            this.advance();
            while (this.currentChar && /\d/.test(this.currentChar)) {
                value += this.currentChar;
                this.advance();
            }
        }

        // Keep decimal as string to preserve arbitrary precision for ValueUtils.js
        if (hasDecimal) {
            return new Token(TOKEN_TYPES.NUMBER, value);
        }
        return new Token(TOKEN_TYPES.NUMBER, parseInt(value, 10));
    }

    string() {
        let value = '';
        const quoteType = this.currentChar;
        this.advance();// Consume the opening quote
        while (this.currentChar && this.currentChar !== quoteType) {
            value += this.currentChar;
            this.advance();
        }
        if (this.currentChar === quoteType) {
            this.advance(); // Consume the closing quote
        } else {
            throw new Error("Unterminated string literal");
        }
        return new Token(TOKEN_TYPES.STRING, value);
    }

    keywordOrBooleanOrIdentifier() {
        let value = '';

        while (this.currentChar && /[a-zA-Z0-9_]/.test(this.currentChar)) {
            value += this.currentChar;
            this.advance();
        }

        const upperValue = value.toUpperCase();
        const keywordSet = new Set([
            'SELECT',
            'AS',
            'CREATE',
            'DROP',
            'TABLE',
            'IF',
            'EXISTS',
            'INSERT',
            'INTO',
            'VALUES',
            'FROM',
            'INTEGER',
            'BOOLEAN',
            'NOT',
            'AND',
            'OR',
            'ABS',
            'MOD',
            'WHERE',
            'ORDER',
            'BY',
            'ASC',
            'DESC',
            'LIMIT',
            'OFFSET',
            'JOIN',
            'INNER',
            'LEFT',
            'RIGHT',
            'FULL',
            'OUTER',
            'ON',
            'USING',
            'NATURAL',
            'STRING',
            'GROUP',
            'HAVING',
            'CHECKPOINT',
            'UPDATE',
            'SET',
            'DEFAULT',
            'RETURNING',
            'OLD',
            'NEW',
            'BEGIN',
            'COMMIT',
            'ROLLBACK',
            'WORK',
            'TRANSACTION',
            'DELETE',
            'USING',
            'NUMERIC',
            'DECIMAL',
        ]);

        if (keywordSet.has(upperValue)) {
            return new Token(TOKEN_TYPES.KEYWORD, upperValue);
        } else if (upperValue === 'TRUE') {
            return new Token(TOKEN_TYPES.BOOLEAN, true);
        } else if (upperValue === 'FALSE') {
            return new Token(TOKEN_TYPES.BOOLEAN, false);
        } else if (upperValue === 'NULL') {
            return new Token(TOKEN_TYPES.NULL, null);
        } else if (/[a-zA-Z][a-z-A-Z0-9]*/.test(value)) {
            return new Token(TOKEN_TYPES.IDENTIFIER, value);
        }

        throw new Error(`Unknown keyword: ${value}`);
    }

    getNextToken() {
        while (this.position < this.input.length) {
            this.skipWhitespace();
            this.currentChar = this.input[this.position];

            if (!this.currentChar) {
                break;
            }

            if (/\d/.test(this.currentChar)
                || (this.currentChar === '-' && /\d/.test(this.input[this.position + 1]))) {
                return this.number();
            }

            if (this.currentChar === '+') {
                this.advance();
                return new Token(TOKEN_TYPES.PLUS, '+');
            }

            if (this.currentChar === '-') {
                this.advance();
                return new Token(TOKEN_TYPES.MINUS, '-');
            }

            if (this.currentChar === '*') {
                this.advance();
                return new Token(TOKEN_TYPES.ASTERISK, '*');
            }

            if (this.currentChar === '/') {
                this.advance();
                return new Token(TOKEN_TYPES.SLASH, '/');
            }

            if (this.currentChar === '"') {
                return this.string();
            }

            if (this.currentChar === "'") {
                return this.string();
            }

            if (/fFtT/.test(this.currentChar)) {
                return this.boolean();
            }

            if (/[a-zA-Z0-9_]/.test(this.currentChar)) {
                return this.keywordOrBooleanOrIdentifier();
            }

            if (this.currentChar === '(') {
                this.advance();
                return new Token(TOKEN_TYPES.PARENTHESIS_OPEN, '(');
            }

            if (this.currentChar === ')') {
                this.advance();
                return new Token(TOKEN_TYPES.PARENTHESIS_CLOSE, ')');
            }

            if (this.currentChar === ',') {
                this.advance();
                return new Token(TOKEN_TYPES.COMMA, ',');
            }

            if (this.currentChar === ';') {
                this.advance();
                return new Token(TOKEN_TYPES.SEMICOLON, ';');
            }

            if (this.currentChar === '<') {
                if (this.input[this.position + 1] === '>') {
                    this.advance();
                    this.advance();
                    return new Token(TOKEN_TYPES.NOT_EQUAL, '<>');
                } else if (this.input[this.position + 1] === '=') {
                    this.advance();
                    this.advance();
                    return new Token(TOKEN_TYPES.LESS_THAN_OR_EQUAL, '<=');
                }
                this.advance();
                return new Token(TOKEN_TYPES.LESS_THAN, '<');
            }

            if (this.currentChar === '>') {
                if (this.input[this.position + 1] === '=') {
                    this.advance();
                    this.advance();
                    return new Token(TOKEN_TYPES.GREATER_THAN_OR_EQUAL, '>=');
                }
                this.advance();
                return new Token(TOKEN_TYPES.MORE_THAN, '>');
            }

            if (this.currentChar === '=') {
                this.advance();
                return new Token(TOKEN_TYPES.EQUAL, '=');
            }

            if (this.currentChar === '.') {
                this.advance();
                return new Token(TOKEN_TYPES.DOT, '.');
            }

            throw new Error(`Lexer error: Unexpected character '${this.currentChar}' at position ${this.position}`)
        }

        return new Token(TOKEN_TYPES.EOF, null);
    }
}