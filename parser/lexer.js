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
        while (this.currentChar) {
            if (/\s/.test(this.currentChar)) {
                this.advance();
                continue;
            }

            // Single-line SQL comment: -- ... until newline or EOF
            if (this.currentChar === '-' && this.input[this.position + 1] === '-') {
                this.advance();
                this.advance();
                while (this.currentChar && this.currentChar !== '\n') {
                    this.advance();
                }
                continue;
            }

            // Block comment: /* ... */ with PostgreSQL-compatible nested block comment support
            if (this.currentChar === '/' && this.input[this.position + 1] === '*') {
                this.advance();
                this.advance();
                let depth = 1;
                while (this.currentChar && depth > 0) {
                    if (this.currentChar === '/' && this.input[this.position + 1] === '*') {
                        depth++;
                        this.advance();
                        this.advance();
                    } else if (this.currentChar === '*' && this.input[this.position + 1] === '/') {
                        depth--;
                        this.advance();
                        this.advance();
                    } else {
                        this.advance();
                    }
                }
                if (depth > 0) {
                    const err = new Error('Parse error: Unterminated block comment');
                    err.sqlState = '42601';
                    throw err;
                }
                continue;
            }

            break;
        }
    }

    number() {
        let value = '';
        let hasDecimal = false;
        let hasExponent = false;

        while (this.currentChar && /\d/.test(this.currentChar)) {
            value += this.currentChar;
            this.advance();
        }

        // Handle decimal point for NUMERIC types
        if (this.currentChar === '.' && this.input[this.position + 1] && /\d/.test(this.input[this.position + 1])) {
            hasDecimal = true;
            if (value === '') {
                value = '0';
            }
            value += this.currentChar;
            this.advance();
            while (this.currentChar && /\d/.test(this.currentChar)) {
                value += this.currentChar;
                this.advance();
            }
        }

        // Handle scientific notation (e.g., 3.4e38, 1.5E-10)
        if (this.currentChar && /[eE]/.test(this.currentChar)) {
            hasExponent = true;
            value += this.currentChar;
            this.advance();
            // Handle optional sign after exponent
            if (this.currentChar && /[+-]/.test(this.currentChar)) {
                value += this.currentChar;
                this.advance();
            }
            while (this.currentChar && /\d/.test(this.currentChar)) {
                value += this.currentChar;
                this.advance();
            }
        }

        // Scientific notation and decimals are returned as strings for proper handling
        if (hasDecimal || hasExponent) {
            return new Token(TOKEN_TYPES.NUMBER, value);
        }

        // For plain integers, check if they fit in safe integer range
        // If not, return as BigInt to preserve precision
        const num = Number(value);
        if (Number.isSafeInteger(num)) {
            return new Token(TOKEN_TYPES.NUMBER, num);
        } else {
            // It's a large integer, use BigInt
            return new Token(TOKEN_TYPES.NUMBER, BigInt(value));
        }
    }

    string() {
        const quoteType = this.currentChar;
        let start = this.position + 1;
        let chunks = null;

        while (true) {
            const quoteIdx = this.input.indexOf(quoteType, start);
            if (quoteIdx === -1) {
                throw new Error("Unterminated string literal");
            }
            if (this.input[quoteIdx + 1] === quoteType) {
                if (!chunks) chunks = [];
                chunks.push(this.input.slice(start, quoteIdx + 1));
                start = quoteIdx + 2;
            } else {
                const value = chunks
                    ? chunks.join('') + this.input.slice(start, quoteIdx)
                    : this.input.slice(start, quoteIdx);
                this.position = quoteIdx + 1;
                this.currentChar = this.input[this.position];
                return new Token(TOKEN_TYPES.STRING, value);
            }
        }
    }

    /**
     * Lexes a SQL double-quoted delimited identifier (`"..."`), supporting `""` escapes.
     * Stores lowercase `value` for catalog lookups and exact-case `rawValue` for SELECT aliases.
     * @returns {Token}
     */
    quotedIdentifier() {
        let rawValue = '';
        this.advance(); // Consume opening "
        while (this.currentChar) {
            if (this.currentChar === '"') {
                if (this.input[this.position + 1] === '"') {
                    rawValue += '"';
                    this.advance();
                    this.advance();
                } else {
                    break;
                }
            } else {
                rawValue += this.currentChar;
                this.advance();
            }
        }
        if (this.currentChar === '"') {
            this.advance(); // Consume closing "
        } else {
            const err = new Error(`Lexer error: Unterminated quoted identifier at position ${this.position}`);
            err.sqlState = '42601';
            throw err;
        }
        if (rawValue.length === 0) {
            const err = new Error('Lexer error: Zero-length delimited identifier at ""');
            err.sqlState = '42601';
            throw err;
        }
        return new Token(TOKEN_TYPES.IDENTIFIER, rawValue.toLowerCase(), { rawValue, quoted: true });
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
            'CASE',
            'WHEN',
            'THEN',
            'ELSE',
            'END',
            'BETWEEN',
            'IS',
            'IN',
            'LIKE',
            'ILIKE',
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
            'CROSS',
            'OUTER',
            'CROSS',
            'ON',
            'USING',
            'NATURAL',
            'TEXT',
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
            'SMALLINT',
            'INT',
            'BIGINT',
            'SERIAL',
            'SMALLSERIAL',
            'BIGSERIAL',
            'REAL',
            'FLOAT',
            'FLOAT4',
            'FLOAT8',
            'DOUBLE',
            'PRECISION',
            'VARCHAR',
            'CHAR',
            'CHARACTER',
            'VARYING',
            'BPCHAR',
            'DATE',
            'TIME',
            'TIMESTAMP',
            'TIMESTAMPTZ',
            'INTERVAL',
            'CURRENT_TIMESTAMP',
            'CURRENT_DATE',
            'CURRENT_TIME',
            'CURRENT_USER',
            'SESSION_USER',
            'WITH',
            'WITHOUT',
            'ZONE',
            'CONSTRAINT',
            'PRIMARY',
            'FOREIGN',
            'REFERENCES',
            'CASCADE',
            'RESTRICT',
            'ACTION',
            'KEY',
            'INDEX',
            'INCLUDE',
            'UNIQUE',
            'ONLY',
            'NO',
            'FOR',
            'SHARE',
            'NOWAIT',
            'SKIP',
            'LOCKED',
            'SHOW',
            'DESCRIBE',
            'TABLES',
            'SCHEMA',
            'DATABASE',
            'INDEXES',
            'COLUMNS',
            'COLUMN',
            'CONSTRAINTS',
            'EXPLAIN',
            'ANALYZE',
            'STATS',
            'EXISTS',
            'ANY',
            'SOME',
            'ALL',
            'UNION',
            'INTERSECT',
            'EXCEPT',
            'DISTINCT',
            'CAST',
            'COALESCE',
            'NULLIF',
            'VIEW',
            'REPLACE',
            'CHECK',
            'SAVEPOINT',
            'RELEASE',
            'ALTER',
            'GRANT',
            'REVOKE',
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
            // Fold unquoted SQL identifiers to lowercase to match standard SQL and PostgreSQL behavior.
            return new Token(TOKEN_TYPES.IDENTIFIER, value.toLowerCase());
        }

        throw new Error(`Unknown keyword: ${value}`);
    }

    getNextToken() {
        const token = this._readNextToken();
        return token;
    }

    _readNextToken() {
        while (this.position < this.input.length) {
            this.skipWhitespace();
            this.currentChar = this.input[this.position];

            if (!this.currentChar) {
                break;
            }

            const startPos = this.position;
            const finish = (tok) => {
                tok.start = startPos;
                tok.end = this.position;
                return tok;
            };

            if (/\d/.test(this.currentChar)) {
                return finish(this.number());
            }

            if (this.currentChar === '+') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.PLUS, '+'));
            }

            if (this.currentChar === '-') {
                if (this.input[this.position + 1] === '>') {
                    if (this.input[this.position + 2] === '>') {
                        this.advance();
                        this.advance();
                        this.advance();
                        return finish(new Token(TOKEN_TYPES.ARROW_TEXT, '->>'));
                    }
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.ARROW, '->'));
                }
                this.advance();
                return finish(new Token(TOKEN_TYPES.MINUS, '-'));
            }

            if (this.currentChar === '[') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.BRACKET_OPEN, '['));
            }

            if (this.currentChar === ']') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.BRACKET_CLOSE, ']'));
            }

            if (this.currentChar === '*') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.ASTERISK, '*'));
            }

            if (this.currentChar === '/') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.SLASH, '/'));
            }

            if (this.currentChar === '"') {
                return finish(this.quotedIdentifier());
            }

            if (this.currentChar === "'") {
                return finish(this.string());
            }

            if (/fFtT/.test(this.currentChar)) {
                return finish(this.boolean());
            }

            if (/[a-zA-Z0-9_]/.test(this.currentChar)) {
                return finish(this.keywordOrBooleanOrIdentifier());
            }

            if (this.currentChar === '(') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.PARENTHESIS_OPEN, '('));
            }

            if (this.currentChar === ')') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.PARENTHESIS_CLOSE, ')'));
            }

            if (this.currentChar === ',') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.COMMA, ','));
            }

            if (this.currentChar === ';') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.SEMICOLON, ';'));
            }

            if (this.currentChar === '<') {
                if (this.input[this.position + 1] === '>') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.NOT_EQUAL, '<>'));
                } else if (this.input[this.position + 1] === '=') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.LESS_THAN_OR_EQUAL, '<='));
                } else if (this.input[this.position + 1] === '@') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.LT_AT, '<@'));
                }
                this.advance();
                return finish(new Token(TOKEN_TYPES.LESS_THAN, '<'));
            }

            if (this.currentChar === '@' && this.input[this.position + 1] === '>') {
                this.advance();
                this.advance();
                return finish(new Token(TOKEN_TYPES.AT_GT, '@>'));
            }

            if (this.currentChar === '#' && this.input[this.position + 1] === '>') {
                if (this.input[this.position + 2] === '>') {
                    this.advance();
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.HASH_ARROW_TEXT, '#>>'));
                }
                this.advance();
                this.advance();
                return finish(new Token(TOKEN_TYPES.HASH_ARROW, '#>'));
            }

            if (this.currentChar === '?') {
                if (this.input[this.position + 1] === '|') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.QUESTION_PIPE, '?|'));
                }
                if (this.input[this.position + 1] === '&') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.QUESTION_AMP, '?&'));
                }
                this.advance();
                return finish(new Token(TOKEN_TYPES.QUESTION, '?'));
            }

            if (this.currentChar === '>') {
                if (this.input[this.position + 1] === '=') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.GREATER_THAN_OR_EQUAL, '>='));
                }
                this.advance();
                return finish(new Token(TOKEN_TYPES.MORE_THAN, '>'));
            }

            if (this.currentChar === '=') {
                this.advance();
                return finish(new Token(TOKEN_TYPES.EQUAL, '='));
            }

            if (this.currentChar === '~') {
                if (this.input[this.position + 1] === '*') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.REGEX_IMATCH, '~*'));
                }
                this.advance();
                return finish(new Token(TOKEN_TYPES.REGEX_MATCH, '~'));
            }

            if (this.currentChar === '!' && this.input[this.position + 1] === '=') {
                this.advance();
                this.advance();
                return finish(new Token(TOKEN_TYPES.NOT_EQUAL, '<>'));
            }

            if (this.currentChar === '!' && this.input[this.position + 1] === '~') {
                if (this.input[this.position + 2] === '*') {
                    this.advance();
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.REGEX_NOT_IMATCH, '!~*'));
                }
                this.advance();
                this.advance();
                return finish(new Token(TOKEN_TYPES.REGEX_NOT_MATCH, '!~'));
            }

            if (this.currentChar === ':') {
                if (this.input[this.position + 1] === ':') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.DOUBLE_COLON, '::'));
                }
                throw new Error(`Lexer error: Unexpected character ':' at position ${this.position}`);
            }

            if (this.currentChar === '$') {
                this.advance();
                let paramIndex = '';
                while (this.currentChar && /\d/.test(this.currentChar)) {
                    paramIndex += this.currentChar;
                    this.advance();
                }
                if (paramIndex.length === 0) {
                    throw new Error(`Lexer error: Expected digit after '$' at position ${this.position}`);
                }
                const idx = parseInt(paramIndex, 10);
                if (!Number.isSafeInteger(idx) || idx < 1) {
                    const err = new Error(`Parser error: there is no parameter $${paramIndex}`);
                    err.sqlState = '42P02';
                    throw err;
                }
                return finish(new Token(TOKEN_TYPES.PARAMETER, idx));
            }

            if (this.currentChar === '|') {
                if (this.input[this.position + 1] === '|') {
                    this.advance();
                    this.advance();
                    return finish(new Token(TOKEN_TYPES.CONCAT, '||'));
                }
                throw new Error(`Lexer error: Unexpected character '|' at position ${this.position}`);
            }

            if (this.currentChar === '.') {
                if (this.input[this.position + 1] && /\d/.test(this.input[this.position + 1])) {
                    return finish(this.number());
                }
                this.advance();
                return finish(new Token(TOKEN_TYPES.DOT, '.'));
            }

            throw new Error(`Lexer error: Unexpected character '${this.currentChar}' at position ${this.position}`)
        }

        const eof = new Token(TOKEN_TYPES.EOF, null);
        eof.start = this.position;
        eof.end = this.position;
        return eof;
    }
}