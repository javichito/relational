import { TOKEN_TYPES } from "./token.js";
import { MAX_VARCHAR_LENGTH } from "../utils/constants.js";
import ValidationError from "../execution-engine/errors/ValidationError.js";

const UNRESERVED_KEYWORDS = new Set([
    'TEXT', 'INTEGER', 'INT', 'BIGINT', 'SMALLINT', 'BOOLEAN', 'REAL',
    'FLOAT', 'FLOAT4', 'FLOAT8', 'DOUBLE', 'PRECISION', 'NUMERIC', 'DECIMAL',
    'CHAR', 'CHARACTER', 'VARCHAR', 'VARYING', 'BPCHAR',
    'DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'INTERVAL',
    'KEY', 'ACTION', 'CASCADE', 'RESTRICT', 'ZONE', 'WITHOUT',
    'SHARE', 'NOWAIT', 'SKIP', 'LOCKED', 'ONLY',
    'TRANSACTION', 'WORK', 'SAVEPOINT', 'RELEASE',
    'VIEW', 'REPLACE', 'IF', 'EXISTS',
    'DATABASE', 'SCHEMA', 'TABLE', 'TABLES', 'INDEX', 'INDEXES',
    'SHOW', 'DESCRIBE', 'ANALYZE', 'STATS',
    'COLUMN', 'COLUMNS', 'CONSTRAINTS',
    'OLD', 'NEW', 'NO', 'INCLUDE', 'CHECKPOINT', 'EXPLAIN', 'CHECK',
    'ABS', 'MOD', 'COALESCE', 'NULLIF', 'CAST', 'SET', 'DEFAULT', 'USING', 'VALUES'
]);

const CLAUSE_KEYWORDS = new Set([
    'FROM', 'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT', 'OFFSET', 'FOR',
    'UNION', 'INTERSECT', 'EXCEPT', 'ON', 'JOIN', 'INNER', 'LEFT', 'RIGHT',
    'FULL', 'CROSS', 'OUTER', 'NATURAL', 'INTO', 'VALUES', 'SET', 'RETURNING',
    'AND', 'OR', 'ASC', 'DESC', 'IS', 'IN', 'NOT', 'BETWEEN', 'LIKE', 'ILIKE',
    'AS', 'CASCADE', 'RESTRICT', 'WHEN', 'THEN', 'ELSE', 'END', 'BY', 'USING'
]);

export const MAX_PARSER_DEPTH = 256;

export default class Parser {
    constructor(lexer) {
        this.lexer = lexer;
        this.currentToken = lexer.getNextToken();
        this._depth = 0;
    }

    _withDepth(fn) {
        this._depth += 1;
        if (this._depth > MAX_PARSER_DEPTH) {
            this._depth -= 1;
            throw new ValidationError(
                `Statement exceeds maximum nesting depth (${MAX_PARSER_DEPTH})`,
                '54001'
            );
        }
        try {
            return fn();
        } finally {
            this._depth -= 1;
        }
    }

    eat(tokenType) {
        if (this.currentToken.type === tokenType) {
            this.currentToken = this.lexer.getNextToken();
        } else {
            throw new Error(`Parser error: Expected token type ${tokenType}, but got ${this.currentToken.type} with value ${this.currentToken.value}`);
        }
    }

    /**
     * Non-destructively peeks at the token immediately following `this.currentToken`.
     * @returns {import('./token.js').Token}
     */
    _peekNextToken() {
        const savedPos = this.lexer.position;
        const savedChar = this.lexer.currentChar;
        const nextTok = this.lexer.getNextToken();
        this.lexer.position = savedPos;
        this.lexer.currentChar = savedChar;
        return nextTok;
    }

    /**
     * Non-destructively peeks `count` tokens ahead of `this.currentToken`.
     * @param {number} count
     * @returns {Array<import('./token.js').Token>}
     */
    _peekTokens(count) {
        const savedPos = this.lexer.position;
        const savedChar = this.lexer.currentChar;
        const tokens = [];
        try {
            for (let i = 0; i < count; i++) {
                tokens.push(this.lexer.getNextToken());
            }
            return tokens;
        } finally {
            this.lexer.position = savedPos;
            this.lexer.currentChar = savedChar;
        }
    }

    /**
     * Returns true when `this.currentToken` starts a SELECT-level `WINDOW name AS (...)` clause
     * without reserving `WINDOW` as a keyword for table/column identifiers or unrelated aliases.
     * @returns {boolean}
     */
    _isWindowClauseStart() {
        if (!this._isContextualWord('WINDOW') || this.currentToken?.quoted) {
            return false;
        }
        const [tok1, tok2] = this._peekTokens(2);
        return Boolean(
            tok1 && this.isUnreservedIdentifierToken(tok1) &&
            tok2 && tok2.type === TOKEN_TYPES.KEYWORD && tok2.value === 'AS'
        );
    }

    /**
     * Checks whether a token can be used as an identifier (either a regular/quoted
     * identifier or an unreserved SQL keyword).
     * @param {Object} [token=this.currentToken]
     * @returns {boolean}
     */
    isUnreservedIdentifierToken(token = this.currentToken) {
        if (!token) return false;
        if (token.type === TOKEN_TYPES.IDENTIFIER) return true;
        return token.type === TOKEN_TYPES.KEYWORD && UNRESERVED_KEYWORDS.has(token.value);
    }

    /**
     * Consumes an identifier or unreserved keyword and normalizes it into an identifier token.
     * @param {string|null} [errorMessage=null]
     * @returns {{ type: string, value: string, rawValue: string|undefined, quoted: boolean }}
     */
    consumeIdentifier(errorMessage = null) {
        const token = this.currentToken;
        if (token.type === TOKEN_TYPES.IDENTIFIER) {
            this.eat(TOKEN_TYPES.IDENTIFIER);
            return {
                type: TOKEN_TYPES.IDENTIFIER,
                value: String(token.value).toLowerCase(),
                rawValue: token.rawValue,
                quoted: Boolean(token.quoted)
            };
        }
        if (token.type === TOKEN_TYPES.KEYWORD && UNRESERVED_KEYWORDS.has(token.value)) {
            this.eat(TOKEN_TYPES.KEYWORD);
            return {
                type: TOKEN_TYPES.IDENTIFIER,
                value: String(token.value).toLowerCase(),
                rawValue: undefined,
                quoted: false
            };
        }
        throw new Error(errorMessage || `Parser error: Expected identifier, but got ${token.type} with value ${token.value}`);
    }

    /**
     * Consumes any identifier or SQL keyword (used after `.` in qualified names like `table.column`).
     * @param {string|null} [errorMessage=null]
     * @returns {{ type: string, value: string, rawValue: string|undefined, quoted: boolean }}
     */
    consumeAnyIdentifierOrKeyword(errorMessage = null) {
        const token = this.currentToken;
        if (token.type === TOKEN_TYPES.IDENTIFIER) {
            this.eat(TOKEN_TYPES.IDENTIFIER);
            return {
                type: TOKEN_TYPES.IDENTIFIER,
                value: String(token.value).toLowerCase(),
                rawValue: token.rawValue,
                quoted: Boolean(token.quoted)
            };
        }
        if (token.type === TOKEN_TYPES.KEYWORD) {
            this.eat(TOKEN_TYPES.KEYWORD);
            return {
                type: TOKEN_TYPES.IDENTIFIER,
                value: String(token.value).toLowerCase(),
                rawValue: undefined,
                quoted: false
            };
        }
        throw new Error(errorMessage || `Parser error: Expected identifier, but got ${token.type} with value ${token.value}`);
    }

    /**
     * Checks whether the current (or given) token is an identifier or keyword
     * matching the specified uppercase word. Keeps auxiliary DDL clause words
     * unreserved so table/column names remain unaffected.
     * @param {string} word - Uppercase word to match
     * @param {Object} [token=this.currentToken] - Token to inspect
     * @returns {boolean}
     */
    _isContextualWord(word, token = this.currentToken) {
        if (!token) return false;
        if (token.type !== TOKEN_TYPES.IDENTIFIER && token.type !== TOKEN_TYPES.KEYWORD) return false;
        return String(token.value).toUpperCase() === word;
    }

    /**
     * Consumes the current token if it matches the given uppercase word, or throws.
     * @param {string} word - Expected uppercase word
     * @param {string|null} [errorMessage=null] - Custom error message on mismatch
     */
    _eatContextualWord(word, errorMessage = null) {
        if (!this._isContextualWord(word)) {
            throw new Error(errorMessage || `Parser error: Expected '${word}', but got ${this.currentToken?.value ?? this.currentToken?.type}`);
        }
        this.eat(this.currentToken.type);
    }

    /**
     * Non-destructively inspects whether the current token begins a subquery
     * (either `SELECT` or parenthesized `(SELECT ...)`), allowing `ANY/SOME/ALL (...)`
     * to distinguish subqueries from general array expressions.
     * @returns {boolean}
     */
    _isSubqueryStart() {
        const savedPos = this.lexer.position;
        const savedChar = this.lexer.currentChar;
        let tok = this.currentToken;
        try {
            while (tok && tok.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
                tok = this.lexer.getNextToken();
            }
            return Boolean(
                tok &&
                tok.type === TOKEN_TYPES.KEYWORD &&
                (tok.value === 'SELECT' || tok.value === 'VALUES' || tok.value === 'WITH')
            );
        } finally {
            this.lexer.position = savedPos;
            this.lexer.currentChar = savedChar;
        }
    }

    /**
     * Parses a SELECT statement.
     * @param {Object} [options] - Parser options.
     * @param {boolean} [options.includeTrailingClauses=true] - Whether to parse ORDER BY, LIMIT/OFFSET, and FOR locking clauses.
     * @returns {Object} SELECT_STATEMENT AST node.
     */
    parseSelectStatement(options = {}) {
        return this._withDepth(() => this._parseSelectStatementInner(options));
    }

    _parseSelectStatementInner({ includeTrailingClauses = true } = {}) {
        this.eat(TOKEN_TYPES.KEYWORD);

        let distinct = false;
        let distinctOn = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD) {
            if (this.currentToken.value === 'DISTINCT') {
                this.eat(TOKEN_TYPES.KEYWORD);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ON') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                    if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_OPEN) {
                        const err = new Error(
                            `Parser error: Expected '(' after DISTINCT ON, got ${this.currentToken?.value ?? this.currentToken?.type}`
                        );
                        err.sqlState = '42601';
                        throw err;
                    }
                    this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                    if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_CLOSE) {
                        const err = new Error('Parser error: DISTINCT ON requires at least one expression');
                        err.sqlState = '42601';
                        throw err;
                    }
                    distinctOn = [];
                    while (true) {
                        distinctOn.push(this.parseExpression());
                        if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                            this.eat(TOKEN_TYPES.COMMA);
                        } else {
                            break;
                        }
                    }
                    this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                } else {
                    distinct = true;
                }
            } else if (this.currentToken.value === 'ALL') {
                this.eat(TOKEN_TYPES.KEYWORD);
                distinct = false;
            }
        }

        // Supports selecting no values
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
            return {
                type: 'SELECT_STATEMENT',
                distinct,
                ...(distinctOn ? { distinctOn } : {}),
                columns: [], // Structured empty list
                from: null,
                where: null,
                groupBy: null,
                having: null,
                orderBy: null,
                limit: null,
                offset: null,
                forLock: null
            };
        }

        const emptySelectKeywords = new Set([
            'FROM', 'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT', 'OFFSET',
            'UNION', 'INTERSECT', 'EXCEPT', 'FOR'
        ]);
        const hasEmptySelectList = this.currentToken.type === TOKEN_TYPES.EOF
            || this.currentToken.type === TOKEN_TYPES.PARENTHESIS_CLOSE
            || (this.currentToken.type === TOKEN_TYPES.KEYWORD && emptySelectKeywords.has(this.currentToken.value));
        const columns = hasEmptySelectList ? [] : this.parseSelectList();

        let from = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM') {
            from = this.parseFromClause();
        }

        let where = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WHERE') {
            this.eat(TOKEN_TYPES.KEYWORD);
            where = {
                type: 'WHERE_CLAUSE',
                expression: this.parseExpression()
            };
        }

        let groupBy = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'GROUP') {
            groupBy = this.parseGroupByClause();
        }

        let having = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'HAVING') {
            having = this.parseHavingClause();
        }

        let windows = null;
        if (this._isWindowClauseStart()) {
            windows = this.parseWindowClause();
        }

        let orderBy = null;
        let limit = null;
        let offset = null;
        let forLock = null;
        if (includeTrailingClauses) {
            ({ orderBy, limit, offset, forLock } = this._parseTrailingSelectClauses());
        }

        return {
            type: 'SELECT_STATEMENT',
            distinct,
            ...(distinctOn ? { distinctOn } : {}),
            columns,
            from,
            where,
            groupBy,
            having,
            ...(windows ? { windows } : {}),
            orderBy,
            limit,
            offset,
            forLock
        };
    }

    /**
     * Parses trailing ORDER BY, LIMIT/OFFSET, and FOR locking clauses.
     * @returns {{ orderBy: Object|null, limit: Object|null, offset: Object|null, forLock: Object|null }}
     */
    _parseTrailingSelectClauses() {
        let orderBy = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ORDER') {
            orderBy = this.parseOrderByClause();
        }

        let limit = null;
        let offset = null;
        if (
            this.currentToken.type === TOKEN_TYPES.KEYWORD
            && (this.currentToken.value === 'LIMIT' || this.currentToken.value === 'OFFSET')
        ) {
            const limitClause = this.parseLimitClause();
            limit = limitClause.limit;
            offset = limitClause.offset;
        }

        const forLock = this.parseLockingClause();

        return { orderBy, limit, offset, forLock };
    }

    /**
     * Attaches a parsed WITH CTE list to a statement AST node, preserving nested
     * scopes when an outer WITH wraps a parenthesized inner WITH query.
     * @param {Object} stmt - Target statement AST node.
     * @param {Array<Object>} ctes - Parsed CTE definition nodes for the outer WITH clause.
     * @returns {Object} The statement AST node with CTE metadata attached.
     */
    _attachCtes(stmt, ctes) {
        if (!ctes || ctes.length === 0) return stmt;
        if (stmt.cteScopes) {
            stmt.cteScopes = [ctes, ...stmt.cteScopes];
        } else if (stmt.ctes) {
            stmt.cteScopes = [ctes, stmt.ctes];
            delete stmt.ctes;
        } else {
            stmt.ctes = ctes;
        }
        return stmt;
    }

    /**
     * Parses a SQL `WITH` clause:
     * `WITH cte_name [(col1, ...)] AS [[NOT] MATERIALIZED] ( <query> ) [, ...]`
     * Rejects `WITH RECURSIVE` with SQLSTATE `0A000` and duplicate CTE names with `42P07`.
     * @returns {Array<{ type: 'CTE_DEFINITION', name: string, columnAliases: string[]|null, materialized: boolean|null, query: Object }>}
     */
    parseWithClause() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT WITH

        if (!this.currentToken.quoted && this._isContextualWord('RECURSIVE')) {
            throw new ValidationError('WITH RECURSIVE is not yet supported', '0A000');
        }

        const syntaxError = (msg) => {
            const err = new Error(msg);
            err.sqlState = '42601';
            return err;
        };

        const ctes = [];
        const seenNames = new Set();

        while (true) {
            if (!this.isUnreservedIdentifierToken()) {
                throw syntaxError(
                    `Parser error: Expected CTE name in WITH clause, got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
            }
            const name = this.consumeIdentifier('Parser error: Expected CTE name in WITH clause').value;
            if (seenNames.has(name)) {
                throw new ValidationError(`WITH query name "${name}" specified more than once`, '42P07');
            }
            seenNames.add(name);

            let columnAliases = null;
            if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
                columnAliases = this._parseParenthesizedColumnList();
                const seenCols = new Set();
                for (const col of columnAliases) {
                    if (seenCols.has(col)) {
                        throw new ValidationError(`column name "${col}" specified more than once`, '42701');
                    }
                    seenCols.add(col);
                }
            }

            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'AS') {
                throw syntaxError(
                    `Parser error: Expected 'AS' after CTE name '${name}', got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
            }
            this.eat(TOKEN_TYPES.KEYWORD); // EAT AS

            let materialized = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NOT') {
                this.eat(TOKEN_TYPES.KEYWORD); // EAT NOT
                if (this.currentToken.quoted || !this._isContextualWord('MATERIALIZED')) {
                    throw syntaxError(
                        `Parser error: Expected 'MATERIALIZED' after 'NOT' in WITH clause, got ${this.currentToken?.value ?? this.currentToken?.type}`
                    );
                }
                this.eat(this.currentToken.type); // EAT MATERIALIZED
                materialized = false;
            } else if (!this.currentToken.quoted && this._isContextualWord('MATERIALIZED')) {
                this.eat(this.currentToken.type); // EAT MATERIALIZED
                materialized = true;
            }

            if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_OPEN) {
                throw syntaxError(
                    `Parser error: Expected '(' for CTE '${name}' query body, got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            const query = this.parseSelectOrSetOperation({ consumeSemicolon: false });
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);

            ctes.push({
                type: 'CTE_DEFINITION',
                name,
                columnAliases,
                materialized,
                query
            });

            if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                continue;
            }
            break;
        }

        return ctes;
    }

    /**
     * Parses a statement prefixed by a `WITH` clause (`SELECT`, set operation, `INSERT`, `UPDATE`, or `DELETE`).
     * @returns {Object} Statement AST node with CTE definitions attached.
     */
    parseWithStatement() {
        const ctes = this.parseWithClause();
        let stmt;
        if (
            (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SELECT') ||
            this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN
        ) {
            stmt = this.parseSelectOrSetOperation();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'INSERT') {
            stmt = this.parseInsertStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UPDATE') {
            stmt = this.parseUpdateStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DELETE') {
            stmt = this.parseDeleteStatement();
        } else {
            const err = new Error(
                `Parser error: Expected SELECT, INSERT, UPDATE, or DELETE after WITH clause, got ${this.currentToken?.value ?? this.currentToken?.type}`
            );
            err.sqlState = '42601';
            throw err;
        }
        return this._attachCtes(stmt, ctes);
    }

    /**
     * Parses a SELECT statement followed by optional set operations (UNION, INTERSECT, EXCEPT)
     * and trailing ORDER BY / LIMIT / OFFSET / FOR locking clauses.
     * Implements PostgreSQL precedence: INTERSECT > UNION = EXCEPT, left-to-right.
     * @param {Object} [options] - Parser options.
     * @param {boolean} [options.consumeSemicolon=true] - Whether to consume a trailing semicolon.
     * @returns {Object} AST node — either SELECT_STATEMENT or SET_OPERATION.
     */
    parseSelectOrSetOperation(options = {}) {
        return this._withDepth(() => this._parseSelectOrSetOperationInner(options));
    }

    _parseSelectOrSetOperationInner({ consumeSemicolon = true } = {}) {
        let ctes = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
            ctes = this.parseWithClause();
        }

        let { node: left, parenthesized } = this._parseIntersectChainWithInfo();

        while (
            this.currentToken.type === TOKEN_TYPES.KEYWORD &&
            (this.currentToken.value === 'UNION' || this.currentToken.value === 'EXCEPT')
        ) {
            const operator = this.currentToken.value;
            this.eat(TOKEN_TYPES.KEYWORD);
            const all = this._parseSetOperationModifier();
            const { node: right } = this._parseIntersectChainWithInfo();
            left = {
                type: 'SET_OPERATION',
                operator,
                all,
                left,
                right,
                orderBy: null,
                limit: null,
                offset: null,
                forLock: null
            };
            parenthesized = false;
        }

        const { orderBy, limit, offset, forLock } = this._parseTrailingSelectClauses();
        const hasTrailing = Boolean(orderBy || limit !== null || offset !== null || forLock);
        if (hasTrailing) {
            const hasExisting = Boolean(
                left.orderBy || left.limit !== null || left.offset !== null || left.distinctOn
            );
            // Preserve inner ordering/limiting before applying outer clauses when a parenthesized branch already has its own
            if (parenthesized && hasExisting) {
                if (!left.outerModifiers) {
                    left.outerModifiers = [];
                }
                left.outerModifiers.push({ orderBy, limit, offset });
                if (forLock) {
                    left.forLock = forLock;
                }
            } else {
                if (orderBy) left.orderBy = orderBy;
                if (limit !== null) left.limit = limit;
                if (offset !== null) left.offset = offset;
                if (forLock) left.forLock = forLock;
            }
        }

        if (consumeSemicolon && this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        if (ctes) {
            this._attachCtes(left, ctes);
        }

        return left;
    }

    /**
     * Parses a chain of INTERSECT operations (higher precedence than UNION/EXCEPT).
     * @returns {Object} AST node.
     */
    parseIntersectChain() {
        return this._parseIntersectChainWithInfo().node;
    }

    /**
     * Parses a chain of INTERSECT operations along with whether it was a single parenthesized operand.
     * @returns {{ node: Object, parenthesized: boolean }}
     */
    _parseIntersectChainWithInfo() {
        let { node: left, parenthesized } = this._parseSetOperandWithInfo();

        while (
            this.currentToken.type === TOKEN_TYPES.KEYWORD &&
            this.currentToken.value === 'INTERSECT'
        ) {
            this.eat(TOKEN_TYPES.KEYWORD);
            const all = this._parseSetOperationModifier();
            const { node: right } = this._parseSetOperandWithInfo();
            left = {
                type: 'SET_OPERATION',
                operator: 'INTERSECT',
                all,
                left,
                right,
                orderBy: null,
                limit: null,
                offset: null,
                forLock: null
            };
            parenthesized = false;
        }

        return { node: left, parenthesized };
    }

    /**
     * Parses a single set operand — either a SELECT statement or a parenthesized set expression.
     * @returns {Object} AST node.
     */
    parseSetOperand() {
        return this._parseSetOperandWithInfo().node;
    }

    /**
     * Parses a single set operand, tracking whether it was wrapped in parentheses.
     * Unparenthesized SELECT operands stop before ORDER BY/LIMIT/OFFSET/FOR so trailing clauses
     * bind to the enclosing set operation per PostgreSQL grammar.
     * @returns {{ node: Object, parenthesized: boolean }}
     */
    _parseSetOperandWithInfo() {
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            const inner = this.parseSelectOrSetOperation({ consumeSemicolon: false });
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return { node: inner, parenthesized: true };
        }
        if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'SELECT') {
            const err = new Error(
                `Parser error: Expected 'SELECT' in query, got ${this.currentToken?.value ?? this.currentToken?.type}`
            );
            err.sqlState = '42601';
            throw err;
        }
        return {
            node: this.parseSelectStatement({ includeTrailingClauses: false }),
            parenthesized: false
        };
    }

    /**
     * Consumes optional ALL or DISTINCT modifier after a set operation keyword.
     * @returns {boolean} True if ALL, false if DISTINCT or no modifier (default is DISTINCT).
     */
    _parseSetOperationModifier() {
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ALL') {
            this.eat(TOKEN_TYPES.KEYWORD);
            return true;
        }
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DISTINCT') {
            this.eat(TOKEN_TYPES.KEYWORD);
            return false;
        }
        return false;
    }

    /**
     * Parses optional row-level locking clauses (FOR UPDATE, FOR SHARE,
     * FOR NO KEY UPDATE, FOR KEY SHARE) with optional NOWAIT or SKIP LOCKED modifiers.
     * @returns {{ lockMode: string, option: string|null } | null}
     */
    parseLockingClause() {
        if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'FOR') {
            return null;
        }
        this.eat(TOKEN_TYPES.KEYWORD); // FOR

        const validModes = ['UPDATE', 'SHARE'];
        let lockMode;

        // FOR NO KEY UPDATE / FOR KEY SHARE
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NO') {
            this.eat(TOKEN_TYPES.KEYWORD); // NO
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'KEY') {
                throw new Error(`Parse error: Expected KEY after FOR NO, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // KEY
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'UPDATE') {
                throw new Error(`Parse error: Expected UPDATE after FOR NO KEY, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // UPDATE
            lockMode = 'NO KEY UPDATE';
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'KEY') {
            this.eat(TOKEN_TYPES.KEYWORD); // KEY
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'SHARE') {
                throw new Error(`Parse error: Expected SHARE after FOR KEY, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // SHARE
            lockMode = 'KEY SHARE';
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && validModes.includes(this.currentToken.value)) {
            lockMode = this.currentToken.value;
            this.eat(TOKEN_TYPES.KEYWORD);
        } else {
            throw new Error(`Parse error: Expected UPDATE, SHARE, NO KEY UPDATE, or KEY SHARE after FOR, but got ${this.currentToken.value}`);
        }

        // Optional NOWAIT or SKIP LOCKED modifier
        let option = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NOWAIT') {
            option = 'NOWAIT';
            this.eat(TOKEN_TYPES.KEYWORD);
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SKIP') {
            this.eat(TOKEN_TYPES.KEYWORD); // SKIP
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'LOCKED') {
                throw new Error(`Parse error: Expected LOCKED after SKIP, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // LOCKED
            option = 'SKIP LOCKED';
        }

        return { lockMode, option };
    }

    parseLimitClause() {
        let limit = { type: 'LITERAL', value: null, dataType: 'NULL' };
        let offset = { type: 'LITERAL', value: 0, dataType: 'NUMBER' };
        let hasLimit = false;
        let hasOffset = false;

        while (
            this.currentToken.type === TOKEN_TYPES.KEYWORD &&
            ((this.currentToken.value === 'LIMIT' && !hasLimit) ||
             (this.currentToken.value === 'OFFSET' && !hasOffset))
        ) {
            if (this.currentToken.value === 'LIMIT') {
                this.eat(TOKEN_TYPES.KEYWORD); // EAT LIMIT
                limit = this.parseExpression();
                hasLimit = true;
            } else {
                this.eat(TOKEN_TYPES.KEYWORD); // EAT OFFSET
                offset = this.parseExpression();
                hasOffset = true;
            }
        }

        return {
            type: 'LIMIT_CLAUSE',
            limit,
            offset
        };
    }

    /**
     * Parses a single FROM item (table reference and any chained explicit JOINs).
     * Explicit JOINs bind tighter than comma-separated implicit CROSS JOINs per SQL grammar.
     * @returns {Object} TABLE_REFERENCE or JOIN_CLAUSE AST node.
     */
    parseFromItem() {
        return this._withDepth(() => this._parseFromItemInner());
    }

    _parseFromItemInner() {
        let item = this.parseFromTable();

        while (
            this.currentToken.type === TOKEN_TYPES.KEYWORD &&
            ['INNER', 'LEFT', 'RIGHT', 'FULL', 'CROSS', 'JOIN'].includes(this.currentToken.value)
        ) {
            item = this.parseJoinClause(item);
        }

        return item;
    }

    parseFromClause() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT FROM

        let from = this.parseFromItem();

        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            const right = this.parseFromItem();
            from = {
                type: 'JOIN_CLAUSE',
                joinType: 'CROSS',
                left: from,
                right,
                condition: null
            };
        }

        return {
            type: 'FROM_CLAUSE',
            from
        };
    }

    parseJoinClause(left) {
        let joinType;

        if (this.currentToken.value === 'JOIN') {
            joinType = 'INNER';
        } else {
            joinType = this.currentToken.value;
            this.eat(TOKEN_TYPES.KEYWORD);
            if (joinType !== 'CROSS' && this.currentToken.value === 'OUTER') {
                this.eat(TOKEN_TYPES.KEYWORD);
            }
        }

        if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'JOIN') {
            throw new Error(`Parser error: Expected JOIN after ${joinType}, got ${this.currentToken.value}`);
        }
        this.eat(TOKEN_TYPES.KEYWORD); // EAT JOIN

        const right = this.parseFromTable();
        if (joinType === 'CROSS') {
            return {
                type: 'JOIN_CLAUSE',
                joinType: 'CROSS',
                left,
                right,
                condition: null
            };
        }

        let condition = null;

        if (this.currentToken.value === 'ON') {
            this.eat(TOKEN_TYPES.KEYWORD);
            condition = {
                type: 'ON_CONDITION',
                expression: this.parseExpression()
            };
        } else if (this.currentToken.value === 'USING') {
            this.eat(TOKEN_TYPES.KEYWORD);
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            const columns = [];
            columns.push(this.consumeIdentifier().value);
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                columns.push(this.consumeIdentifier().value);
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            condition = {
                type: 'USING_CONDITION',
                columns
            };
        } else if (this.currentToken.value === 'NATURAL') {
            this.eat(TOKEN_TYPES.KEYWORD);
            condition = {
                type: 'NATURAL_CONDITION'
            };
        } else {
            throw new Error('Parser error: JOIN condition (ON, USING, or NATURAL) expected.');
        }

        return {
            type: 'JOIN_CLAUSE',
            joinType,
            left,
            right,
            condition
        };
    }

    parseGroupByClause() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT GROUP
        this.eat(TOKEN_TYPES.KEYWORD); // EAT BY

        const groupByExpressions = [this.parseExpression()];

        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            groupByExpressions.push(this.parseExpression());
        }

        return {
            type: 'GROUP_BY_CLAUSE',
            groupByExpressions
        };
    }

    parseHavingClause() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT HAVING
        const expression = this.parseExpression();
        return {
            type: 'HAVING_CLAUSE',
            expression
        };
    }

    /**
     * Parses an optional schema-qualified table identifier (`[schema.]table`).
     * @returns {{ schemaName: string | null, tableName: string }} Parsed schema and table names.
     */
    parseQualifiedTableName() {
        const firstIdentifier = this.consumeIdentifier().value;

        if (this.currentToken.type === TOKEN_TYPES.DOT) {
            this.eat(TOKEN_TYPES.DOT);
            const tableName = this.consumeAnyIdentifierOrKeyword().value;
            return { schemaName: firstIdentifier, tableName };
        }

        return { schemaName: null, tableName: firstIdentifier };
    }

    _parseTableFunctionCall(upperName) {
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
        const args = [];
        if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
            args.push(this.parseExpression());
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                args.push(this.parseExpression());
            }
        }
        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);

        let alias = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
            this.eat(TOKEN_TYPES.KEYWORD);
            alias = this.consumeAnyIdentifierOrKeyword().value;
        } else if (
            !this._isWindowClauseStart() &&
            (
                this.currentToken.type === TOKEN_TYPES.IDENTIFIER ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD &&
                    UNRESERVED_KEYWORDS.has(this.currentToken.value) &&
                    !CLAUSE_KEYWORDS.has(this.currentToken.value))
            )
        ) {
            alias = this.consumeIdentifier().value;
        }

        let columnAliases = null;
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            columnAliases = this._parseParenthesizedColumnList();
        }

        return {
            type: 'TABLE_FUNCTION',
            functionName: upperName,
            arguments: args,
            alias: alias || upperName.toLowerCase(),
            columnAliases
        };
    }

    parseFromTable() {
        if (
            this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
            ['unnest', 'generate_series'].includes(String(this.currentToken.value).toLowerCase()) &&
            this._peekNextToken().type === TOKEN_TYPES.PARENTHESIS_OPEN
        ) {
            const upperName = String(this.currentToken.value).toUpperCase();
            this.eat(TOKEN_TYPES.IDENTIFIER);
            return this._parseTableFunctionCall(upperName);
        }
        if (this.isUnreservedIdentifierToken()) {
            const { schemaName, tableName } = this.parseQualifiedTableName();
            if (
                schemaName &&
                schemaName.toLowerCase() === 'pg_catalog' &&
                ['unnest', 'generate_series'].includes(String(tableName).toLowerCase()) &&
                this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN
            ) {
                return this._parseTableFunctionCall(String(tableName).toUpperCase());
            }
            let alias = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
                this.eat(TOKEN_TYPES.KEYWORD);
                alias = this.consumeAnyIdentifierOrKeyword().value;
            } else if (
                !this._isWindowClauseStart() &&
                (
                    this.currentToken.type === TOKEN_TYPES.IDENTIFIER ||
                    (this.currentToken.type === TOKEN_TYPES.KEYWORD &&
                        UNRESERVED_KEYWORDS.has(this.currentToken.value) &&
                        !CLAUSE_KEYWORDS.has(this.currentToken.value))
                )
            ) {
                alias = this.consumeIdentifier().value;
            }
            return {
                type: 'TABLE_REFERENCE',
                schemaName,
                tableName,
                alias
            };
        } else if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            if (
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'SELECT' || this.currentToken.value === 'WITH')) ||
                this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN
            ) {
                const subquery = this.parseSelectOrSetOperation({ consumeSemicolon: false });
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);

                let alias = null;
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                    alias = this.consumeAnyIdentifierOrKeyword().value;
                } else if (
                    !this._isWindowClauseStart() &&
                    (
                        this.currentToken.type === TOKEN_TYPES.IDENTIFIER ||
                        (this.currentToken.type === TOKEN_TYPES.KEYWORD &&
                            UNRESERVED_KEYWORDS.has(this.currentToken.value) &&
                            !CLAUSE_KEYWORDS.has(this.currentToken.value))
                    )
                ) {
                    alias = this.consumeIdentifier().value;
                }

                if (!alias) {
                    const err = new Error('Parser error: subquery in FROM must have an alias');
                    err.sqlState = '42601';
                    throw err;
                }

                let columnAliases = null;
                if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
                    columnAliases = this._parseParenthesizedColumnList();
                }

                return {
                    type: 'DERIVED_TABLE',
                    subquery,
                    alias,
                    columnAliases
                };
            }
            const from = this.parseFromItem();
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return from;
        } else {
            throw new Error('Parser error: Table name or subquery expected in FROM clause.');
        }
    }

    /**
     * Parses a comma-separated list of `ORDER BY` items (`expr [ASC|DESC] [NULLS FIRST|LAST]`).
     * Shared by query-level `ORDER BY`, aggregate `ORDER BY`, and window `OVER (ORDER BY ...)` clauses.
     * @returns {Array<{ expression: Object, order: string, nullsOrder?: string }>}
     */
    _parseOrderByItemList() {
        const parseOrderByItem = () => {
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'ASC' || this.currentToken.value === 'DESC')) {
                throw new Error(`Parser error: expression expected before ${this.currentToken.value}`);
            }
            const expression = this.parseExpression();
            let order = 'ASC';
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'ASC' || this.currentToken.value === 'DESC')) {
                order = this.currentToken.value;
                this.eat(TOKEN_TYPES.KEYWORD);
            }
            let nullsOrder = null;
            if (this._isContextualWord('NULLS') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                if (this._isContextualWord('FIRST') && !this.currentToken.quoted) {
                    this.eat(this.currentToken.type);
                    nullsOrder = 'FIRST';
                } else if (this._isContextualWord('LAST') && !this.currentToken.quoted) {
                    this.eat(this.currentToken.type);
                    nullsOrder = 'LAST';
                } else {
                    throw new Error(`Parser error: Expected FIRST or LAST after NULLS, got ${this.currentToken?.value ?? this.currentToken?.type}`);
                }
            }
            return { expression, order, ...(nullsOrder ? { nullsOrder } : {}) };
        };

        const orderByExpressions = [parseOrderByItem()];
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            orderByExpressions.push(parseOrderByItem());
        }
        return orderByExpressions;
    }

    parseOrderByClause() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT ORDER
        this.eat(TOKEN_TYPES.KEYWORD); // EAT BY

        return {
            type: 'ORDER_BY_CLAUSE',
            orderByExpressions: this._parseOrderByItemList()
        };
    }

    // Grammar rule: expression_list -> expression (AS expression identifier) (COMMA expression)*
    parseSelectList() {
        const expressions = [this.parseSelectExpression()];

        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            expressions.push(this.parseSelectExpression());
        }

        return expressions;
    }

    parseSelectExpression() {
        if (this.currentToken.type === TOKEN_TYPES.ASTERISK) {
            this.eat(TOKEN_TYPES.ASTERISK);
            return {
                type: 'SELECT_EXPRESSION',
                expression: { type: 'ASTERISK', value: '*' }
            };
        }

        const expression = this.parseExpression();

        // Handle table.* and schema.table.* qualified wildcard syntax
        if (expression.type === 'SCOPED_IDENTIFIER' && expression.attribute === '*') {
            const qualifiedAsterisk = { type: 'QUALIFIED_ASTERISK', table: expression.table };
            if (expression.schema) {
                qualifiedAsterisk.schema = expression.schema;
            }
            return {
                type: 'SELECT_EXPRESSION',
                expression: qualifiedAsterisk
            };
        }

        let alias = null;

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
            this.eat(TOKEN_TYPES.KEYWORD);
            const aliasToken = this.currentToken;
            if (aliasToken.type === TOKEN_TYPES.IDENTIFIER || aliasToken.type === TOKEN_TYPES.STRING || aliasToken.type === TOKEN_TYPES.KEYWORD) {
                this.eat(aliasToken.type);
            } else {
                this.eat(TOKEN_TYPES.IDENTIFIER);
            }
            // Preserve exact case for double-quoted aliases (e.g. AS "TABLE_CAT" for JDBC)
            if (aliasToken.quoted && aliasToken.rawValue !== undefined) {
                alias = aliasToken.rawValue;
            } else if (aliasToken.type === TOKEN_TYPES.KEYWORD) {
                alias = String(aliasToken.value).toLowerCase();
            } else {
                alias = aliasToken.value;
            }
        } else if (
            !this._isWindowClauseStart() &&
            (
                this.currentToken.type === TOKEN_TYPES.IDENTIFIER ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD &&
                    UNRESERVED_KEYWORDS.has(this.currentToken.value) &&
                    !CLAUSE_KEYWORDS.has(this.currentToken.value))
            )
        ) {
            const aliasToken = this.currentToken;
            this.eat(aliasToken.type);
            if (aliasToken.quoted && aliasToken.rawValue !== undefined) {
                alias = aliasToken.rawValue;
            } else if (aliasToken.type === TOKEN_TYPES.KEYWORD) {
                alias = String(aliasToken.value).toLowerCase();
            } else {
                alias = aliasToken.value;
            }
        }

        return {
            type: 'SELECT_EXPRESSION',
            expression,
            ...(alias && {
                alias: {
                    type: 'IDENTIFIER',
                    value: alias
                }
            })
        };
    }

    parseExpression() {
        return this._withDepth(() => this.parseOr());
    }

    parseOr() {
        let node = this.parseAnd();
        while (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value.toUpperCase() === 'OR') {
            const operator = this.currentToken.value.toUpperCase();
            this.eat(TOKEN_TYPES.KEYWORD);
            node = { type: 'BINARY_EXPRESSION', left: node, operator, right: this.parseAnd() };
        }
        return node;
    }

    parseAnd() {
        let node = this.parseNot();
        while (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value.toUpperCase() === 'AND') {
            const operator = this.currentToken.value.toUpperCase();
            this.eat(TOKEN_TYPES.KEYWORD);
            node = { type: 'BINARY_EXPRESSION', left: node, operator, right: this.parseNot() };
        }
        return node;
    }

    parseNot() {
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NOT') {
            this.eat(TOKEN_TYPES.KEYWORD);
            return this._withDepth(() => ({ type: 'UNARY_EXPRESSION', operator: 'NOT', right: this.parseNot() }));
        }
        return this.parseComparison();
    }

    /**
     * Parses a quantified comparison rhs after `operator ANY|SOME|ALL`, distinguishing
     * a subquery `(SELECT ...)` from a general array expression `(array_expr)`.
     * @param {Object} leftNode - Left operand AST node
     * @param {string} operator - Comparison or LIKE/ILIKE operator
     * @returns {Object} SUBQUERY_ANY, SUBQUERY_ALL, or ARRAY_QUANTIFIED_EXPRESSION AST node
     */
    _parseQuantifiedComparison(leftNode, operator) {
        const quantifier = this.currentToken.value;
        this.eat(TOKEN_TYPES.KEYWORD);
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
        if (this._isSubqueryStart()) {
            const subquery = this.parseSelectOrSetOperation({ consumeSemicolon: false });
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            const nodeType = quantifier === 'ALL' ? 'SUBQUERY_ALL' : 'SUBQUERY_ANY';
            return { type: nodeType, left: leftNode, operator, subquery };
        }
        const arrayExpr = this.parseExpression();
        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        return {
            type: 'ARRAY_QUANTIFIED_EXPRESSION',
            left: leftNode,
            operator,
            quantifier: quantifier === 'ALL' ? 'ALL' : 'ANY',
            arrayExpr
        };
    }

    parseComparison() {
        let node = this.parseConcat();

        while (true) {
            const token = this.currentToken;
            if ([
                TOKEN_TYPES.LESS_THAN,
                TOKEN_TYPES.MORE_THAN,
                TOKEN_TYPES.LESS_THAN_OR_EQUAL,
                TOKEN_TYPES.GREATER_THAN_OR_EQUAL,
                TOKEN_TYPES.EQUAL,
                TOKEN_TYPES.NOT_EQUAL,
                TOKEN_TYPES.REGEX_MATCH,
                TOKEN_TYPES.REGEX_NOT_MATCH,
                TOKEN_TYPES.REGEX_IMATCH,
                TOKEN_TYPES.REGEX_NOT_IMATCH,
                TOKEN_TYPES.AT_GT,
                TOKEN_TYPES.LT_AT,
                TOKEN_TYPES.QUESTION,
                TOKEN_TYPES.QUESTION_PIPE,
                TOKEN_TYPES.QUESTION_AMP
            ].includes(token.type)) {
                this.eat(token.type);
                const mappedOperator = [
                    TOKEN_TYPES.AT_GT,
                    TOKEN_TYPES.LT_AT,
                    TOKEN_TYPES.QUESTION,
                    TOKEN_TYPES.QUESTION_PIPE,
                    TOKEN_TYPES.QUESTION_AMP
                ].includes(token.type) ? token.value : token.type;

                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && ['ANY', 'SOME', 'ALL'].includes(this.currentToken.value)) {
                    node = this._parseQuantifiedComparison(node, mappedOperator);
                } else {
                    node = { type: 'BINARY_EXPRESSION', left: node, operator: mappedOperator, right: this.parseConcat() };
                }
            } else if (token.type === TOKEN_TYPES.KEYWORD && (token.value === 'LIKE' || token.value === 'ILIKE')) {
                const op = token.value;
                this.eat(TOKEN_TYPES.KEYWORD);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && ['ANY', 'SOME', 'ALL'].includes(this.currentToken.value)) {
                    node = this._parseQuantifiedComparison(node, op);
                } else {
                    node = { type: 'BINARY_EXPRESSION', left: node, operator: op, right: this.parseConcat() };
                }
            } else if (token.type === TOKEN_TYPES.KEYWORD && token.value === 'IN') {
                this.eat(TOKEN_TYPES.KEYWORD); // EAT IN
                this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'SELECT' || this.currentToken.value === 'WITH')) {
                    const subquery = this.parseSelectOrSetOperation({ consumeSemicolon: false });
                    this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                    node = { type: 'SUBQUERY_IN', left: node, subquery, negated: false };
                } else {
                    const values = [];
                    if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
                        values.push(this.parseExpression());
                        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                            this.eat(TOKEN_TYPES.COMMA);
                            values.push(this.parseExpression());
                        }
                    }
                    this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                    node = { type: 'IN_LIST_EXPRESSION', left: node, values, negated: false };
                }
            } else if (token.type === TOKEN_TYPES.KEYWORD && (token.value === 'BETWEEN' || token.value === 'NOT')) {
                let isNot = false;
                if (token.value === 'NOT') {
                    this.eat(TOKEN_TYPES.KEYWORD); // EAT NOT

                    // NOT IN (subquery or value list)
                    if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IN') {
                        this.eat(TOKEN_TYPES.KEYWORD); // EAT IN
                        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'SELECT' || this.currentToken.value === 'WITH')) {
                            const subquery = this.parseSelectOrSetOperation({ consumeSemicolon: false });
                            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                            node = { type: 'SUBQUERY_IN', left: node, subquery, negated: true };
                        } else {
                            const values = [];
                            if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
                                values.push(this.parseExpression());
                                while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                                    this.eat(TOKEN_TYPES.COMMA);
                                    values.push(this.parseExpression());
                                }
                            }
                            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                            node = { type: 'IN_LIST_EXPRESSION', left: node, values, negated: true };
                        }
                        continue;
                    }

                    // NOT LIKE / NOT ILIKE (with optional ANY/SOME/ALL)
                    if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'LIKE' || this.currentToken.value === 'ILIKE')) {
                        const op = this.currentToken.value;
                        this.eat(TOKEN_TYPES.KEYWORD);
                        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && ['ANY', 'SOME', 'ALL'].includes(this.currentToken.value)) {
                            node = this._parseQuantifiedComparison(node, `NOT_${op}`);
                        } else {
                            node = {
                                type: 'UNARY_EXPRESSION',
                                operator: 'NOT',
                                right: { type: 'BINARY_EXPRESSION', left: node, operator: op, right: this.parseConcat() }
                            };
                        }
                        continue;
                    }

                    if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'BETWEEN')) {
                        throw new Error(`Expected BETWEEN, IN, or LIKE after NOT in comparison, got ${this.currentToken.value}`);
                    }
                    isNot = true;
                }
                this.eat(TOKEN_TYPES.KEYWORD); // EAT BETWEEN
                const lowerBound = this.parseConcat();
                if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AND')) {
                    throw new Error(`Expected AND after BETWEEN lower bound, got ${this.currentToken.value}`);
                }
                this.eat(TOKEN_TYPES.KEYWORD); // EAT AND
                const upperBound = this.parseConcat();
                node = { type: 'BETWEEN_EXPRESSION', left: node, lowerBound, upperBound };
                if (isNot) {
                    node = { type: 'UNARY_EXPRESSION', operator: 'NOT', right: node };
                }
            } else if (token.type === TOKEN_TYPES.KEYWORD && token.value.toUpperCase() === 'IS') {
                this.eat(TOKEN_TYPES.KEYWORD); // EAT IS
                let isNot = false;
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value.toUpperCase() === 'NOT') {
                    isNot = true;
                    this.eat(TOKEN_TYPES.KEYWORD); // EAT NOT
                }
                if (this.currentToken.type === TOKEN_TYPES.NULL) {
                    this.eat(TOKEN_TYPES.NULL);
                    node = { type: 'IS_NULL_EXPRESSION', left: node, isNot };
                } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DISTINCT') {
                    this.eat(TOKEN_TYPES.KEYWORD); // DISTINCT
                    if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'FROM') {
                        throw new Error(`Parser error: Expected FROM after IS ${isNot ? 'NOT ' : ''}DISTINCT, got ${this.currentToken?.value ?? this.currentToken?.type}`);
                    }
                    this.eat(TOKEN_TYPES.KEYWORD); // FROM
                    const right = this.parseConcat();
                    node = { type: 'IS_DISTINCT_FROM_EXPRESSION', left: node, right, isNot };
                } else if (this.currentToken.type === TOKEN_TYPES.BOOLEAN) {
                    const target = this.currentToken.value ? 'TRUE' : 'FALSE';
                    this.eat(TOKEN_TYPES.BOOLEAN);
                    node = { type: 'IS_BOOLEAN_TEST_EXPRESSION', left: node, target, isNot };
                } else if (this._isContextualWord('UNKNOWN') && !this.currentToken.quoted) {
                    this.eat(this.currentToken.type);
                    node = { type: 'IS_BOOLEAN_TEST_EXPRESSION', left: node, target: 'UNKNOWN', isNot };
                } else {
                    throw new Error(`Expected NULL, TRUE, FALSE, UNKNOWN, or DISTINCT FROM after IS [NOT], got ${this.currentToken.value}`);
                }
            } else {
                break;
            }
        }
        return node;
    }

    /**
     * Parses left-associative string concatenation (`||`) expressions with precedence
     * between additive arithmetic and comparison operators per PostgreSQL grammar.
     * @returns {Object} Expression AST node
     */
    parseConcat() {
        let node = this.parseAtTimeZone();
        while ([
            TOKEN_TYPES.CONCAT,
            TOKEN_TYPES.ARROW,
            TOKEN_TYPES.ARROW_TEXT,
            TOKEN_TYPES.HASH_ARROW,
            TOKEN_TYPES.HASH_ARROW_TEXT
        ].includes(this.currentToken.type)) {
            const tok = this.currentToken;
            this.eat(tok.type);
            const op = tok.type === TOKEN_TYPES.CONCAT ? '||' : tok.value;
            node = { type: 'BINARY_EXPRESSION', left: node, operator: op, right: this.parseAtTimeZone() };
        }
        return node;
    }

    /**
     * Parses PostgreSQL `expr AT TIME ZONE tz` expressions (left-associative).
     * @returns {Object} Expression AST node
     */
    parseAtTimeZone() {
        let node = this.parseAdditive();
        while (
            this._isContextualWord('AT') &&
            this._peekNextToken().type === TOKEN_TYPES.KEYWORD &&
            this._peekNextToken().value === 'TIME'
        ) {
            this.eat(this.currentToken.type); // AT
            this.eat(TOKEN_TYPES.KEYWORD); // TIME
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'ZONE') {
                throw new Error(`Parser error: Expected 'ZONE' after 'AT TIME', got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // ZONE
            const timezone = this.parseAdditive();
            node = { type: 'AT_TIME_ZONE_EXPRESSION', expression: node, timezone };
        }
        return node;
    }

    parseAdditive() {
        let node = this.parseMultiplicative();
        while ([TOKEN_TYPES.PLUS, TOKEN_TYPES.MINUS].includes(this.currentToken.type)) {
            const operator = this.currentToken.type;
            this.eat(operator);
            node = { type: 'BINARY_EXPRESSION', left: node, operator, right: this.parseMultiplicative() };
        }
        return node;
    }

    parseMultiplicative() {
        let node = this.parsePostfixCast();
        while ([TOKEN_TYPES.ASTERISK, TOKEN_TYPES.SLASH].includes(this.currentToken.type)) {
            const operator = this.currentToken.type;
            this.eat(operator);
            node = { type: 'BINARY_EXPRESSION', left: node, operator, right: this.parsePostfixCast() };
        }
        return node;
    }

    /**
     * Parses postfix :: type cast operators with highest expression precedence.
     * Supports chaining: expr::type1::type2 (left-to-right).
     * @returns {Object} AST node — original expression or CAST_EXPRESSION wrapper.
     */
    parsePostfixCast() {
        let node = this.parseFactor();
        while (this.currentToken.type === TOKEN_TYPES.DOUBLE_COLON || this.currentToken.type === TOKEN_TYPES.BRACKET_OPEN) {
            if (this.currentToken.type === TOKEN_TYPES.DOUBLE_COLON) {
                this.eat(TOKEN_TYPES.DOUBLE_COLON);
                const targetType = this.parseColumnType();
                node = { type: 'CAST_EXPRESSION', expression: node, targetType };
            } else {
                this.eat(TOKEN_TYPES.BRACKET_OPEN);
                const index = this.parseExpression();
                this.eat(TOKEN_TYPES.BRACKET_CLOSE);
                node = { type: 'SUBSCRIPT_EXPRESSION', target: node, index };
            }
        }
        return node;
    }


    parseFactor() {
        const token = this.currentToken;

        if (token.type === TOKEN_TYPES.MINUS || token.type === TOKEN_TYPES.PLUS) {
            this.eat(token.type);
            return this._withDepth(() => ({
                type: 'UNARY_EXPRESSION',
                operator: token.type,
                right: this.parseFactor()
            }));
        }

        // SQL standard niladic temporal and session expressions (with optional empty ())
        if (
            token.type === TOKEN_TYPES.KEYWORD &&
            ['CURRENT_TIMESTAMP', 'CURRENT_DATE', 'CURRENT_TIME', 'CURRENT_USER', 'SESSION_USER'].includes(token.value)
        ) {
            const fnName = token.value;
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
                this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            }
            return {
                type: 'FUNCTION_CALL',
                functionName: fnName,
                arguments: []
            };
        }

        // CAST(expression AS type)
        if (token.type === TOKEN_TYPES.KEYWORD && token.value === 'CAST') {
            this.eat(TOKEN_TYPES.KEYWORD);
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            const expression = this.parseExpression();
            if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS')) {
                throw new Error(`Parser error: Expected AS in CAST expression, got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            const targetType = this.parseColumnType();
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return { type: 'CAST_EXPRESSION', expression, targetType };
        }

        // EXISTS (subquery)
        if (token.type === TOKEN_TYPES.KEYWORD && token.value === 'EXISTS') {
            this.eat(TOKEN_TYPES.KEYWORD);
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            const subquery = this.parseSelectOrSetOperation({ consumeSemicolon: false });
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return { type: 'SUBQUERY_EXISTS', subquery };
        }

        if (token.type === TOKEN_TYPES.KEYWORD && token.value === 'COALESCE') {
            this.eat(TOKEN_TYPES.KEYWORD);
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            const args = [];
            if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
                args.push(this.parseExpression());
                while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    args.push(this.parseExpression());
                }
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            if (args.length === 0) {
                throw new Error("Parser error: COALESCE requires at least 1 argument");
            }
            return { type: 'COALESCE_EXPRESSION', arguments: args };
        }

        if (token.type === TOKEN_TYPES.KEYWORD && token.value === 'NULLIF') {
            this.eat(TOKEN_TYPES.KEYWORD);
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            const left = this.parseExpression();
            this.eat(TOKEN_TYPES.COMMA);
            const right = this.parseExpression();
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return { type: 'NULLIF_EXPRESSION', left, right };
        }

        if (token.type === TOKEN_TYPES.KEYWORD && token.value === 'CASE') {
            this.eat(TOKEN_TYPES.KEYWORD);

            let baseExpression = null;
            if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WHEN')) {
                baseExpression = this.parseExpression();
            }

            const cases = [];
            while (this.currentToken && this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WHEN') {
                this.eat(TOKEN_TYPES.KEYWORD);
                const condition = this.parseExpression();

                if (!this.currentToken || !(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'THEN')) {
                    throw new Error(`Expected THEN after CASE WHEN condition, got ${this.currentToken ? this.currentToken.value : 'EOF'}`);
                }
                this.eat(TOKEN_TYPES.KEYWORD);
                const result = this.parseExpression();

                cases.push({ condition, result });
            }

            let elseResult = null;
            if (this.currentToken && this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ELSE') {
                this.eat(TOKEN_TYPES.KEYWORD);
                elseResult = this.parseExpression();
            }

            if (!this.currentToken || !(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'END')) {
                throw new Error(`Expected END to close CASE expression, got ${this.currentToken ? this.currentToken.value : 'EOF'}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD);

            return {
                type: 'CASE_EXPRESSION',
                baseExpression,
                cases,
                elseResult
            };
        }

        // Handle typed date/time literals: DATE 'value', TIME 'value', etc.
        if (token.type === TOKEN_TYPES.KEYWORD && ['DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'INTERVAL'].includes(token.value)) {
            let typeName = token.value;
            this.eat(TOKEN_TYPES.KEYWORD);

            // Handle TIMESTAMP WITH TIME ZONE 'value' syntax
            if (typeName === 'TIMESTAMP' && this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
                this.eat(TOKEN_TYPES.KEYWORD); // WITH
                this.eat(TOKEN_TYPES.KEYWORD); // TIME
                this.eat(TOKEN_TYPES.KEYWORD); // ZONE
                typeName = 'TIMESTAMPTZ';
            }

            if (this.currentToken.type === TOKEN_TYPES.STRING) {
                let value = this.currentToken.value;
                this.eat(TOKEN_TYPES.STRING);
                if (
                    typeName === 'INTERVAL' &&
                    /^\s*[+-]?\d+(?:\.\d+)?\s*$/.test(value) &&
                    this.currentToken &&
                    (this.currentToken.type === TOKEN_TYPES.KEYWORD || this.currentToken.type === TOKEN_TYPES.IDENTIFIER)
                ) {
                    const unitUpper = String(this.currentToken.value).toUpperCase();
                    if (/^(YEARS?|MONTHS?|DAYS?|HOURS?|MINUTES?|MINS?|SECONDS?|SECS?)$/.test(unitUpper)) {
                        this.eat(this.currentToken.type);
                        value = `${value.trim()} ${unitUpper.toLowerCase()}`;
                    }
                }
                return { type: 'TYPED_LITERAL', value, dataType: typeName };
            }
            // If no string follows, treat as identifier (for column references)
            return { type: 'IDENTIFIER', value: typeName.toLowerCase() };
        }

        // Handle PostgreSQL ARRAY[...] constructor and typed UUID/JSON/JSONB/BYTEA '...' literals
        if (token.type === TOKEN_TYPES.IDENTIFIER && String(token.value).toLowerCase() === 'array' &&
            this._peekNextToken().type === TOKEN_TYPES.BRACKET_OPEN) {
            this.eat(TOKEN_TYPES.IDENTIFIER);
            this.eat(TOKEN_TYPES.BRACKET_OPEN);
            const elements = [];
            if (this.currentToken.type !== TOKEN_TYPES.BRACKET_CLOSE) {
                elements.push(this.parseExpression());
                while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    elements.push(this.parseExpression());
                }
            }
            this.eat(TOKEN_TYPES.BRACKET_CLOSE);
            return { type: 'ARRAY_LITERAL', elements };
        }

        if (token.type === TOKEN_TYPES.IDENTIFIER &&
            ['uuid', 'json', 'jsonb', 'bytea'].includes(String(token.value).toLowerCase()) &&
            this._peekNextToken().type === TOKEN_TYPES.STRING) {
            const typeName = String(token.value).toUpperCase();
            this.eat(TOKEN_TYPES.IDENTIFIER);
            const rawVal = this.currentToken.value;
            this.eat(TOKEN_TYPES.STRING);
            return {
                type: 'CAST_EXPRESSION',
                expression: { type: 'LITERAL', value: rawVal, dataType: 'STRING' },
                targetType: { dataType: typeName, maxLength: null }
            };
        }

        if (token.type === TOKEN_TYPES.NUMBER) {
            this.eat(TOKEN_TYPES.NUMBER);
            // Lexer returns string for decimals to preserve precision, integer for whole numbers
            const isDecimal = typeof token.value === 'string';
            return { type: 'LITERAL', value: token.value, dataType: isDecimal ? 'NUMERIC' : 'NUMBER' };
        } else if (token.type === TOKEN_TYPES.STRING) {
            this.eat(TOKEN_TYPES.STRING);
            return { type: 'LITERAL', value: token.value, dataType: 'STRING' };
        } else if (token.type === TOKEN_TYPES.BOOLEAN) {
            this.eat(TOKEN_TYPES.BOOLEAN);
            return { type: 'LITERAL', value: token.value, dataType: 'BOOLEAN' };
        } else if (token.type === TOKEN_TYPES.NULL) {
            this.eat(TOKEN_TYPES.NULL);
            return { type: 'LITERAL', value: null, dataType: 'NULL' };
        } else if (token.type === TOKEN_TYPES.PARAMETER) {
            if (!Number.isInteger(token.value) || token.value < 1) {
                const err = new Error(`Parser error: there is no parameter $${token.value}`);
                err.sqlState = '42P02';
                throw err;
            }
            this.eat(TOKEN_TYPES.PARAMETER);
            return { type: 'PARAMETER', index: token.value };
        } else if (token.type === TOKEN_TYPES.IDENTIFIER || token.type === TOKEN_TYPES.KEYWORD) { // Handle IDENTIFIERs and other KEYWORDs
            const rawIdent = token.value;
            const normalizedIdent = token.type === TOKEN_TYPES.KEYWORD ? String(rawIdent).toLowerCase() : rawIdent;
            this.eat(token.type); // Consume the IDENTIFIER or KEYWORD

            if (this.currentToken.type === TOKEN_TYPES.DOT) {
                this.eat(TOKEN_TYPES.DOT);
                // Support table.* qualified wildcard syntax
                if (this.currentToken.type === TOKEN_TYPES.ASTERISK) {
                    this.eat(TOKEN_TYPES.ASTERISK);
                    return { type: 'SCOPED_IDENTIFIER', table: normalizedIdent, attribute: '*' };
                }
                const secondPart = this.consumeAnyIdentifierOrKeyword().value;
                if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN && normalizedIdent === 'pg_catalog') {
                    return this.parseFunctionCall(secondPart);
                }
                if (this.currentToken.type === TOKEN_TYPES.DOT) {
                    this.eat(TOKEN_TYPES.DOT);
                    // Support schema.table.* qualified wildcard syntax
                    if (this.currentToken.type === TOKEN_TYPES.ASTERISK) {
                        this.eat(TOKEN_TYPES.ASTERISK);
                        return { type: 'SCOPED_IDENTIFIER', schema: normalizedIdent, table: secondPart, attribute: '*' };
                    }
                    const attribute = this.consumeAnyIdentifierOrKeyword().value;
                    return { type: 'SCOPED_IDENTIFIER', schema: normalizedIdent, table: secondPart, attribute };
                }
                return { type: 'SCOPED_IDENTIFIER', table: normalizedIdent, attribute: secondPart };
            }

            if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
                // It's a function call
                return this.parseFunctionCall(rawIdent); // Pass the function name
            } else {
                // It's just an identifier
                return { type: 'IDENTIFIER', value: normalizedIdent };
            }
        } else if (token.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            // Scalar subquery: (SELECT ...) or (WITH ... SELECT ...)
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'SELECT' || this.currentToken.value === 'WITH')) {
                const subquery = this.parseSelectOrSetOperation({ consumeSemicolon: false });
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                return { type: 'SCALAR_SUBQUERY', subquery };
            }
            const node = this.parseExpression();
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return node;
        } else {
            throw new Error(`Parser error: Unexpected token type ${token.type}`);
        }
    }

    /**
     * Parses a SELECT-level `WINDOW w AS (...) [, ...]` clause.
     * @returns {Array<{ type: 'WINDOW_DEFINITION', name: string, windowName: string|null, partitionBy: Array, orderBy: Array, frame: Object|null }>}
     */
    parseWindowClause() {
        this._eatContextualWord('WINDOW');
        const windows = [];

        while (true) {
            if (!this.isUnreservedIdentifierToken()) {
                const err = new Error(
                    `Parser error: Expected window name in WINDOW clause, got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
                err.sqlState = '42601';
                throw err;
            }
            const name = this.consumeIdentifier().value;
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'AS') {
                const err = new Error(
                    `Parser error: Expected AS after window name '${name}', got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
                err.sqlState = '42601';
                throw err;
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_OPEN) {
                const err = new Error(
                    `Parser error: Expected '(' after AS in WINDOW clause, got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
                err.sqlState = '42601';
                throw err;
            }
            const spec = this._parseParenthesizedWindowSpec();
            windows.push({
                type: 'WINDOW_DEFINITION',
                name,
                ...spec
            });
            if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                continue;
            }
            break;
        }

        return windows;
    }

    /**
     * Checks whether the current contextual token begins a window frame (`ROWS` / `RANGE` / `GROUPS`)
     * rather than a named window reference.
     * @returns {boolean}
     */
    _isFrameUnitStart() {
        if (!this.currentToken || this.currentToken.quoted) return false;
        if (!this._isContextualWord('ROWS') && !this._isContextualWord('RANGE') && !this._isContextualWord('GROUPS')) {
            return false;
        }
        const next = this._peekNextToken();
        return Boolean(
            next &&
            next.type !== TOKEN_TYPES.PARENTHESIS_CLOSE &&
            next.type !== TOKEN_TYPES.COMMA &&
            !(next.type === TOKEN_TYPES.KEYWORD && next.value === 'ORDER')
        );
    }

    /**
     * Parses a window specification inside `OVER (...)` or `WINDOW w AS (...)`.
     * @returns {{ windowName: string|null, partitionBy: Array, orderBy: Array, frame: Object|null }}
     */
    _parseParenthesizedWindowSpec() {
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);

        let windowName = null;
        if (
            this.isUnreservedIdentifierToken() &&
            !(
                this._isContextualWord('PARTITION') &&
                !this.currentToken.quoted &&
                this._peekNextToken()?.type === TOKEN_TYPES.KEYWORD &&
                this._peekNextToken()?.value === 'BY'
            ) &&
            !this._isFrameUnitStart()
        ) {
            windowName = this.consumeIdentifier().value;
        }

        const partitionBy = [];
        if (this._isContextualWord('PARTITION') && !this.currentToken.quoted) {
            this.eat(this.currentToken.type);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'BY') {
                const err = new Error(
                    `Parser error: Expected BY after PARTITION, got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
                err.sqlState = '42601';
                throw err;
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            partitionBy.push(this.parseExpression());
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                partitionBy.push(this.parseExpression());
            }
        }

        let orderBy = [];
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ORDER') {
            this.eat(TOKEN_TYPES.KEYWORD); // ORDER
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'BY') {
                const err = new Error(
                    `Parser error: Expected BY after ORDER, got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
                err.sqlState = '42601';
                throw err;
            }
            this.eat(TOKEN_TYPES.KEYWORD); // BY
            orderBy = this._parseOrderByItemList();
        }

        const frame = this._parseWindowFrame();

        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        return { windowName, partitionBy, orderBy, frame };
    }

    /**
     * Parses `OVER window_name` or `OVER ( ... )`.
     * @returns {{ windowName: string|null, partitionBy: Array, orderBy: Array, frame: Object|null }}
     */
    _parseOverSpec() {
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            return this._parseParenthesizedWindowSpec();
        }
        if (this.isUnreservedIdentifierToken()) {
            const windowName = this.consumeIdentifier().value;
            return {
                windowName,
                partitionBy: [],
                orderBy: [],
                frame: null
            };
        }
        const err = new Error(
            `Parser error: Expected '(' or window name after OVER, got ${this.currentToken?.value ?? this.currentToken?.type}`
        );
        err.sqlState = '42601';
        throw err;
    }

    /**
     * Parses an optional window frame clause: `(ROWS | RANGE) (frame_start | BETWEEN frame_start AND frame_end)`.
     * @returns {{ mode: 'ROWS'|'RANGE', start: Object, end: Object|null }|null}
     */
    _parseWindowFrame() {
        if (!this.currentToken || this.currentToken.quoted) {
            return null;
        }
        if (this._isContextualWord('GROUPS')) {
            throw new ValidationError('GROUPS mode in window frame is not supported', '0A000');
        }
        if (!this._isContextualWord('ROWS') && !this._isContextualWord('RANGE')) {
            return null;
        }
        const mode = String(this.currentToken.value).toUpperCase();
        this.eat(this.currentToken.type);

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'BETWEEN') {
            this.eat(TOKEN_TYPES.KEYWORD);
            const start = this._parseWindowFrameBound();
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'AND') {
                const err = new Error(
                    `Parser error: Expected AND in window frame BETWEEN clause, got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
                err.sqlState = '42601';
                throw err;
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            const end = this._parseWindowFrameBound();
            return { mode, start, end };
        }

        const start = this._parseWindowFrameBound();
        return { mode, start, end: null };
    }

    /**
     * Parses a single window frame bound (`UNBOUNDED PRECEDING|FOLLOWING`, `CURRENT ROW`, `<expr> PRECEDING|FOLLOWING`).
     * @returns {Object} Frame bound descriptor
     */
    _parseWindowFrameBound() {
        if (this._isContextualWord('UNBOUNDED') && !this.currentToken.quoted) {
            this.eat(this.currentToken.type);
            if (this._isContextualWord('PRECEDING') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                return { type: 'UNBOUNDED_PRECEDING' };
            }
            if (this._isContextualWord('FOLLOWING') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                return { type: 'UNBOUNDED_FOLLOWING' };
            }
            const err = new Error(
                `Parser error: Expected PRECEDING or FOLLOWING after UNBOUNDED, got ${this.currentToken?.value ?? this.currentToken?.type}`
            );
            err.sqlState = '42601';
            throw err;
        }

        if (this._isContextualWord('CURRENT') && !this.currentToken.quoted) {
            this.eat(this.currentToken.type);
            if (!this._isContextualWord('ROW') || this.currentToken.quoted) {
                const err = new Error(
                    `Parser error: Expected ROW after CURRENT, got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
                err.sqlState = '42601';
                throw err;
            }
            this.eat(this.currentToken.type);
            return { type: 'CURRENT_ROW' };
        }

        const offset = this.parseExpression();
        if (this._isContextualWord('PRECEDING') && !this.currentToken.quoted) {
            this.eat(this.currentToken.type);
            return { type: 'PRECEDING', offset };
        }
        if (this._isContextualWord('FOLLOWING') && !this.currentToken.quoted) {
            this.eat(this.currentToken.type);
            return { type: 'FOLLOWING', offset };
        }

        const err = new Error(
            `Parser error: Expected PRECEDING or FOLLOWING after frame offset, got ${this.currentToken?.value ?? this.currentToken?.type}`
        );
        err.sqlState = '42601';
        throw err;
    }

    parseFunctionCall(functionName) {
        const baseCall = this._parseFunctionCallBody(functionName);

        let filter = null;
        if (
            this._isContextualWord('FILTER') &&
            !this.currentToken.quoted &&
            this._peekNextToken()?.type === TOKEN_TYPES.PARENTHESIS_OPEN
        ) {
            this.eat(this.currentToken.type); // FILTER
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'WHERE') {
                const err = new Error(
                    `Parser error: Expected WHERE inside FILTER (...), got ${this.currentToken?.value ?? this.currentToken?.type}`
                );
                err.sqlState = '42601';
                throw err;
            }
            this.eat(TOKEN_TYPES.KEYWORD); // WHERE
            filter = this.parseExpression();
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        }

        if (this._isContextualWord('OVER') && !this.currentToken.quoted) {
            this.eat(this.currentToken.type); // OVER
            const over = this._parseOverSpec();
            return {
                type: 'WINDOW_FUNCTION_EXPRESSION',
                functionName: baseCall.functionName,
                arguments: baseCall.arguments,
                ...(baseCall.distinct && { distinct: true }),
                ...(filter && { filter }),
                over
            };
        }

        if (filter) {
            return { ...baseCall, filter };
        }
        return baseCall;
    }

    _parseFunctionCallBody(functionName) {
        // functionName is already consumed
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
        const upperName = functionName.toUpperCase();

        // Special SQL syntax: EXTRACT(field FROM source)
        if (upperName === 'EXTRACT') {
            let fieldName;
            if (this.currentToken.type === TOKEN_TYPES.STRING) {
                fieldName = this.currentToken.value;
                this.eat(TOKEN_TYPES.STRING);
            } else if (this.currentToken.type === TOKEN_TYPES.IDENTIFIER || this.currentToken.type === TOKEN_TYPES.KEYWORD) {
                fieldName = this.currentToken.value.toLowerCase();
                this.eat(this.currentToken.type);
            } else {
                throw new Error(`Parser error: Expected field name in EXTRACT, got ${this.currentToken.value}`);
            }
            if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM')) {
                throw new Error(`Parser error: Expected FROM in EXTRACT, got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            const sourceExpr = this.parseExpression();
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return {
                type: 'FUNCTION_CALL',
                functionName: 'EXTRACT',
                arguments: [
                    { type: 'LITERAL', value: fieldName, dataType: 'STRING' },
                    sourceExpr
                ]
            };
        }

        // Special SQL syntax: POSITION(substr IN str)
        if (upperName === 'POSITION') {
            // Parse with parseConcat so the IN keyword is not consumed by parseComparison's IN-list rule
            const substrExpr = this.parseConcat();
            if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IN')) {
                throw new Error(`Parser error: Expected IN in POSITION, got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            const strExpr = this.parseExpression();
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return {
                type: 'FUNCTION_CALL',
                functionName: 'POSITION',
                arguments: [substrExpr, strExpr]
            };
        }

        // Special SQL syntax: SUBSTRING(str FROM start [FOR len]) and standard SUBSTRING(str, start [, len])
        if (upperName === 'SUBSTRING' && this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
            const firstExpr = this.parseExpression();
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM') {
                this.eat(TOKEN_TYPES.KEYWORD);
                const startExpr = this.parseExpression();
                const subArgs = [firstExpr, startExpr];
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FOR') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                    subArgs.push(this.parseExpression());
                }
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                return {
                    type: 'FUNCTION_CALL',
                    functionName,
                    arguments: subArgs
                };
            }
            const subArgs = [firstExpr];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                subArgs.push(this.parseExpression());
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return {
                type: 'FUNCTION_CALL',
                functionName,
                arguments: subArgs
            };
        }

        // Special SQL syntax: TRIM([LEADING|TRAILING|BOTH] [chars] FROM str) and TRIM(str [, chars])
        if (upperName === 'TRIM' && this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
            let mode = null;
            if (
                (this.currentToken.type === TOKEN_TYPES.IDENTIFIER || this.currentToken.type === TOKEN_TYPES.KEYWORD) &&
                ['LEADING', 'TRAILING', 'BOTH'].includes(String(this.currentToken.value).toUpperCase())
            ) {
                mode = String(this.currentToken.value).toUpperCase();
                this.eat(this.currentToken.type);
            }

            if (mode !== null) {
                let charsExpr = null;
                if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM')) {
                    charsExpr = this.parseExpression();
                }
                if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM')) {
                    throw new Error(`Parser error: Expected FROM in TRIM, got ${this.currentToken.value}`);
                }
                this.eat(TOKEN_TYPES.KEYWORD);
                const strExpr = this.parseExpression();
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                const normalizedFn = mode === 'LEADING' ? 'LTRIM' : (mode === 'TRAILING' ? 'RTRIM' : 'TRIM');
                return {
                    type: 'FUNCTION_CALL',
                    functionName: normalizedFn,
                    arguments: charsExpr ? [strExpr, charsExpr] : [strExpr]
                };
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM') {
                this.eat(TOKEN_TYPES.KEYWORD);
                const strExpr = this.parseExpression();
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                return {
                    type: 'FUNCTION_CALL',
                    functionName: 'TRIM',
                    arguments: [strExpr]
                };
            }

            const firstExpr = this.parseExpression();
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM') {
                this.eat(TOKEN_TYPES.KEYWORD);
                const strExpr = this.parseExpression();
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                return {
                    type: 'FUNCTION_CALL',
                    functionName: 'TRIM',
                    arguments: [strExpr, firstExpr]
                };
            }
            const trimArgs = [firstExpr];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                trimArgs.push(this.parseExpression());
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return {
                type: 'FUNCTION_CALL',
                functionName: 'TRIM',
                arguments: trimArgs
            };
        }

        const args = [];
        let distinct = false;
        let orderBy = null;

        if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) { // Handle no arguments
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DISTINCT') {
                this.eat(TOKEN_TYPES.KEYWORD);
                distinct = true;
                if (this.currentToken.type === TOKEN_TYPES.ASTERISK) {
                    const err = new Error(`Parser error: DISTINCT cannot be used with * in ${functionName}(DISTINCT *)`);
                    err.sqlState = '42601';
                    throw err;
                }
                if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_CLOSE) {
                    const err = new Error(`Parser error: Expected expression after DISTINCT in ${functionName}`);
                    err.sqlState = '42601';
                    throw err;
                }
                args.push(this.parseExpression());
                while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    args.push(this.parseExpression());
                }
            } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ALL') {
                this.eat(TOKEN_TYPES.KEYWORD);
                args.push(this.parseExpression());
                while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    args.push(this.parseExpression());
                }
            } else if (this.currentToken.type === TOKEN_TYPES.ASTERISK) {
                this.eat(TOKEN_TYPES.ASTERISK);
                args.push({ type: 'ASTERISK', value: '*' });
            } else {
                args.push(this.parseExpression());
                while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    args.push(this.parseExpression());
                }
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ORDER') {
                this.eat(TOKEN_TYPES.KEYWORD); // ORDER
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'BY') {
                    throw new Error(`Parser error: Expected 'BY' after 'ORDER' in ${functionName}(...)`);
                }
                this.eat(TOKEN_TYPES.KEYWORD); // BY
                orderBy = this._parseOrderByItemList();
            }
        }
        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);

        return {
            type: 'FUNCTION_CALL',
            functionName,
            arguments: args,
            ...(distinct && { distinct: true }),
            ...(orderBy && { orderBy })
        };
    }

    parseCreateStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT CREATE

        // Handle CREATE OR REPLACE VIEW
        let orReplace = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'OR') {
            this.eat(TOKEN_TYPES.KEYWORD); // OR
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'REPLACE') {
                throw new Error(`Parser error: Expected 'REPLACE' after 'CREATE OR', got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // REPLACE
            orReplace = true;
        }

        // Handle CREATE UNIQUE INDEX
        let isUnique = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UNIQUE') {
            if (orReplace) {
                throw new Error("Parser error: OR REPLACE cannot be used with UNIQUE");
            }
            isUnique = true;
            this.eat(TOKEN_TYPES.KEYWORD);
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'VIEW') {
            if (isUnique) {
                throw new Error("Parser error: UNIQUE cannot be used with CREATE VIEW");
            }
            return this.parseCreateViewStatement(orReplace);
        }

        if (orReplace) {
            throw new Error(`Parser error: Expected 'VIEW' after 'CREATE OR REPLACE', got ${this.currentToken.value}`);
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TABLE') {
            if (isUnique) {
                throw new Error("Parser error: UNIQUE cannot be used with CREATE TABLE");
            }
            return this.parseCreateTableStatement();
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'INDEX') {
            return this.parseCreateIndexStatement(isUnique);
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SCHEMA') {
            if (isUnique) {
                throw new Error("Parser error: UNIQUE cannot be used with CREATE SCHEMA");
            }
            return this.parseCreateSchemaStatement();
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DATABASE') {
            if (isUnique) {
                throw new Error("Parser error: UNIQUE cannot be used with CREATE DATABASE");
            }
            return this.parseCreateDatabaseStatement();
        }

        if (this._isContextualWord('SEQUENCE') && !this.currentToken.quoted) {
            if (isUnique) {
                throw new Error("Parser error: UNIQUE cannot be used with CREATE SEQUENCE");
            }
            return this.parseCreateSequenceStatement();
        }

        if (this._isContextualWord('TYPE') && !this.currentToken.quoted) {
            if (isUnique) {
                throw new Error("Parser error: UNIQUE cannot be used with CREATE TYPE");
            }
            return this.parseCreateTypeStatement();
        }

        if (this._isContextualWord('USER') || this._isContextualWord('ROLE')) {
            if (isUnique) {
                throw new Error(`Parser error: UNIQUE cannot be used with CREATE ${String(this.currentToken.value).toUpperCase()}`);
            }
            return this.parseCreateRoleStatement();
        }

        throw new Error(`Expected 'TABLE', 'VIEW', 'INDEX', 'SCHEMA', 'DATABASE', 'USER', or 'ROLE' but got ${this.currentToken.value}`);
    }

    /**
     * Parses `CREATE TYPE [IF NOT EXISTS] [schema.]name AS ENUM ('a', 'b', ...)`.
     * @returns {Object} `CREATE_TYPE_STATEMENT` AST node
     */
    parseCreateTypeStatement() {
        this.eat(this.currentToken.type); // TYPE
        let ifNotExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'NOT') {
                throw new Error("Parser error: Expected 'NOT' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF NOT'");
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            ifNotExists = true;
        }
        const { schemaName, tableName: typeName } = this.parseQualifiedTableName();
        if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'AS') {
            throw new Error(`Parser error: Expected 'AS' in CREATE TYPE, got ${this.currentToken.value}`);
        }
        this.eat(TOKEN_TYPES.KEYWORD); // AS
        if (!this._isContextualWord('ENUM')) {
            throw new Error(`Parser error: Expected 'ENUM' in CREATE TYPE ... AS, got ${this.currentToken.value}`);
        }
        this.eat(this.currentToken.type); // ENUM
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
        const labels = [];
        if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
            while (true) {
                if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                    throw new Error(`Parser error: Expected enum label string literal, got ${this.currentToken.type}`);
                }
                labels.push(this.currentToken.value);
                this.eat(TOKEN_TYPES.STRING);
                if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    continue;
                }
                break;
            }
        }
        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return {
            type: 'CREATE_TYPE_STATEMENT',
            schemaName,
            typeName,
            kind: 'ENUM',
            labels,
            ifNotExists
        };
    }

    /**
     * Parses `DROP TYPE [IF EXISTS] [schema.]name [, ...] [RESTRICT | CASCADE]`.
     * @returns {Object} `DROP_TYPE_STATEMENT` AST node
     */
    parseDropTypeStatement() {
        this.eat(this.currentToken.type); // TYPE
        let ifExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            ifExists = true;
        }
        const targets = [];
        while (true) {
            const { schemaName, tableName: typeName } = this.parseQualifiedTableName();
            targets.push({ schemaName, typeName });
            if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                continue;
            }
            break;
        }
        let cascade = false;
        if (this._isContextualWord('CASCADE')) {
            this.eat(this.currentToken.type);
            cascade = true;
        } else if (this._isContextualWord('RESTRICT')) {
            this.eat(this.currentToken.type);
        }
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return {
            type: 'DROP_TYPE_STATEMENT',
            targets,
            ifExists,
            cascade
        };
    }

    /**
     * Parses a signed 64-bit integer literal (`[-|+] <integer>`) for sequence DDL options.
     * @param {string} contextLabel - Clause name for error reporting
     * @returns {bigint}
     */
    _parseSignedBigInt(contextLabel) {
        let sign = 1n;
        if (this.currentToken.type === TOKEN_TYPES.MINUS) {
            sign = -1n;
            this.eat(TOKEN_TYPES.MINUS);
        } else if (this.currentToken.type === TOKEN_TYPES.PLUS) {
            this.eat(TOKEN_TYPES.PLUS);
        }
        if (
            this.currentToken.type !== TOKEN_TYPES.NUMBER ||
            (typeof this.currentToken.value !== 'number' && typeof this.currentToken.value !== 'bigint') ||
            (typeof this.currentToken.value === 'number' && !Number.isInteger(this.currentToken.value))
        ) {
            throw new Error(`Parser error: Expected integer value for ${contextLabel}`);
        }
        const raw = BigInt(this.currentToken.value);
        this.eat(TOKEN_TYPES.NUMBER);
        return sign * raw;
    }

    /**
     * Parses optional clauses shared by `CREATE SEQUENCE` and `ALTER SEQUENCE`.
     * @param {{ allowRestart?: boolean }} [cfg={}]
     * @returns {Object} Parsed sequence options
     */
    _parseSequenceOptions({ allowRestart = false } = {}) {
        const opts = {};
        while (this.currentToken && this.currentToken.type !== TOKEN_TYPES.EOF && this.currentToken.type !== TOKEN_TYPES.SEMICOLON) {
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
                this.eat(TOKEN_TYPES.KEYWORD);
                const t = this.parseColumnType();
                opts.dataType = t.dataType;
            } else if (this._isContextualWord('INCREMENT') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'BY') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                }
                opts.increment = this._parseSignedBigInt('INCREMENT');
            } else if (this._isContextualWord('MINVALUE') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                opts.minValue = this._parseSignedBigInt('MINVALUE');
                opts.noMinValue = false;
            } else if (this._isContextualWord('MAXVALUE') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                opts.maxValue = this._parseSignedBigInt('MAXVALUE');
                opts.noMaxValue = false;
            } else if (this._isContextualWord('START') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                }
                opts.startValue = this._parseSignedBigInt('START');
            } else if (allowRestart && this._isContextualWord('RESTART') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                    opts.restartValue = this._parseSignedBigInt('RESTART WITH');
                } else if (
                    this.currentToken.type === TOKEN_TYPES.NUMBER ||
                    this.currentToken.type === TOKEN_TYPES.MINUS ||
                    this.currentToken.type === TOKEN_TYPES.PLUS
                ) {
                    opts.restartValue = this._parseSignedBigInt('RESTART');
                } else {
                    opts.restart = true;
                }
            } else if (this._isContextualWord('CACHE') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                opts.cache = this._parseSignedBigInt('CACHE');
            } else if (this._isContextualWord('CYCLE') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                opts.cycle = true;
            } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NO') {
                this.eat(TOKEN_TYPES.KEYWORD);
                if (this._isContextualWord('MINVALUE') && !this.currentToken.quoted) {
                    this.eat(this.currentToken.type);
                    opts.noMinValue = true;
                    delete opts.minValue;
                } else if (this._isContextualWord('MAXVALUE') && !this.currentToken.quoted) {
                    this.eat(this.currentToken.type);
                    opts.noMaxValue = true;
                    delete opts.maxValue;
                } else if (this._isContextualWord('CYCLE') && !this.currentToken.quoted) {
                    this.eat(this.currentToken.type);
                    opts.cycle = false;
                } else {
                    throw new Error(`Parser error: Expected MINVALUE, MAXVALUE, or CYCLE after NO, got ${this.currentToken?.value}`);
                }
            } else if (this._isContextualWord('OWNED') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'BY') {
                    throw new Error("Parser error: Expected 'BY' after 'OWNED'");
                }
                this.eat(TOKEN_TYPES.KEYWORD);
                if (this._isContextualWord('NONE') && !this.currentToken.quoted) {
                    this.eat(this.currentToken.type);
                    opts.ownedBy = null;
                    opts.hasOwnedBy = true;
                } else {
                    const p1 = this.consumeIdentifier().value;
                    if (this.currentToken.type !== TOKEN_TYPES.DOT) {
                        throw new Error("Parser error: Expected table.column in OWNED BY");
                    }
                    this.eat(TOKEN_TYPES.DOT);
                    const p2 = this.consumeIdentifier().value;
                    if (this.currentToken.type === TOKEN_TYPES.DOT) {
                        this.eat(TOKEN_TYPES.DOT);
                        const p3 = this.consumeIdentifier().value;
                        opts.ownedBy = { schema: p1, table: p2, column: p3 };
                    } else {
                        opts.ownedBy = { schema: null, table: p1, column: p2 };
                    }
                    opts.hasOwnedBy = true;
                }
            } else if (allowRestart && this._isContextualWord('OWNER') && !this.currentToken.quoted) {
                this.eat(this.currentToken.type);
                this._eatContextualWord('TO', "Parser error: Expected 'TO' after OWNER");
                opts.owner = this.consumeIdentifier().value;
            } else {
                throw new Error(`Parser error: Unexpected token '${this.currentToken.value}' in SEQUENCE options`);
            }
        }
        return opts;
    }

    /**
     * Parses `CREATE SEQUENCE [IF NOT EXISTS] [schema.]name [options...]`.
     * @returns {Object} AST node for CREATE_SEQUENCE_STATEMENT
     */
    parseCreateSequenceStatement() {
        this.eat(this.currentToken.type); // SEQUENCE
        let ifNotExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'NOT') {
                throw new Error("Parser error: Expected 'NOT' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF NOT'");
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            ifNotExists = true;
        }
        const { schemaName, tableName: sequenceName } = this.parseQualifiedTableName();
        const options = this._parseSequenceOptions({ allowRestart: false });
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return {
            type: 'CREATE_SEQUENCE_STATEMENT',
            schemaName,
            sequenceName,
            ifNotExists,
            options
        };
    }

    /**
     * Parses `ALTER SEQUENCE [IF EXISTS] [schema.]name [options...]`.
     * @returns {Object} AST node for ALTER_SEQUENCE_STATEMENT
     */
    parseAlterSequenceStatement() {
        this.eat(this.currentToken.type); // SEQUENCE
        let ifExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            ifExists = true;
        }
        const { schemaName, tableName: sequenceName } = this.parseQualifiedTableName();
        const options = this._parseSequenceOptions({ allowRestart: true });
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return {
            type: 'ALTER_SEQUENCE_STATEMENT',
            schemaName,
            sequenceName,
            ifExists,
            options
        };
    }

    /**
     * Parses `DROP SEQUENCE [IF EXISTS] [schema.]name [, ...] [RESTRICT | CASCADE]`.
     * @returns {Object} AST node for DROP_SEQUENCE_STATEMENT
     */
    parseDropSequenceStatement() {
        this.eat(this.currentToken.type); // SEQUENCE
        let ifExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD);
            ifExists = true;
        }
        const targets = [];
        const first = this.parseQualifiedTableName();
        targets.push({ schemaName: first.schemaName, sequenceName: first.tableName });
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            const next = this.parseQualifiedTableName();
            targets.push({ schemaName: next.schemaName, sequenceName: next.tableName });
        }
        let cascade = false;
        if ((this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'cascade') ||
            (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CASCADE')) {
            this.eat(this.currentToken.type);
            cascade = true;
        } else if ((this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'restrict') ||
            (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RESTRICT')) {
            this.eat(this.currentToken.type);
            cascade = false;
        }
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return {
            type: 'DROP_SEQUENCE_STATEMENT',
            ifExists,
            targets,
            cascade
        };
    }

    /**
     * Parses CREATE USER | ROLE name [[WITH] options...].
     * @returns {Object} AST node for CREATE_ROLE_STATEMENT
     */
    parseCreateRoleStatement() {
        const isUser = this._isContextualWord('USER');
        this.eat(this.currentToken.type); // USER | ROLE

        const roleName = this.consumeIdentifier().value;
        const options = this._parseRoleOptions();

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'CREATE_ROLE_STATEMENT',
            roleName,
            isUser,
            options
        };
    }

    /**
     * Parses role attributes for CREATE/ALTER USER|ROLE.
     * @returns {Object} Parsed role options
     */
    _parseRoleOptions() {
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
            this.eat(TOKEN_TYPES.KEYWORD);
        }

        const options = {};
        while (this.currentToken.type !== TOKEN_TYPES.SEMICOLON && this.currentToken.type !== TOKEN_TYPES.EOF) {
            if (this._isContextualWord('SUPERUSER')) {
                this.eat(this.currentToken.type);
                options.isSuperuser = true;
            } else if (this._isContextualWord('NOSUPERUSER')) {
                this.eat(this.currentToken.type);
                options.isSuperuser = false;
            } else if (this._isContextualWord('CREATEDB')) {
                this.eat(this.currentToken.type);
                options.canCreateDb = true;
            } else if (this._isContextualWord('NOCREATEDB')) {
                this.eat(this.currentToken.type);
                options.canCreateDb = false;
            } else if (this._isContextualWord('CREATEROLE')) {
                this.eat(this.currentToken.type);
                options.canCreateRole = true;
            } else if (this._isContextualWord('NOCREATEROLE')) {
                this.eat(this.currentToken.type);
                options.canCreateRole = false;
            } else if (this._isContextualWord('INHERIT')) {
                this.eat(this.currentToken.type);
                options.canInherit = true;
            } else if (this._isContextualWord('NOINHERIT')) {
                this.eat(this.currentToken.type);
                options.canInherit = false;
            } else if (this._isContextualWord('LOGIN')) {
                this.eat(this.currentToken.type);
                options.canLogin = true;
            } else if (this._isContextualWord('NOLOGIN')) {
                this.eat(this.currentToken.type);
                options.canLogin = false;
            } else if (this._isContextualWord('REPLICATION')) {
                this.eat(this.currentToken.type);
                options.canReplication = true;
            } else if (this._isContextualWord('NOREPLICATION')) {
                this.eat(this.currentToken.type);
                options.canReplication = false;
            } else if (this._isContextualWord('BYPASSRLS')) {
                this.eat(this.currentToken.type);
                options.bypassRls = true;
            } else if (this._isContextualWord('NOBYPASSRLS')) {
                this.eat(this.currentToken.type);
                options.bypassRls = false;
            } else if (this._isContextualWord('ENCRYPTED') || this._isContextualWord('UNENCRYPTED')) {
                this.eat(this.currentToken.type);
                this._eatContextualWord('PASSWORD', "Parser error: Expected 'PASSWORD' after ENCRYPTED/UNENCRYPTED");
                options.password = this._parseRolePasswordLiteral();
            } else if (this._isContextualWord('PASSWORD')) {
                this.eat(this.currentToken.type);
                options.password = this._parseRolePasswordLiteral();
            } else if (this._isContextualWord('CONNECTION')) {
                this.eat(this.currentToken.type);
                this._eatContextualWord('LIMIT', "Parser error: Expected 'LIMIT' after 'CONNECTION'");
                let sign = 1;
                if (this.currentToken.type === TOKEN_TYPES.MINUS) {
                    this.eat(TOKEN_TYPES.MINUS);
                    sign = -1;
                }
                if (this.currentToken.type !== TOKEN_TYPES.NUMBER) {
                    throw new Error(`Parser error: Expected integer after CONNECTION LIMIT, got ${this.currentToken.value}`);
                }
                options.connLimit = sign * Number(this.currentToken.value);
                this.eat(TOKEN_TYPES.NUMBER);
            } else {
                throw new Error(`Parser error: Unexpected option '${this.currentToken.value}' in role statement`);
            }
        }

        return options;
    }

    /**
     * Parses a role password literal (`'secret'` or `NULL`).
     * @returns {string|null}
     */
    _parseRolePasswordLiteral() {
        if (this.currentToken.type === TOKEN_TYPES.STRING) {
            const val = this.currentToken.value;
            this.eat(TOKEN_TYPES.STRING);
            return val;
        }
        if (this.currentToken.type === TOKEN_TYPES.NULL) {
            this.eat(TOKEN_TYPES.NULL);
            return null;
        }
        throw new Error(`Parser error: Expected password string literal or NULL, got ${this.currentToken.value}`);
    }

    /**
     * Parses CREATE [OR REPLACE] VIEW [IF NOT EXISTS] [schema.]view_name [(col1, ...)] AS <query>.
     * @param {boolean} [orReplace=false] - Whether OR REPLACE was specified
     * @returns {Object} AST node for CREATE_VIEW_STATEMENT
     */
    parseCreateViewStatement(orReplace = false) {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT VIEW

        let ifNotExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD); // IF
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'NOT') {
                throw new Error("Parser error: Expected 'NOT' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // NOT
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF NOT'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
            ifNotExists = true;
        }

        const { schemaName, tableName: viewName } = this.parseQualifiedTableName();

        let columnAliases = null;
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            columnAliases = this._parseParenthesizedColumnList();
        }

        if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'AS') {
            throw new Error(`Parser error: Expected 'AS' in CREATE VIEW, got ${this.currentToken.value}`);
        }
        this.eat(TOKEN_TYPES.KEYWORD); // EAT AS

        const queryStart = this.currentToken.start ?? 0;
        const query = this.parseSelectOrSetOperation({ consumeSemicolon: false });
        const queryEnd = this.currentToken.start ?? this.lexer.input.length;
        const querySql = this.lexer.input.slice(queryStart, queryEnd).trim();

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'CREATE_VIEW_STATEMENT',
            schemaName,
            viewName,
            orReplace,
            ifNotExists,
            columnAliases,
            query,
            querySql
        };
    }

    /**
     * Parses CREATE SCHEMA statement.
     * Syntax: CREATE SCHEMA [IF NOT EXISTS] (schema_name [AUTHORIZATION role] | AUTHORIZATION role);
     * @returns {Object} AST node for CREATE_SCHEMA_STATEMENT
     */
    parseCreateSchemaStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT SCHEMA

        let ifNotExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD); // IF
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'NOT') {
                throw new Error("Parser error: Expected 'NOT' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // NOT
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF NOT'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
            ifNotExists = true;
        }

        let schemaName;
        let authorization = null;
        if (this._isContextualWord('AUTHORIZATION') && this.isUnreservedIdentifierToken(this._peekNextToken())) {
            this.eat(this.currentToken.type); // AUTHORIZATION
            authorization = this.consumeIdentifier().value;
            schemaName = authorization;
        } else {
            schemaName = this.consumeIdentifier().value;
            if (this._isContextualWord('AUTHORIZATION')) {
                this.eat(this.currentToken.type); // AUTHORIZATION
                authorization = this.consumeIdentifier().value;
            }
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'CREATE_SCHEMA_STATEMENT',
            schemaName,
            ifNotExists,
            ...(authorization ? { authorization } : {})
        };
    }

    /**
     * Parses CREATE DATABASE statement.
     * Syntax: CREATE DATABASE [IF NOT EXISTS] database_name [[WITH] [OWNER [=] role] [TABLESPACE [=] ts] ...];
     * @returns {Object} AST node for CREATE_DATABASE_STATEMENT
     */
    parseCreateDatabaseStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT DATABASE

        let ifNotExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD); // IF
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'NOT') {
                throw new Error("Parser error: Expected 'NOT' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // NOT
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF NOT'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
            ifNotExists = true;
        }

        const databaseName = this.consumeIdentifier().value;

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
            this.eat(TOKEN_TYPES.KEYWORD);
        }

        let owner;
        let tablespace;
        while (this.currentToken.type !== TOKEN_TYPES.SEMICOLON && this.currentToken.type !== TOKEN_TYPES.EOF) {
            if (this._isContextualWord('OWNER')) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.EQUAL) {
                    this.eat(TOKEN_TYPES.EQUAL);
                }
                owner = this.consumeIdentifier().value;
            } else if (this._isContextualWord('TABLESPACE')) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.EQUAL) {
                    this.eat(TOKEN_TYPES.EQUAL);
                }
                tablespace = this.consumeIdentifier().value;
            } else if (this._isContextualWord('ENCODING') || this._isContextualWord('TEMPLATE') || this._isContextualWord('LC_COLLATE') || this._isContextualWord('LC_CTYPE')) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.EQUAL) {
                    this.eat(TOKEN_TYPES.EQUAL);
                }
                if (this.currentToken.type === TOKEN_TYPES.STRING) {
                    this.eat(TOKEN_TYPES.STRING);
                } else {
                    this.consumeIdentifier();
                }
            } else if (this._isContextualWord('CONNECTION')) {
                this.eat(this.currentToken.type);
                this._eatContextualWord('LIMIT', "Parser error: Expected 'LIMIT' after 'CONNECTION'");
                if (this.currentToken.type === TOKEN_TYPES.EQUAL) {
                    this.eat(TOKEN_TYPES.EQUAL);
                }
                if (this.currentToken.type === TOKEN_TYPES.MINUS) {
                    this.eat(TOKEN_TYPES.MINUS);
                }
                this.eat(TOKEN_TYPES.NUMBER);
            } else {
                throw new Error(`Parser error: Unexpected option '${this.currentToken.value}' in CREATE DATABASE`);
            }
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'CREATE_DATABASE_STATEMENT',
            databaseName,
            ifNotExists,
            ...(owner !== undefined && { owner }),
            ...(tablespace !== undefined && { tablespace })
        };
    }

    /**
     * Parses CREATE [UNIQUE] INDEX statement per PostgreSQL spec.
     * Syntax: CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table [USING method] (columns) [INCLUDE (columns)]
     * @param {boolean} isUnique - Whether this is a unique index
     * @returns {Object} AST node for CREATE_INDEX_STATEMENT
     */
    parseCreateIndexStatement(isUnique) {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT INDEX

        let ifNotExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD); // IF
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'NOT') {
                throw new Error("Parser error: Expected 'NOT' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // NOT
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF NOT'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
            ifNotExists = true;
        }

        const indexName = this.consumeIdentifier().value;

        if (this.currentToken.value !== 'ON') {
            throw new Error("Parser error: Expected 'ON' after index name");
        }
        this.eat(TOKEN_TYPES.KEYWORD); // EAT ON

        const { schemaName, tableName } = this.parseQualifiedTableName();

        let accessMethod = 'btree';
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'USING') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT USING
            accessMethod = this.consumeIdentifier("Parser error: Expected index access method after 'USING'").value.toLowerCase();
        }

        const consumeIndexItem = () => {
            let item;
            if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
                this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                const expr = this.parseExpression();
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                if (expr.type === 'IDENTIFIER') {
                    item = { column: expr.value, expression: null };
                } else {
                    item = { column: null, expression: expr };
                }
            } else if (
                this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
                this._peekNextToken()?.type === TOKEN_TYPES.PARENTHESIS_OPEN
            ) {
                const expr = this.parseExpression();
                item = { column: null, expression: expr };
            } else {
                const colName = this.consumeIdentifier().value;
                item = { column: colName, expression: null };
            }
            let direction = 'ASC';
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'ASC' || this.currentToken.value === 'DESC')) {
                direction = this.currentToken.value;
                this.eat(TOKEN_TYPES.KEYWORD);
            }
            let nullsOrder = direction === 'DESC' ? 'FIRST' : 'LAST';
            if (
                this.currentToken &&
                (this.currentToken.type === TOKEN_TYPES.KEYWORD || this.currentToken.type === TOKEN_TYPES.IDENTIFIER) &&
                String(this.currentToken.value).toUpperCase() === 'NULLS'
            ) {
                this.eat(this.currentToken.type);
                const dirToken = this.currentToken;
                const dirUpper = dirToken && (dirToken.type === TOKEN_TYPES.KEYWORD || dirToken.type === TOKEN_TYPES.IDENTIFIER)
                    ? String(dirToken.value).toUpperCase()
                    : '';
                if (dirUpper !== 'FIRST' && dirUpper !== 'LAST') {
                    throw new Error(`Parser error: Expected FIRST or LAST after NULLS, got ${dirToken ? dirToken.value : 'EOF'}`);
                }
                nullsOrder = dirUpper;
                this.eat(dirToken.type);
            }
            return { ...item, direction, nullsOrder };
        };

        // Parse indexed items: (col_or_expr [ASC|DESC] [NULLS FIRST|LAST], ...)
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
        const items = [];
        items.push(consumeIndexItem());
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            items.push(consumeIndexItem());
        }
        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);

        const columns = items.map(it => it.column);
        const columnSpecs = items.map(it => ({
            columnName: it.column,
            direction: it.direction,
            nullsOrder: it.nullsOrder
        }));
        const hasExpressions = items.some(it => it.expression !== null);
        const expressions = hasExpressions ? items.map(it => (it.expression ? { ast: it.expression } : null)) : null;

        // Parse optional INCLUDE clause for covering indexes
        const includeColumns = [];
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'INCLUDE') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT INCLUDE
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            includeColumns.push(this.consumeIdentifier().value);
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                includeColumns.push(this.consumeIdentifier().value);
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        }

        // Parse optional partial index WHERE predicate
        let whereClause = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WHERE') {
            this.eat(TOKEN_TYPES.KEYWORD);
            whereClause = this.parseExpression();
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'CREATE_INDEX_STATEMENT',
            indexName,
            schemaName,
            tableName,
            unique: isUnique,
            ifNotExists,
            accessMethod,
            columns,
            columnSpecs,
            ...(expressions && { expressions }),
            includeColumns,
            ...(whereClause && { whereClause })
        };
    }

    /**
     * Parses a column type, handling compound types and length specifiers.
     * Supports: VARCHAR(n), CHAR(n), CHARACTER(n), CHARACTER VARYING(n), BPCHAR(n), TEXT, DOUBLE PRECISION
     * Date/Time: DATE, TIME, TIMESTAMP, TIMESTAMP WITH TIME ZONE, INTERVAL
     * PostgreSQL specific aliases: INT4, INT8, INT2, FLOAT4, FLOAT8
     * @returns {{ dataType: string, maxLength?: number }}
     */
    parseColumnType() {
        let columnType = this.currentToken.value;
        let isCustomType = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD) {
            this.eat(TOKEN_TYPES.KEYWORD);
        } else if (this.currentToken.type === TOKEN_TYPES.IDENTIFIER) {
            const lowerType = columnType.toLowerCase();
            if (
                lowerType === 'int4' || lowerType === 'int8' || lowerType === 'int2' ||
                lowerType === 'float4' || lowerType === 'float8' || lowerType === 'regclass' ||
                lowerType === 'uuid' || lowerType === 'json' || lowerType === 'jsonb' || lowerType === 'bytea'
            ) {
                this.eat(TOKEN_TYPES.IDENTIFIER);
            } else {
                const firstPart = this.currentToken.quoted ? columnType : lowerType;
                this.eat(TOKEN_TYPES.IDENTIFIER);
                if (this.currentToken.type === TOKEN_TYPES.DOT) {
                    this.eat(TOKEN_TYPES.DOT);
                    const secondTok = this.consumeIdentifier();
                    const secondPart = secondTok.quoted ? secondTok.value : secondTok.value.toLowerCase();
                    columnType = `${firstPart}.${secondPart}`;
                } else {
                    columnType = firstPart;
                }
                isCustomType = true;
            }
        } else {
            throw new Error(`Parser error: Expected type name (keyword or identifier), got ${this.currentToken.type} with value ${columnType}`);
        }

        if (isCustomType) {
            if (this.currentToken.type === TOKEN_TYPES.BRACKET_OPEN) {
                this.eat(TOKEN_TYPES.BRACKET_OPEN);
                this.eat(TOKEN_TYPES.BRACKET_CLOSE);
                columnType = `${columnType}[]`;
            } else if (
                this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
                String(this.currentToken.value).toLowerCase() === 'array'
            ) {
                this.eat(TOKEN_TYPES.IDENTIFIER);
                columnType = `${columnType}[]`;
            }
            return { dataType: columnType, maxLength: null };
        }

        // Normalize type names to uppercase to ensure compatibility with case-preserved identifiers.
        columnType = columnType.toUpperCase();
        const isFloatWithPrecision = columnType === 'FLOAT';
        let isSerial = false;

        if (columnType === 'SMALLSERIAL') {
            columnType = 'SMALLINT';
            isSerial = true;
        } else if (columnType === 'SERIAL') {
            columnType = 'INTEGER';
            isSerial = true;
        } else if (columnType === 'BIGSERIAL') {
            columnType = 'BIGINT';
            isSerial = true;
        } else if (columnType === 'REGCLASS') {
            // Coerce regclass casts to TEXT so sequence-name casts like 'public.t_id_seq'::regclass evaluate cleanly
            columnType = 'TEXT';
        }

        // Handle compound types: CHARACTER VARYING, DOUBLE PRECISION
        if (columnType === 'CHARACTER' && this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'VARYING') {
            columnType = 'VARCHAR';
            this.eat(TOKEN_TYPES.KEYWORD);
        } else if (columnType === 'DOUBLE') {
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'PRECISION') {
                this.eat(TOKEN_TYPES.KEYWORD);
            }
            columnType = 'DOUBLE PRECISION';
        } else if (columnType === 'FLOAT') {
            columnType = 'DOUBLE PRECISION';
        } else if (columnType === 'CHARACTER') {
            columnType = 'CHAR';
        } else if (columnType === 'BPCHAR') {
            columnType = 'CHAR';
        } else if (columnType === 'TIMESTAMP' && this.currentToken.type === TOKEN_TYPES.KEYWORD) {
            // Handle TIMESTAMP WITH TIME ZONE and TIMESTAMP WITHOUT TIME ZONE
            if (this.currentToken.value === 'WITH') {
                this.eat(TOKEN_TYPES.KEYWORD); // WITH
                this.eat(TOKEN_TYPES.KEYWORD); // TIME
                this.eat(TOKEN_TYPES.KEYWORD); // ZONE
                columnType = 'TIMESTAMPTZ';
            } else if (this.currentToken.value === 'WITHOUT') {
                this.eat(TOKEN_TYPES.KEYWORD); // WITHOUT
                this.eat(TOKEN_TYPES.KEYWORD); // TIME
                this.eat(TOKEN_TYPES.KEYWORD); // ZONE
                // TIMESTAMP WITHOUT TIME ZONE is just TIMESTAMP
            }
        } else if (columnType === 'TIME' && this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITHOUT') {
            // Handle TIME WITHOUT TIME ZONE (same as TIME)
            this.eat(TOKEN_TYPES.KEYWORD); // WITHOUT
            this.eat(TOKEN_TYPES.KEYWORD); // TIME
            this.eat(TOKEN_TYPES.KEYWORD); // ZONE
        } else if (columnType === 'INT' || columnType === 'INT4') {
            // Map PG-specific int4 alias to standard INTEGER representation.
            columnType = 'INTEGER';
        } else if (columnType === 'INT8') {
            // Map PG-specific int8 alias to standard BIGINT representation.
            columnType = 'BIGINT';
        } else if (columnType === 'INT2') {
            // Map PG-specific int2 alias to standard SMALLINT representation.
            columnType = 'SMALLINT';
        } else if (columnType === 'DECIMAL') {
            columnType = 'NUMERIC';
        } else if (columnType === 'FLOAT4') {
            // Map PG-specific float4 alias to standard REAL representation.
            columnType = 'REAL';
        } else if (columnType === 'FLOAT8') {
            // Map PG-specific float8 alias to standard DOUBLE PRECISION representation.
            columnType = 'DOUBLE PRECISION';
        }

        // Handle length/precision specifier: VARCHAR(n), CHAR(n), NUMERIC(p), NUMERIC(p,s), FLOAT(p)
        let maxLength = null;
        let precision = null;
        let scale = null;
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            if (isFloatWithPrecision) {
                if (this.currentToken.type === TOKEN_TYPES.MINUS || this.currentToken.type === TOKEN_TYPES.PLUS) {
                    this.eat(this.currentToken.type);
                    const err = new Error('Parser error: precision for type float must be between 1 and 53');
                    err.sqlState = '22023';
                    throw err;
                }
                if (this.currentToken.type !== TOKEN_TYPES.NUMBER) {
                    throw new Error('Parser error: Expected precision specifier in FLOAT type definition');
                }
                const floatPrec = this.currentToken.value;
                this.eat(TOKEN_TYPES.NUMBER);
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                if (typeof floatPrec !== 'number' || !Number.isInteger(floatPrec) || floatPrec < 1 || floatPrec > 53) {
                    const err = new Error('Parser error: precision for type float must be between 1 and 53');
                    err.sqlState = '22023';
                    throw err;
                }
            } else if (columnType === 'NUMERIC') {
                const parseSignedInt = (errMsg) => {
                    let sign = 1;
                    if (this.currentToken.type === TOKEN_TYPES.MINUS) {
                        sign = -1;
                        this.eat(TOKEN_TYPES.MINUS);
                    } else if (this.currentToken.type === TOKEN_TYPES.PLUS) {
                        this.eat(TOKEN_TYPES.PLUS);
                    }
                    if (this.currentToken.type !== TOKEN_TYPES.NUMBER || !Number.isInteger(this.currentToken.value)) {
                        throw new Error(errMsg);
                    }
                    const val = sign * this.currentToken.value;
                    this.eat(TOKEN_TYPES.NUMBER);
                    return val;
                };

                precision = parseSignedInt('Parser error: Expected precision specifier in NUMERIC type definition');
                if (precision < 1 || precision > 1000) {
                    const err = new Error(`NUMERIC precision ${precision} must be between 1 and 1000`);
                    err.sqlState = '22023';
                    throw err;
                }

                if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    scale = parseSignedInt('Parser error: Expected scale specifier in NUMERIC type definition');
                    if (scale < 0 || scale > precision) {
                        const err = new Error(`NUMERIC scale ${scale} must be between 0 and precision ${precision}`);
                        err.sqlState = '22023';
                        throw err;
                    }
                } else {
                    scale = 0;
                }

                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            } else {
                if (this.currentToken.type !== TOKEN_TYPES.NUMBER) {
                    throw new Error('Parser error: Expected length specifier in type definition');
                }
                maxLength = this.currentToken.value;
                if (typeof maxLength !== 'number' || maxLength <= 0 || !Number.isInteger(maxLength)) {
                    throw new Error('Parser error: Length specifier must be a positive integer');
                }
                if (maxLength > MAX_VARCHAR_LENGTH) {
                    throw new Error(`Parser error: Length ${maxLength} exceeds maximum of ${MAX_VARCHAR_LENGTH}`);
                }
                this.eat(TOKEN_TYPES.NUMBER);

                if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    throw new Error(`Parser error: Type ${columnType} does not support scale modifier`);
                }

                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            }
        }

        // CHAR without length defaults to CHAR(1) per PostgreSQL spec
        if (columnType === 'CHAR' && maxLength === null) {
            maxLength = 1;
        }

        // Optional array type suffix: TYPE[] or TYPE ARRAY (single-dimensional array)
        if (this.currentToken.type === TOKEN_TYPES.BRACKET_OPEN) {
            this.eat(TOKEN_TYPES.BRACKET_OPEN);
            this.eat(TOKEN_TYPES.BRACKET_CLOSE);
            columnType = `${columnType}[]`;
        } else if (
            this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
            String(this.currentToken.value).toLowerCase() === 'array'
        ) {
            this.eat(TOKEN_TYPES.IDENTIFIER);
            columnType = `${columnType}[]`;
        }

        const result = { dataType: columnType, maxLength };
        if (precision !== null) result.precision = precision;
        if (scale !== null) result.scale = scale;
        if (isSerial) {
            result.isSerial = true;
            result.notNull = true;
        }
        return result;
    }

    /**
     * Parses a referential action clause (`NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL`, `SET DEFAULT`).
     * @returns {'NO ACTION'|'RESTRICT'|'CASCADE'|'SET NULL'|'SET DEFAULT'}
     */
    _parseReferentialAction() {
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NO') {
            this.eat(TOKEN_TYPES.KEYWORD); // NO
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'ACTION') {
                throw new Error(`Parser error: Expected 'ACTION' after 'NO', got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // ACTION
            return 'NO ACTION';
        }
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RESTRICT') {
            this.eat(TOKEN_TYPES.KEYWORD);
            return 'RESTRICT';
        }
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CASCADE') {
            this.eat(TOKEN_TYPES.KEYWORD);
            return 'CASCADE';
        }
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SET') {
            this.eat(TOKEN_TYPES.KEYWORD); // SET
            if (this.currentToken.type === TOKEN_TYPES.NULL) {
                this.eat(TOKEN_TYPES.NULL);
                return 'SET NULL';
            }
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
                this.eat(TOKEN_TYPES.KEYWORD);
                return 'SET DEFAULT';
            }
            throw new Error(`Parser error: Expected 'NULL' or 'DEFAULT' after 'SET', got ${this.currentToken.value}`);
        }
        throw new Error(`Parser error: Invalid referential action '${this.currentToken.value}'`);
    }

    /**
     * Parses a `REFERENCES ref_table [(ref_col[, ...])] [ON DELETE action] [ON UPDATE action] [[NOT] DEFERRABLE] [INITIALLY IMMEDIATE|DEFERRED]` clause.
     * Assumes the `REFERENCES` keyword has already been consumed.
     * @returns {{ refSchema: string|null, refTable: string, refColumns: string[]|null, onDelete: string, onUpdate: string, deferrable?: boolean, initiallyDeferred?: boolean }}
     */
    _parseReferencesClause() {
        const { schemaName: refSchema, tableName: refTable } = this.parseQualifiedTableName();

        let refColumns = null;
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            refColumns = this._parseParenthesizedColumnList();
        }

        let onDelete = 'NO ACTION';
        let onUpdate = 'NO ACTION';
        let hasOnDelete = false;
        let hasOnUpdate = false;
        let deferrable = false;
        let initiallyDeferred = false;
        let hasDeferrableClause = false;
        let hasNotDeferrable = false;
        let hasInitiallyClause = false;

        while (true) {
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ON') {
                this.eat(TOKEN_TYPES.KEYWORD); // ON
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DELETE') {
                    if (hasOnDelete) {
                        throw new Error("Parser error: Duplicate ON DELETE clause in FOREIGN KEY constraint");
                    }
                    this.eat(TOKEN_TYPES.KEYWORD); // DELETE
                    onDelete = this._parseReferentialAction();
                    hasOnDelete = true;
                } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UPDATE') {
                    if (hasOnUpdate) {
                        throw new Error("Parser error: Duplicate ON UPDATE clause in FOREIGN KEY constraint");
                    }
                    this.eat(TOKEN_TYPES.KEYWORD); // UPDATE
                    onUpdate = this._parseReferentialAction();
                    hasOnUpdate = true;
                } else {
                    throw new Error(`Parser error: Expected 'DELETE' or 'UPDATE' after 'ON', got ${this.currentToken.value}`);
                }
            } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NOT') {
                // Only consume NOT if followed by DEFERRABLE so column-level `REFERENCES t(id) NOT NULL` still leaves `NOT NULL` intact.
                const nextTok = this._peekNextToken();
                if (!this._isContextualWord('DEFERRABLE', nextTok)) {
                    break;
                }
                if (hasDeferrableClause) {
                    throw new ValidationError('conflicting or redundant constraint deferrability specification', '42601');
                }
                this.eat(TOKEN_TYPES.KEYWORD); // NOT
                this._eatContextualWord('DEFERRABLE');
                deferrable = false;
                hasNotDeferrable = true;
                hasDeferrableClause = true;
            } else if (this._isContextualWord('DEFERRABLE')) {
                if (hasDeferrableClause) {
                    throw new ValidationError('conflicting or redundant constraint deferrability specification', '42601');
                }
                this.eat(this.currentToken.type);
                deferrable = true;
                hasDeferrableClause = true;
            } else if (this._isContextualWord('INITIALLY')) {
                if (hasInitiallyClause) {
                    throw new ValidationError('conflicting or redundant INITIALLY clause in constraint', '42601');
                }
                this.eat(this.currentToken.type);
                if (this._isContextualWord('DEFERRED')) {
                    this.eat(this.currentToken.type);
                    initiallyDeferred = true;
                } else if (this._isContextualWord('IMMEDIATE')) {
                    this.eat(this.currentToken.type);
                    initiallyDeferred = false;
                } else {
                    throw new Error(`Parser error: Expected DEFERRED or IMMEDIATE after INITIALLY, got ${this.currentToken.value}`);
                }
                hasInitiallyClause = true;
            } else {
                break;
            }
        }

        if (hasNotDeferrable && initiallyDeferred) {
            throw new ValidationError('constraint declared INITIALLY DEFERRED must be DEFERRABLE', '42601');
        }
        if (initiallyDeferred && !hasDeferrableClause) {
            deferrable = true;
        }

        return {
            refSchema,
            refTable,
            refColumns,
            onDelete,
            onUpdate,
            ...(deferrable ? { deferrable: true } : {}),
            ...(initiallyDeferred ? { initiallyDeferred: true } : {})
        };
    }

    /**
     * Parses a non-empty parenthesized list of column names: `(col1, col2, ...)`.
     * @returns {string[]}
     */
    _parseParenthesizedColumnList() {
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
        const colNames = [];
        const readColName = () => {
            if (this.currentToken.type === TOKEN_TYPES.IDENTIFIER) {
                const name = this.currentToken.value;
                this.eat(TOKEN_TYPES.IDENTIFIER);
                return name;
            }
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD) {
                const name = this.currentToken.value.toLowerCase();
                this.eat(TOKEN_TYPES.KEYWORD);
                return name;
            }
            throw new Error(`Parser error: Expected column name, got ${this.currentToken.value}`);
        };

        colNames.push(readColName());
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            colNames.push(readColName());
        }
        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        return colNames;
    }

    /**
     * Parses the scalar expression following a column `DEFAULT` clause without consuming
     * trailing column constraints (`NOT NULL`, `NULL`, `PRIMARY KEY`, `UNIQUE`, `REFERENCES`, `CONSTRAINT`).
     * @returns {Object} Expression AST node
     */
    parseDefaultExpression() {
        const tok = this.currentToken;
        const disallowedKeywords = new Set([
            'NOT', 'PRIMARY', 'UNIQUE', 'REFERENCES', 'CONSTRAINT', 'DEFAULT', 'FOREIGN', 'CHECK'
        ]);
        if (
            tok.type === TOKEN_TYPES.COMMA ||
            tok.type === TOKEN_TYPES.PARENTHESIS_CLOSE ||
            tok.type === TOKEN_TYPES.SEMICOLON ||
            tok.type === TOKEN_TYPES.EOF ||
            (tok.type === TOKEN_TYPES.KEYWORD && disallowedKeywords.has(tok.value))
        ) {
            const err = new Error(`Parser error: Expected default expression after DEFAULT, got ${tok.value ?? tok.type}`);
            err.sqlState = '42601';
            throw err;
        }
        return this.parseConcat();
    }

    parseCreateTableStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT TABLE

        let ifNotExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            this.eat(TOKEN_TYPES.KEYWORD); // IF
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'NOT') {
                throw new Error("Parser error: Expected 'NOT' after 'IF'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // NOT
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                throw new Error("Parser error: Expected 'EXISTS' after 'IF NOT'");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
            ifNotExists = true;
        }

        const { schemaName, tableName } = this.parseQualifiedTableName();
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);

        const columns = new Set();
        const expressions = [];
        const foreignKeys = [];
        const uniqueConstraints = [];
        const checkConstraints = [];
        const deferredTablePrimaryKeys = [];
        let primaryKeyColumns = null;
        let primaryKeyConstraintName = null;

        const validPKTypes = [
            'INTEGER',
            'INT',
            'SMALLINT',
            'BIGINT',
            'TEXT',
            'VARCHAR',
            'CHAR',
            'NUMERIC',
            'DECIMAL',
            'UUID',
            'BYTEA',
            'JSONB'
        ];
        const validCompositePKTypes = [
            ...validPKTypes,
            'REAL',
            'DOUBLE PRECISION',
            'DATE',
            'TIME',
            'TIMESTAMP',
            'TIMESTAMPTZ',
            'BOOLEAN'
        ];

        const isCustomTypeOrAllowedPk = (dt, allowed) => {
            if (allowed.includes(dt)) return true;
            const upper = String(dt || '').toUpperCase();
            if (upper.endsWith('[]')) return false;
            return ![
                'REAL', 'FLOAT4', 'DOUBLE PRECISION', 'DOUBLE', 'FLOAT', 'FLOAT8',
                'DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'INTERVAL', 'BOOLEAN', 'JSON'
            ].includes(upper);
        };

        const parseColumnDef = () => {
            const colName = this.consumeIdentifier().value;
            const typeInfo = this.parseColumnType();

            let isPrimaryKey = false;
            let isNotNull = false;
            let isExplicitNull = false;
            let isUnique = false;
            let hasDefault = false;
            let defaultExpr = null;

            while (this.currentToken.type === TOKEN_TYPES.KEYWORD || this.currentToken.type === TOKEN_TYPES.NULL) {
                let constraintName = null;
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CONSTRAINT') {
                    this.eat(TOKEN_TYPES.KEYWORD); // CONSTRAINT
                    constraintName = this.consumeIdentifier().value;
                }

                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NOT') {
                    this.eat(TOKEN_TYPES.KEYWORD); // NOT
                    if (this.currentToken.type !== TOKEN_TYPES.NULL) {
                        throw new Error("Parser error: Expected 'NULL' after 'NOT'");
                    }
                    this.eat(TOKEN_TYPES.NULL); // NULL
                    if (isNotNull) {
                        throw new Error('Parser error: Duplicate NOT NULL constraint');
                    }
                    if (isExplicitNull) {
                        throw new ValidationError(`Conflicting NULL/NOT NULL declarations for column "${colName}"`, '42601');
                    }
                    isNotNull = true;
                } else if (this.currentToken.type === TOKEN_TYPES.NULL) {
                    this.eat(TOKEN_TYPES.NULL); // NULL (explicitly nullable)
                    if (isNotNull) {
                        throw new ValidationError(`Conflicting NULL/NOT NULL declarations for column "${colName}"`, '42601');
                    }
                    isExplicitNull = true;
                } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
                    if (constraintName !== null) {
                        const err = new Error(`Parser error: CONSTRAINT name "${constraintName}" cannot be used with DEFAULT`);
                        err.sqlState = '42601';
                        throw err;
                    }
                    if (hasDefault) {
                        throw new ValidationError(`Multiple default values specified for column "${colName}"`, '42601');
                    }
                    this.eat(TOKEN_TYPES.KEYWORD); // DEFAULT
                    defaultExpr = this.parseDefaultExpression();
                    hasDefault = true;
                } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'PRIMARY') {
                    this.eat(TOKEN_TYPES.KEYWORD); // PRIMARY
                    if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'KEY') {
                        throw new Error("Parser error: Expected 'KEY' after 'PRIMARY'");
                    }
                    this.eat(TOKEN_TYPES.KEYWORD); // KEY
                    isPrimaryKey = true;

                    if (!isCustomTypeOrAllowedPk(typeInfo.dataType, validPKTypes)) {
                        throw new Error(`Parser error: Data type ${typeInfo.dataType} cannot be used as a primary key`);
                    }

                    if (primaryKeyColumns !== null) {
                        const err = new Error(`Multiple primary keys for table "${tableName}" are not allowed`);
                        err.sqlState = '42P16';
                        throw err;
                    }
                    primaryKeyColumns = [colName];
                    if (constraintName) {
                        primaryKeyConstraintName = constraintName;
                    }
                } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UNIQUE') {
                    this.eat(TOKEN_TYPES.KEYWORD); // UNIQUE
                    isUnique = true;
                    uniqueConstraints.push({
                        name: constraintName || `${tableName}_${colName}_key`,
                        columns: [colName]
                    });
                } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CHECK') {
                    this.eat(TOKEN_TYPES.KEYWORD); // CHECK
                    this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                    const checkExpr = this.parseExpression();
                    this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                    checkConstraints.push({
                        name: constraintName || `${tableName}_${colName}_check`,
                        expression: checkExpr
                    });
                } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'REFERENCES') {
                    this.eat(TOKEN_TYPES.KEYWORD); // REFERENCES
                    const refInfo = this._parseReferencesClause();
                    if (refInfo.refColumns && refInfo.refColumns.length !== 1) {
                        const err = new Error('foreign key constraint cannot have multiple referenced columns for a single column');
                        err.sqlState = '42830';
                        throw err;
                    }
                    foreignKeys.push({
                        name: constraintName || `${tableName}_${colName}_fkey`,
                        columns: [colName],
                        refSchema: refInfo.refSchema,
                        refTable: refInfo.refTable,
                        refColumns: refInfo.refColumns,
                        onDelete: refInfo.onDelete,
                        onUpdate: refInfo.onUpdate,
                        ...(refInfo.deferrable ? { deferrable: true } : {}),
                        ...(refInfo.initiallyDeferred ? { initiallyDeferred: true } : {})
                    });
                } else {
                    if (constraintName !== null) {
                        throw new Error(`Parser error: Unexpected token '${this.currentToken.value}' after CONSTRAINT ${constraintName}`);
                    }
                    break;
                }
            }

            if (columns.has(colName)) {
                throw new Error('validation_error');
            }
            columns.add(colName);

            expressions.push({
                type: 'COLUMN_DEFINITION',
                name: colName,
                dataType: typeInfo.dataType,
                ...(typeInfo.maxLength !== null && { maxLength: typeInfo.maxLength }),
                ...(typeInfo.precision !== undefined && typeInfo.precision !== null && { precision: typeInfo.precision }),
                ...(typeInfo.scale !== undefined && typeInfo.scale !== null && { scale: typeInfo.scale }),
                ...(isPrimaryKey && { primaryKey: true }),
                ...((isNotNull || isPrimaryKey || typeInfo.isSerial) && { notNull: true }),
                ...(typeInfo.isSerial && { isSerial: true }),
                ...(isUnique && { unique: true }),
                ...(hasDefault && { hasDefault: true, defaultExpr })
            });
        };

        const parseTableConstraint = () => {
            let constraintName = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CONSTRAINT') {
                this.eat(TOKEN_TYPES.KEYWORD); // CONSTRAINT
                constraintName = this.consumeIdentifier().value;
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CHECK') {
                this.eat(TOKEN_TYPES.KEYWORD); // CHECK
                this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                const checkExpr = this.parseExpression();
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                const defaultName = checkConstraints.length === 0
                    ? `${tableName}_check`
                    : `${tableName}_check${checkConstraints.length + 1}`;
                checkConstraints.push({
                    name: constraintName || defaultName,
                    expression: checkExpr
                });
                return;
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'PRIMARY') {
                this.eat(TOKEN_TYPES.KEYWORD); // PRIMARY
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'KEY') {
                    throw new Error("Parser error: Expected 'KEY' after 'PRIMARY'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // KEY
                const keyCols = this._parseParenthesizedColumnList();
                deferredTablePrimaryKeys.push({ constraintName, columns: keyCols });
                return;
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UNIQUE') {
                this.eat(TOKEN_TYPES.KEYWORD); // UNIQUE
                const uniqCols = this._parseParenthesizedColumnList();
                uniqueConstraints.push({
                    name: constraintName || `${tableName}_${uniqCols.join('_')}_key`,
                    columns: uniqCols
                });
                return;
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FOREIGN') {
                this.eat(TOKEN_TYPES.KEYWORD); // FOREIGN
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'KEY') {
                    throw new Error("Parser error: Expected 'KEY' after 'FOREIGN'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // KEY
                const fkCols = this._parseParenthesizedColumnList();
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'REFERENCES') {
                    throw new Error("Parser error: Expected 'REFERENCES' in FOREIGN KEY constraint");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // REFERENCES
                const refInfo = this._parseReferencesClause();
                if (refInfo.refColumns && refInfo.refColumns.length !== fkCols.length) {
                    const err = new Error('number of referencing and referenced columns for foreign key disagree');
                    err.sqlState = '42830';
                    throw err;
                }
                foreignKeys.push({
                    name: constraintName || `${tableName}_${fkCols.join('_')}_fkey`,
                    columns: fkCols,
                    refSchema: refInfo.refSchema,
                    refTable: refInfo.refTable,
                    refColumns: refInfo.refColumns,
                    onDelete: refInfo.onDelete,
                    onUpdate: refInfo.onUpdate,
                    ...(refInfo.deferrable ? { deferrable: true } : {}),
                    ...(refInfo.initiallyDeferred ? { initiallyDeferred: true } : {})
                });
                return;
            }

            throw new Error(`Parser error: Expected PRIMARY KEY, UNIQUE, FOREIGN KEY, or CHECK in table constraint, got ${this.currentToken.value}`);
        };

        const parseTableElement = () => {
            if (
                this.currentToken.type === TOKEN_TYPES.KEYWORD &&
                ['CONSTRAINT', 'PRIMARY', 'FOREIGN', 'UNIQUE', 'CHECK'].includes(this.currentToken.value)
            ) {
                parseTableConstraint();
            } else {
                parseColumnDef();
            }
        };

        // Parse first element (column or table constraint)
        parseTableElement();

        // Parse remaining comma-separated elements
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            parseTableElement();
        }

        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        // Resolve and validate table-level PRIMARY KEY constraints against declared columns
        for (const pkDef of deferredTablePrimaryKeys) {
            if (primaryKeyColumns !== null) {
                const err = new Error(`Multiple primary keys for table "${tableName}" are not allowed`);
                err.sqlState = '42P16';
                throw err;
            }
            const allowedTypes = pkDef.columns.length === 1 ? validPKTypes : validCompositePKTypes;
            const seenPkCols = new Set();
            const matchedColExprs = [];
            for (const pkColName of pkDef.columns) {
                if (!columns.has(pkColName)) {
                    const err = new Error(`Column "${pkColName}" named in key does not exist`);
                    err.sqlState = '42703';
                    throw err;
                }
                if (seenPkCols.has(pkColName)) {
                    const err = new Error(`Duplicate column "${pkColName}" in primary key`);
                    err.sqlState = '42701';
                    throw err;
                }
                seenPkCols.add(pkColName);
                const colExpr = expressions.find(e => e.type === 'COLUMN_DEFINITION' && e.name === pkColName);
                if (!isCustomTypeOrAllowedPk(colExpr.dataType, allowedTypes)) {
                    throw new Error(`Parser error: Data type ${colExpr.dataType} cannot be used as a primary key`);
                }
                matchedColExprs.push(colExpr);
            }
            for (const colExpr of matchedColExprs) {
                colExpr.primaryKey = true;
                colExpr.notNull = true;
            }
            primaryKeyColumns = [...pkDef.columns];
            if (pkDef.constraintName) {
                primaryKeyConstraintName = pkDef.constraintName;
            }
        }

        // Validate table-level UNIQUE constraint column existence
        for (const uq of uniqueConstraints) {
            for (const colName of uq.columns) {
                if (!columns.has(colName)) {
                    const err = new Error(`Column "${colName}" named in key does not exist`);
                    err.sqlState = '42703';
                    throw err;
                }
            }
            if (uq.columns.length === 1) {
                const colExpr = expressions.find(e => e.type === 'COLUMN_DEFINITION' && e.name === uq.columns[0]);
                if (colExpr) colExpr.unique = true;
            }
        }

        // Validate child column existence in FOREIGN KEY constraints
        for (const fk of foreignKeys) {
            for (const colName of fk.columns) {
                if (!columns.has(colName)) {
                    const err = new Error(`Column "${colName}" referenced in foreign key constraint does not exist`);
                    err.sqlState = '42703';
                    throw err;
                }
            }
        }

        return {
            type: 'CREATE_TABLE_EXPRESSION',
            expressions,
            schemaName,
            tableName,
            ifNotExists,
            ...(primaryKeyColumns && {
                primaryKey: primaryKeyColumns.length === 1 ? primaryKeyColumns[0] : null,
                primaryKeyColumns
            }),
            ...(primaryKeyConstraintName && { primaryKeyConstraintName }),
            ...(uniqueConstraints.length > 0 && { uniqueConstraints }),
            ...(foreignKeys.length > 0 && { foreignKeys }),
            ...(checkConstraints.length > 0 && { checkConstraints })
        };
    }

    parseDropStatement() {
        const expressions = [];
        this.eat(TOKEN_TYPES.KEYWORD); // EAT DROP

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TABLE') {
            this.eat(TOKEN_TYPES.KEYWORD);

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
                this.eat(TOKEN_TYPES.KEYWORD);
                this.eat(TOKEN_TYPES.KEYWORD);
                expressions.push({
                    type: 'IF_DEFINITION',
                });
            }

            const { schemaName, tableName } = this.parseQualifiedTableName();

            let cascade = false;
            if ((this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'cascade') ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CASCADE')) {
                this.eat(this.currentToken.type);
                cascade = true;
            } else if ((this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'restrict') ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RESTRICT')) {
                this.eat(this.currentToken.type);
                cascade = false;
            }

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'DROP_TABLE_EXPRESSION',
                expressions,
                schemaName,
                tableName,
                ...(cascade && { cascade: true })
            };
        }

        if (this._isContextualWord('SEQUENCE') && !this.currentToken.quoted) {
            return this.parseDropSequenceStatement();
        }

        if (this._isContextualWord('TYPE') && !this.currentToken.quoted) {
            return this.parseDropTypeStatement();
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'VIEW') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT VIEW

            let ifExists = false;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
                this.eat(TOKEN_TYPES.KEYWORD); // IF
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                    throw new Error("Parser error: Expected 'EXISTS' after 'IF'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
                ifExists = true;
            }

            const { schemaName, tableName: viewName } = this.parseQualifiedTableName();

            let cascade = false;
            if ((this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'cascade') ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CASCADE')) {
                this.eat(this.currentToken.type);
                cascade = true;
            } else if ((this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'restrict') ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RESTRICT')) {
                this.eat(this.currentToken.type);
                cascade = false;
            }

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'DROP_VIEW_STATEMENT',
                schemaName,
                viewName,
                ifExists,
                cascade
            };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'INDEX') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT INDEX

            let ifExists = false;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
                this.eat(TOKEN_TYPES.KEYWORD); // IF
                this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
                ifExists = true;
            }

            const { schemaName, tableName: indexName } = this.parseQualifiedTableName();

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'DROP_INDEX_STATEMENT',
                schemaName,
                indexName,
                ifExists
            };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SCHEMA') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT SCHEMA

            let ifExists = false;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
                this.eat(TOKEN_TYPES.KEYWORD); // IF
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                    throw new Error("Parser error: Expected 'EXISTS' after 'IF'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
                ifExists = true;
            }

            const schemaName = this.currentToken.value;
            this.eat(TOKEN_TYPES.IDENTIFIER);

            let cascade = false;
            if ((this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'cascade') ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CASCADE')) {
                this.eat(this.currentToken.type);
                cascade = true;
            } else if ((this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'restrict') ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RESTRICT')) {
                this.eat(this.currentToken.type);
                cascade = false;
            }

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'DROP_SCHEMA_STATEMENT',
                schemaName,
                ifExists,
                cascade
            };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DATABASE') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT DATABASE

            let ifExists = false;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
                this.eat(TOKEN_TYPES.KEYWORD); // IF
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                    throw new Error("Parser error: Expected 'EXISTS' after 'IF'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
                ifExists = true;
            }

            const databaseName = this.currentToken.value;
            this.eat(TOKEN_TYPES.IDENTIFIER);

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'DROP_DATABASE_STATEMENT',
                databaseName,
                ifExists
            };
        }

        if (this._isContextualWord('ROLE') || this._isContextualWord('USER')) {
            this.eat(this.currentToken.type); // ROLE | USER

            let ifExists = false;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
                this.eat(TOKEN_TYPES.KEYWORD); // IF
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                    throw new Error("Parser error: Expected 'EXISTS' after 'IF'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
                ifExists = true;
            }

            const roleName = this.consumeIdentifier().value;

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'DROP_ROLE_STATEMENT',
                roleName,
                ifExists
            };
        }

        throw new Error(`Expected 'TABLE', 'VIEW', 'INDEX', 'SCHEMA', 'DATABASE', 'USER', or 'ROLE' but got ${this.currentToken.value}`);
    }

    parseInsertStatement() {
        this.eat(TOKEN_TYPES.KEYWORD);// EAT INSERT

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'INTO') {
            return this.parseInsertIntoStatement();
        }

        throw new Error(`Expected 'INTO' but got ${this.currentToken.value}`);
    }

    // INSERT INTO identifier [AS alias] [(col1, col2, ...)] { DEFAULT VALUES | SELECT ... | VALUES (...) } [ON CONFLICT ...] [RETURNING ...]
    parseInsertIntoStatement() {
        this.eat(TOKEN_TYPES.KEYWORD);// EAT INTO
        const { schemaName, tableName } = this.parseQualifiedTableName();

        let alias = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
            this.eat(TOKEN_TYPES.KEYWORD);
            alias = this.consumeAnyIdentifierOrKeyword().value;
        }

        const nextTok = this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN ? this._peekNextToken() : null;
        const startsParenthesizedSelect = Boolean(
            nextTok && (
                (nextTok.type === TOKEN_TYPES.KEYWORD && (nextTok.value === 'SELECT' || nextTok.value === 'WITH')) ||
                nextTok.type === TOKEN_TYPES.PARENTHESIS_OPEN
            )
        );

        let columns = null;
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN && !startsParenthesizedSelect) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            columns = [this.consumeAnyIdentifierOrKeyword().value];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                columns.push(this.consumeAnyIdentifierOrKeyword().value);
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        }

        let insertSource;
        if (!columns && this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT DEFAULT
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'VALUES') {
                throw new Error(`Parser error: Expected 'VALUES' after 'DEFAULT', got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // EAT VALUES
            insertSource = {
                columns: null,
                expressions: [{ type: 'ROW_DEFINITION', expressions: [] }],
                defaultValues: true
            };
        } else if (
            (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'SELECT' || this.currentToken.value === 'WITH')) ||
            this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN
        ) {
            const query = this.parseSelectOrSetOperation({ consumeSemicolon: false });
            insertSource = { columns, query };
        } else {
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'VALUES') {
                throw new Error(`Parser error: Expected 'VALUES' or 'SELECT', got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD);// EAT VALUES

            const expressions = [this.parseInsertIntoRowDefinition()];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                expressions.push(this.parseInsertIntoRowDefinition());
            }
            insertSource = { columns, expressions };
        }

        const onConflict = this.parseOnConflictClause();

        let returning = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RETURNING') {
            this.eat(TOKEN_TYPES.KEYWORD);
            returning = this.parseSelectList();
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'INSERT_INTO_EXPRESSION',
            ...insertSource,
            schemaName,
            tableName,
            ...(alias && { alias }),
            ...(onConflict && { onConflict }),
            ...(returning && { returning })
        };
    }

    /**
     * Parses an optional `ON CONFLICT [ target ] DO { NOTHING | UPDATE SET ... [ WHERE ... ] }` clause.
     * @returns {Object|null} ON CONFLICT AST node, or null if absent.
     */
    parseOnConflictClause() {
        if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'ON') {
            return null;
        }
        this.eat(TOKEN_TYPES.KEYWORD); // ON

        const syntaxError = (msg) => {
            const err = new Error(msg);
            err.sqlState = '42601';
            return err;
        };

        if (this.currentToken.quoted || !this._isContextualWord('CONFLICT')) {
            throw syntaxError(`Parser error: Expected 'CONFLICT' after 'ON', got ${this.currentToken.value}`);
        }
        this.eat(this.currentToken.type); // CONFLICT

        const consumeConflictTargetItem = () => {
            if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
                this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                const expr = this.parseExpression();
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                if (expr.type === 'IDENTIFIER') {
                    return { column: expr.value, expression: null };
                }
                return { column: null, expression: expr };
            }
            if (
                this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
                this._peekNextToken()?.type === TOKEN_TYPES.PARENTHESIS_OPEN
            ) {
                return { column: null, expression: this.parseExpression() };
            }
            return { column: this.consumeAnyIdentifierOrKeyword().value, expression: null };
        };

        let target = null;
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            const items = [consumeConflictTargetItem()];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                items.push(consumeConflictTargetItem());
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            let targetWhere = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WHERE') {
                this.eat(TOKEN_TYPES.KEYWORD); // WHERE (index_predicate)
                targetWhere = this.parseExpression();
            }
            const hasExprs = items.some(it => it.expression !== null);
            target = {
                type: 'COLUMNS',
                columns: items.map(it => it.column),
                ...(hasExprs && { items }),
                ...(targetWhere && { where: targetWhere })
            };
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ON') {
            this.eat(TOKEN_TYPES.KEYWORD); // ON
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'CONSTRAINT') {
                throw syntaxError(`Parser error: Expected 'CONSTRAINT' after 'ON' in conflict target, got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // CONSTRAINT
            const constraintName = this.consumeAnyIdentifierOrKeyword().value;
            target = { type: 'CONSTRAINT', constraintName };
        }

        if (this.currentToken.quoted || !this._isContextualWord('DO')) {
            throw syntaxError(`Parser error: Expected 'DO' in ON CONFLICT clause, got ${this.currentToken.value}`);
        }
        this.eat(this.currentToken.type); // DO

        if (!this.currentToken.quoted && this._isContextualWord('NOTHING')) {
            this.eat(this.currentToken.type); // NOTHING
            return {
                type: 'ON_CONFLICT',
                target,
                action: 'DO_NOTHING'
            };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UPDATE') {
            this.eat(TOKEN_TYPES.KEYWORD); // UPDATE
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'SET') {
                throw syntaxError(`Parser error: Expected 'SET' after 'DO UPDATE', got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // SET

            const updates = [this.parseAssignment()];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                updates.push(this.parseAssignment());
            }

            let where = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WHERE') {
                this.eat(TOKEN_TYPES.KEYWORD); // WHERE
                where = this.parseExpression();
            }

            if (!target) {
                throw syntaxError('ON CONFLICT DO UPDATE requires inference specification or constraint name');
            }

            return {
                type: 'ON_CONFLICT',
                target,
                action: 'DO_UPDATE',
                updates,
                where
            };
        }

        throw syntaxError(`Parser error: Expected 'NOTHING' or 'UPDATE' after 'DO', got ${this.currentToken.value}`);
    }

    /**
     * Parses a single value item inside `INSERT ... VALUES (...)`, allowing the `DEFAULT` keyword.
     * @returns {Object} Expression AST node or `{ type: 'DEFAULT' }`.
     */
    _parseInsertValue() {
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
            this.eat(TOKEN_TYPES.KEYWORD);
            return { type: 'DEFAULT' };
        }
        return this.parseExpression();
    }

    // (1, '2', 4/2, DEFAULT, ?)
    parseInsertIntoRowDefinition() {
        this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
        const rowExpressions = [this._parseInsertValue()];

        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            rowExpressions.push(this._parseInsertValue());
        }

        this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);

        return {
            type: 'ROW_DEFINITION',
            expressions: rowExpressions
        };
    }

    parseUpdateStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT UPDATE

        // Support optional [ONLY] - ignored for now but parsed
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ONLY') {
            this.eat(TOKEN_TYPES.KEYWORD);
        }

        const table = this.parseFromTable(); // Reusing parseFromTable to handle alias 'UPDATE table AS t'

        if (this.currentToken.value !== 'SET') {
            throw new Error("Expected 'SET' keyword in UPDATE statement");
        }
        this.eat(TOKEN_TYPES.KEYWORD); // EAT SET

        const updates = [];
        // Parse first assignment: col = expr
        updates.push(this.parseAssignment());

        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            updates.push(this.parseAssignment());
        }

        let from = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM') {
            from = this.parseFromClause(); // This handles JOINs reusefully
        }

        let where = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WHERE') {
            this.eat(TOKEN_TYPES.KEYWORD);
            where = {
                type: 'WHERE_CLAUSE',
                expression: this.parseExpression()
            };
        }

        let returning = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RETURNING') {
            this.eat(TOKEN_TYPES.KEYWORD);
            // RETURNING uses the same syntax as SELECT list
            returning = this.parseSelectList();
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'UPDATE_STATEMENT',
            table,
            schemaName: table.schemaName,
            updates,
            from, // can be null
            where, // can be null
            returning // can be null
        };
    }

    parseBeginStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT BEGIN
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'WORK' || this.currentToken.value === 'TRANSACTION')) {
            this.eat(TOKEN_TYPES.KEYWORD);
        }
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'BEGIN_TRANSACTION' };
    }

    parseCommitStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT COMMIT
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'WORK' || this.currentToken.value === 'TRANSACTION')) {
            this.eat(TOKEN_TYPES.KEYWORD);
        }
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'COMMIT_TRANSACTION' };
    }

    parseRollbackStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT ROLLBACK
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && (this.currentToken.value === 'WORK' || this.currentToken.value === 'TRANSACTION')) {
            this.eat(TOKEN_TYPES.KEYWORD);
        }
        if (
            (this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'to') ||
            (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TO')
        ) {
            this.eat(this.currentToken.type); // EAT TO
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SAVEPOINT') {
                this.eat(TOKEN_TYPES.KEYWORD); // EAT SAVEPOINT
            }
            const name = this.consumeIdentifier('Parser error: Expected savepoint name after ROLLBACK TO').value;
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'ROLLBACK_TO_SAVEPOINT_STATEMENT', name };
        }
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'ROLLBACK_TRANSACTION' };
    }

    /**
     * Parses SAVEPOINT <name> statement.
     * @returns {Object} AST node for SAVEPOINT_STATEMENT
     */
    parseSavepointStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT SAVEPOINT
        const name = this.consumeIdentifier('Parser error: Expected savepoint name after SAVEPOINT').value;
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'SAVEPOINT_STATEMENT', name };
    }

    /**
     * Parses RELEASE [SAVEPOINT] <name> statement.
     * @returns {Object} AST node for RELEASE_SAVEPOINT_STATEMENT
     */
    parseReleaseSavepointStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT RELEASE
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SAVEPOINT') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT SAVEPOINT
        }
        const name = this.consumeIdentifier('Parser error: Expected savepoint name after RELEASE').value;
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'RELEASE_SAVEPOINT_STATEMENT', name };
    }

    /**
     * Parses DELETE statement per PostgreSQL spec.
     * Syntax: DELETE FROM [ONLY] table [[AS] alias] [USING from_item] [WHERE condition] [RETURNING ...]
     * @returns {Object} AST node for DELETE_STATEMENT
     */
    parseDeleteStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT DELETE
        this.eat(TOKEN_TYPES.KEYWORD); // EAT FROM

        // Support optional [ONLY] - ignored for now but parsed
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ONLY') {
            this.eat(TOKEN_TYPES.KEYWORD);
        }

        const table = this.parseFromTable();

        let using = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'USING') {
            this.eat(TOKEN_TYPES.KEYWORD); // EAT USING
            using = this.parseFromItem();
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                const right = this.parseFromItem();
                using = {
                    type: 'JOIN_CLAUSE',
                    joinType: 'CROSS',
                    left: using,
                    right,
                    condition: null
                };
            }
        }

        let where = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WHERE') {
            this.eat(TOKEN_TYPES.KEYWORD);
            where = {
                type: 'WHERE_CLAUSE',
                expression: this.parseExpression()
            };
        }

        let returning = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RETURNING') {
            this.eat(TOKEN_TYPES.KEYWORD);
            returning = this.parseSelectList();
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'DELETE_STATEMENT',
            table,
            schemaName: table.schemaName,
            using,
            where,
            returning
        };
    }

    // col = expression
    parseAssignment() {
        // For now, only simple column = expression
        // User asked for (col1, col2) = (v1, v2) support but let's start with basic SET col=val
        // and add complex if needed or if simple to add.
        // The synopsis includes: { column_name = { expression | DEFAULT } ...

        const column = this.consumeIdentifier().value;

        this.eat(TOKEN_TYPES.EQUAL);

        let value;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
            this.eat(TOKEN_TYPES.KEYWORD);
            value = { type: 'DEFAULT' };
        } else {
            value = this.parseExpression();
        }

        return {
            type: 'ASSIGNMENT',
            column,
            value
        };
    }

    parseShowStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // SHOW

        const target = this.currentToken.value;

        if (this.currentToken.type === TOKEN_TYPES.IDENTIFIER && target === 'search_path') {
            this.eat(TOKEN_TYPES.IDENTIFIER);
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target: 'SEARCH_PATH' };
        }

        if (target && target.toUpperCase() === 'SCHEMAS') {
            this.eat(this.currentToken.type);
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target: 'SCHEMAS' };
        }

        if (typeof target === 'string' && target.toUpperCase() === 'DATABASES') {
            this.eat(this.currentToken.type);
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target: 'DATABASES' };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && target === 'ALL') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target: 'ALL' };
        }

        if (target === 'TABLES') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target: 'TABLES' };
        }

        if (target === 'COLUMNS' || target === 'INDEXES' || target === 'CONSTRAINTS') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.value !== 'FROM') {
                throw new Error(`Parse error: Expected FROM after ${target}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // FROM
            const { schemaName, tableName } = this.parseQualifiedTableName();
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target, schemaName, tableName };
        }

        if (target === 'COLUMN') {
            this.eat(TOKEN_TYPES.KEYWORD); // COLUMN
            if (this.currentToken.value !== 'STATS') {
                throw new Error(`Parse error: Expected STATS after SHOW COLUMN, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // STATS
            const { schemaName, tableName } = this.parseQualifiedTableName();
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_COLUMN_STATS_STATEMENT', schemaName, tableName };
        }

        if (target === 'TABLE') {
            this.eat(TOKEN_TYPES.KEYWORD); // TABLE
            if (this.currentToken.value !== 'STATS') {
                throw new Error(`Parse error: Expected STATS after SHOW TABLE, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // STATS
            const { schemaName, tableName } = this.parseQualifiedTableName();
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_TABLE_STATS_STATEMENT', schemaName, tableName };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && target === 'TRANSACTION') {
            this.eat(TOKEN_TYPES.KEYWORD); // TRANSACTION
            if (this.currentToken.type !== TOKEN_TYPES.IDENTIFIER || this.currentToken.value !== 'isolation') {
                throw new Error(`Parse error: Expected ISOLATION after SHOW TRANSACTION, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.IDENTIFIER); // isolation
            if (this.currentToken.type !== TOKEN_TYPES.IDENTIFIER || this.currentToken.value !== 'level') {
                throw new Error(`Parse error: Expected LEVEL after SHOW TRANSACTION ISOLATION, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.IDENTIFIER); // level
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target: 'GUC', variable: 'transaction_isolation' };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && target === 'TIME') {
            this.eat(TOKEN_TYPES.KEYWORD); // TIME
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'ZONE') {
                throw new Error(`Parse error: Expected ZONE after SHOW TIME, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // ZONE
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target: 'GUC', variable: 'timezone' };
        }

        if (this.currentToken.type === TOKEN_TYPES.IDENTIFIER) {
            const variable = target.toLowerCase();
            this.eat(TOKEN_TYPES.IDENTIFIER);
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'SHOW_STATEMENT', target: 'GUC', variable };
        }

        throw new Error(`Parse error: Expected SCHEMAS, TABLES, COLUMNS, INDEXES, CONSTRAINTS, COLUMN STATS, TABLE STATS, ALL, or configuration parameter after SHOW, but got ${target}`);
    }

    parseDescribeStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // DESCRIBE
        const { schemaName, tableName } = this.parseQualifiedTableName();
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'DESCRIBE_STATEMENT', schemaName, tableName };
    }

    parseExplainStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EXPLAIN

        let analyze = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ANALYZE') {
            analyze = true;
            this.eat(TOKEN_TYPES.KEYWORD);
        }

        let statement;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
            statement = this.parseWithStatement();
        } else if (
            (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SELECT') ||
            this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN
        ) {
            statement = this.parseSelectOrSetOperation();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UPDATE') {
            statement = this.parseUpdateStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DELETE') {
            statement = this.parseDeleteStatement();
        } else {
            throw new Error(`Parse error: EXPLAIN only supports SELECT, UPDATE and DELETE statements, got ${this.currentToken.value}`);
        }

        return { type: 'EXPLAIN_STATEMENT', analyze, statement };
    }

    parseAnalyzeStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // ANALYZE
        if (this.currentToken.type === TOKEN_TYPES.EOF || this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return { type: 'ANALYZE_STATEMENT', schemaName: null, tableName: null };
        }
        const { schemaName, tableName } = this.parseQualifiedTableName();
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'ANALYZE_STATEMENT', schemaName, tableName };
    }

    /**
     * Parses a single GUC value item (string, number, signed number, boolean, or unquoted identifier words).
     * @returns {string}
     */
    _parseSetValueItem() {
        const tok = this.currentToken;
        if (tok.type === TOKEN_TYPES.STRING) {
            this.eat(TOKEN_TYPES.STRING);
            return tok.value;
        }
        if (tok.type === TOKEN_TYPES.NUMBER) {
            this.eat(TOKEN_TYPES.NUMBER);
            if (
                this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
                /^(ms|s|min|h|d|b|kb|mb|gb|tb)$/i.test(String(this.currentToken.value))
            ) {
                const unit = this.currentToken.value;
                this.eat(TOKEN_TYPES.IDENTIFIER);
                return `${tok.value}${unit}`;
            }
            return String(tok.value);
        }
        if (tok.type === TOKEN_TYPES.BOOLEAN) {
            this.eat(TOKEN_TYPES.BOOLEAN);
            return tok.value ? 'true' : 'false';
        }
        if (tok.type === TOKEN_TYPES.PLUS || tok.type === TOKEN_TYPES.MINUS) {
            const sign = tok.type === TOKEN_TYPES.MINUS ? '-' : '';
            this.eat(tok.type);
            if (this.currentToken.type !== TOKEN_TYPES.NUMBER) {
                throw new Error(`Parse error: Expected number after '${sign || '+'}' in SET value, but got ${this.currentToken.value}`);
            }
            const num = this.currentToken.value;
            this.eat(TOKEN_TYPES.NUMBER);
            return `${sign}${num}`;
        }
        if (tok.type === TOKEN_TYPES.IDENTIFIER || tok.type === TOKEN_TYPES.KEYWORD) {
            const words = [];
            while (
                this.currentToken.type === TOKEN_TYPES.IDENTIFIER ||
                this.currentToken.type === TOKEN_TYPES.KEYWORD
            ) {
                words.push(String(this.currentToken.value));
                this.eat(this.currentToken.type);
            }
            return words.join(' ');
        }
        throw new Error(`Parse error: Expected value in SET statement, but got ${tok.value}`);
    }

    /**
     * Parses SET session variable statement.
     * Syntax:
     *   SET [SESSION | LOCAL] variable_name (TO | =) (DEFAULT | value1, value2, ...);
     *   SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL <level>;
     *   SET TRANSACTION ISOLATION LEVEL <level>;
     *   SET TIME ZONE (<value> | DEFAULT | LOCAL);
     * @returns {Object} AST node for SET_STATEMENT
     */
    parseSetStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT SET

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CONSTRAINTS') {
            this.eat(TOKEN_TYPES.KEYWORD); // CONSTRAINTS
            let all = false;
            const names = [];
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ALL') {
                this.eat(TOKEN_TYPES.KEYWORD); // ALL
                all = true;
            } else {
                const parseConstraintName = () => {
                    const first = this.consumeIdentifier().value;
                    if (this.currentToken.type === TOKEN_TYPES.DOT) {
                        this.eat(TOKEN_TYPES.DOT);
                        return this.consumeAnyIdentifierOrKeyword().value;
                    }
                    return first;
                };
                names.push(parseConstraintName());
                while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    names.push(parseConstraintName());
                }
            }

            let mode;
            if (this._isContextualWord('DEFERRED')) {
                this.eat(this.currentToken.type);
                mode = 'DEFERRED';
            } else if (this._isContextualWord('IMMEDIATE')) {
                this.eat(this.currentToken.type);
                mode = 'IMMEDIATE';
            } else {
                throw new Error(`Parser error: Expected DEFERRED or IMMEDIATE in SET CONSTRAINTS, got ${this.currentToken.value}`);
            }

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'SET_CONSTRAINTS_STATEMENT',
                all,
                names,
                mode
            };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TRANSACTION') {
            this.eat(TOKEN_TYPES.KEYWORD); // TRANSACTION
            if (this.currentToken.type !== TOKEN_TYPES.IDENTIFIER || this.currentToken.value !== 'isolation') {
                throw new Error(`Parse error: Expected ISOLATION after SET TRANSACTION, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.IDENTIFIER); // isolation
            if (this.currentToken.type !== TOKEN_TYPES.IDENTIFIER || this.currentToken.value !== 'level') {
                throw new Error(`Parse error: Expected LEVEL after SET TRANSACTION ISOLATION, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.IDENTIFIER); // level
            const value = this._parseSetValueItem();
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return {
                type: 'SET_STATEMENT',
                variable: 'transaction_isolation',
                value,
                isDefault: false
            };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TIME') {
            this.eat(TOKEN_TYPES.KEYWORD); // TIME
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'ZONE') {
                throw new Error(`Parse error: Expected ZONE after SET TIME, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // ZONE
            let isDefault = false;
            let value = null;
            if (
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') ||
                (this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'local')
            ) {
                this.eat(this.currentToken.type);
                isDefault = true;
            } else {
                value = this._parseSetValueItem();
            }
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return {
                type: 'SET_STATEMENT',
                variable: 'timezone',
                value,
                isDefault
            };
        }

        let scope = null;
        if (
            this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
            (this.currentToken.value === 'session' || this.currentToken.value === 'local')
        ) {
            scope = this.currentToken.value.toUpperCase();
            this.eat(TOKEN_TYPES.IDENTIFIER);
        }

        if (
            (scope === 'SESSION' && this._isContextualWord('AUTHORIZATION')) ||
            (scope === 'LOCAL' && this._isContextualWord('SESSION') && this._isContextualWord('AUTHORIZATION', this._peekNextToken()))
        ) {
            if (scope === 'LOCAL') {
                this.eat(this.currentToken.type); // SESSION
            }
            this.eat(this.currentToken.type); // AUTHORIZATION
            if (
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TO') ||
                (this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'to') ||
                this.currentToken.type === TOKEN_TYPES.EQUAL
            ) {
                this.eat(this.currentToken.type);
            }
            let isDefault = false;
            let roleName = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
                this.eat(TOKEN_TYPES.KEYWORD);
                isDefault = true;
            } else if (this.currentToken.type === TOKEN_TYPES.STRING) {
                roleName = this.currentToken.value;
                this.eat(TOKEN_TYPES.STRING);
            } else {
                roleName = this.consumeIdentifier().value;
            }
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return {
                type: 'SET_SESSION_AUTHORIZATION_STATEMENT',
                roleName,
                isDefault,
                ...(scope ? { scope } : {})
            };
        }

        if (this._isContextualWord('ROLE')) {
            this.eat(this.currentToken.type); // ROLE
            if (
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TO') ||
                (this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'to') ||
                this.currentToken.type === TOKEN_TYPES.EQUAL
            ) {
                this.eat(this.currentToken.type);
            }
            let isReset = false;
            let roleName = null;
            if (
                this._isContextualWord('NONE') ||
                (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT')
            ) {
                this.eat(this.currentToken.type);
                isReset = true;
            } else if (this.currentToken.type === TOKEN_TYPES.STRING) {
                if (this.currentToken.value.toLowerCase() === 'none') {
                    isReset = true;
                } else {
                    roleName = this.currentToken.value;
                }
                this.eat(TOKEN_TYPES.STRING);
            } else {
                roleName = this.consumeIdentifier().value;
            }
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return {
                type: 'SET_ROLE_STATEMENT',
                roleName,
                isReset,
                ...(scope ? { scope } : {})
            };
        }

        if (
            scope === 'SESSION' &&
            this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
            this.currentToken.value === 'characteristics'
        ) {
            this.eat(TOKEN_TYPES.IDENTIFIER); // characteristics
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'AS') {
                throw new Error(`Parse error: Expected AS after SET SESSION CHARACTERISTICS, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // AS
            if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'TRANSACTION') {
                throw new Error(`Parse error: Expected TRANSACTION after SET SESSION CHARACTERISTICS AS, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // TRANSACTION
            if (this.currentToken.type !== TOKEN_TYPES.IDENTIFIER || this.currentToken.value !== 'isolation') {
                throw new Error(`Parse error: Expected ISOLATION after SET SESSION CHARACTERISTICS AS TRANSACTION, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.IDENTIFIER); // isolation
            if (this.currentToken.type !== TOKEN_TYPES.IDENTIFIER || this.currentToken.value !== 'level') {
                throw new Error(`Parse error: Expected LEVEL after SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION, but got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.IDENTIFIER); // level
            const value = this._parseSetValueItem();
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return {
                type: 'SET_STATEMENT',
                variable: 'default_transaction_isolation',
                value,
                isDefault: false,
                scope: 'SESSION'
            };
        }

        if (this.currentToken.type !== TOKEN_TYPES.IDENTIFIER) {
            throw new Error(`Parse error: Expected configuration parameter name in SET, but got ${this.currentToken.value}`);
        }
        const variable = this.currentToken.value.toLowerCase();
        this.eat(TOKEN_TYPES.IDENTIFIER);

        const isTo = (this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'to') ||
            (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TO');
        const isEqual = this.currentToken.type === TOKEN_TYPES.EQUAL;

        if (!isTo && !isEqual) {
            throw new Error(`Parse error: Expected 'TO' or '=' after SET ${variable}, but got ${this.currentToken.value}`);
        }
        this.eat(this.currentToken.type);

        let isDefault = false;
        let schemas = null;
        let value = null;

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
            this.eat(TOKEN_TYPES.KEYWORD);
            isDefault = true;
        } else if (variable === 'search_path') {
            const parseSchemaItem = () => {
                if (this.currentToken.type === TOKEN_TYPES.IDENTIFIER || this.currentToken.type === TOKEN_TYPES.STRING) {
                    const name = this.currentToken.value;
                    this.eat(this.currentToken.type);
                    return name;
                }
                throw new Error(`Parse error: Expected schema name in SET ${variable}, but got ${this.currentToken.value}`);
            };

            schemas = [parseSchemaItem()];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                schemas.push(parseSchemaItem());
            }
        } else {
            const items = [this._parseSetValueItem()];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                items.push(this._parseSetValueItem());
            }
            value = items.join(', ');
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        if (variable === 'search_path') {
            const node = {
                type: 'SET_STATEMENT',
                variable,
                schemas,
                isDefault
            };
            if (scope) node.scope = scope;
            return node;
        }

        const node = {
            type: 'SET_STATEMENT',
            variable,
            value,
            isDefault
        };
        if (scope) node.scope = scope;
        return node;
    }

    /**
     * Parses ALTER statements (`TABLE`, `SCHEMA`, `VIEW`, `DATABASE`, `USER`, `ROLE`).
     * @returns {Object} AST node
     */
    parseAlterStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT ALTER

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TABLE') {
            return this.parseAlterTableStatement();
        }
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SCHEMA') {
            return this.parseAlterSchemaStatement();
        }
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'VIEW') {
            return this.parseAlterViewStatement();
        }
        if (this._isContextualWord('SEQUENCE') && !this.currentToken.quoted) {
            return this.parseAlterSequenceStatement();
        }
        if (this._isContextualWord('USER') || this._isContextualWord('ROLE')) {
            return this.parseAlterRoleStatement();
        }
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DATABASE') {
            return this.parseAlterDatabaseStatement();
        }

        throw new Error(`Expected 'TABLE', 'SCHEMA', 'VIEW', 'DATABASE', 'USER', or 'ROLE' after ALTER, got ${this.currentToken.value}`);
    }

    /**
     * Parses ALTER SCHEMA schema_name OWNER TO role_name.
     * @returns {Object} AST node for ALTER_SCHEMA_STATEMENT
     */
    parseAlterSchemaStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT SCHEMA
        const schemaName = this.consumeIdentifier().value;
        this._eatContextualWord('OWNER', "Parser error: Expected 'OWNER' after ALTER SCHEMA <name>");
        this._eatContextualWord('TO', "Parser error: Expected 'TO' after OWNER");
        const owner = this.consumeIdentifier().value;
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return {
            type: 'ALTER_SCHEMA_STATEMENT',
            schemaName,
            action: 'OWNER_TO',
            owner
        };
    }

    /**
     * Parses ALTER VIEW [schema.]view_name OWNER TO role_name.
     * @returns {Object} AST node for ALTER_VIEW_STATEMENT
     */
    parseAlterViewStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT VIEW
        const { schemaName, tableName: viewName } = this.parseQualifiedTableName();
        this._eatContextualWord('OWNER', "Parser error: Expected 'OWNER' after ALTER VIEW <name>");
        this._eatContextualWord('TO', "Parser error: Expected 'TO' after OWNER");
        const owner = this.consumeIdentifier().value;
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return {
            type: 'ALTER_VIEW_STATEMENT',
            schemaName,
            viewName,
            action: 'OWNER_TO',
            owner
        };
    }

    /**
     * Parses ALTER TABLE [IF EXISTS] [schema.]table with one or more comma-separated actions.
     * Supports ADD/DROP/ALTER COLUMN, RENAME COLUMN/TABLE, ADD/DROP CONSTRAINT, and OWNER TO.
     * @returns {Object} AST node for ALTER_TABLE_STATEMENT
     */
    parseAlterTableStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT TABLE

        let ifExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            const nextTok = this._peekNextToken();
            if (nextTok.type === TOKEN_TYPES.KEYWORD && nextTok.value === 'EXISTS') {
                this.eat(TOKEN_TYPES.KEYWORD); // IF
                this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
                ifExists = true;
            }
        }

        const { schemaName, tableName } = this.parseQualifiedTableName();
        const actions = [this._parseAlterTableAction(tableName)];

        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            actions.push(this._parseAlterTableAction(tableName));
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'ALTER_TABLE_STATEMENT',
            schemaName,
            tableName,
            ifExists,
            action: actions.length === 1 ? actions[0].type : 'MULTI_ACTION',
            actions
        };
    }

    /**
     * Parses a single ALTER TABLE action sub-clause.
     * @param {string} tableName - Target table name (used for default constraint naming)
     * @returns {Object} Parsed ALTER TABLE action descriptor
     * @private
     */
    _parseAlterTableAction(tableName) {
        if (this._isContextualWord('OWNER')) {
            this.eat(this.currentToken.type); // OWNER
            this._eatContextualWord('TO', "Parser error: Expected 'TO' after OWNER");
            const owner = this.consumeIdentifier().value;
            return { type: 'OWNER_TO', owner };
        }

        if (this._isContextualWord('RENAME')) {
            this.eat(this.currentToken.type); // RENAME
            if (this._isContextualWord('TO')) {
                this.eat(this.currentToken.type); // TO
                const newTableName = this.consumeIdentifier().value;
                return { type: 'RENAME_TABLE', newTableName };
            }
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'COLUMN') {
                this.eat(TOKEN_TYPES.KEYWORD); // COLUMN
            }
            const oldColumnName = this.consumeIdentifier().value;
            this._eatContextualWord('TO', "Parser error: Expected 'TO' in ALTER TABLE ... RENAME COLUMN");
            const newColumnName = this.consumeIdentifier().value;
            return { type: 'RENAME_COLUMN', oldColumnName, newColumnName };
        }

        if (this._isContextualWord('ADD')) {
            this.eat(this.currentToken.type); // ADD
            return this._parseAlterTableAddAction(tableName);
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DROP') {
            this.eat(TOKEN_TYPES.KEYWORD); // DROP
            return this._parseAlterTableDropAction();
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ALTER') {
            this.eat(TOKEN_TYPES.KEYWORD); // ALTER
            return this._parseAlterTableAlterColumnAction();
        }

        throw new Error(
            `Parser error: Expected ADD, DROP, ALTER, RENAME, or OWNER in ALTER TABLE, got ${this.currentToken.value}`
        );
    }

    /**
     * Parses the clause following `ALTER TABLE ... ADD`.
     * Disambiguates table constraints (`ADD [CONSTRAINT name] PRIMARY KEY | FOREIGN KEY | UNIQUE | CHECK`)
     * from column additions (`ADD [COLUMN] [IF NOT EXISTS] <col_def>`).
     * @param {string} tableName - Target table name
     * @returns {Object} Parsed ADD action
     * @private
     */
    _parseAlterTableAddAction(tableName) {
        const isExplicitColumn = this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'COLUMN';
        const isTableConstraint = !isExplicitColumn &&
            this.currentToken.type === TOKEN_TYPES.KEYWORD &&
            ['CONSTRAINT', 'PRIMARY', 'FOREIGN', 'UNIQUE', 'CHECK'].includes(this.currentToken.value);

        if (isTableConstraint) {
            let constraintName = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CONSTRAINT') {
                this.eat(TOKEN_TYPES.KEYWORD);
                constraintName = this.consumeIdentifier().value;
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'PRIMARY') {
                this.eat(TOKEN_TYPES.KEYWORD); // PRIMARY
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'KEY') {
                    throw new Error("Parser error: Expected 'KEY' after 'PRIMARY'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // KEY
                const columns = this._parseParenthesizedColumnList();
                return {
                    type: 'ADD_PRIMARY_KEY',
                    constraintName,
                    columns
                };
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FOREIGN') {
                this.eat(TOKEN_TYPES.KEYWORD); // FOREIGN
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'KEY') {
                    throw new Error("Parser error: Expected 'KEY' after 'FOREIGN'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // KEY
                const fkCols = this._parseParenthesizedColumnList();
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'REFERENCES') {
                    throw new Error("Parser error: Expected 'REFERENCES' in FOREIGN KEY constraint");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // REFERENCES
                const refInfo = this._parseReferencesClause();
                if (refInfo.refColumns && refInfo.refColumns.length !== fkCols.length) {
                    const err = new Error('number of referencing and referenced columns for foreign key disagree');
                    err.sqlState = '42830';
                    throw err;
                }
                return {
                    type: 'ADD_FOREIGN_KEY',
                    constraint: {
                        name: constraintName || `${tableName}_${fkCols.join('_')}_fkey`,
                        columns: fkCols,
                        refSchema: refInfo.refSchema,
                        refTable: refInfo.refTable,
                        refColumns: refInfo.refColumns,
                        onDelete: refInfo.onDelete,
                        onUpdate: refInfo.onUpdate,
                        ...(refInfo.deferrable ? { deferrable: true } : {}),
                        ...(refInfo.initiallyDeferred ? { initiallyDeferred: true } : {})
                    }
                };
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UNIQUE') {
                this.eat(TOKEN_TYPES.KEYWORD); // UNIQUE
                const columns = this._parseParenthesizedColumnList();
                return {
                    type: 'ADD_UNIQUE',
                    constraintName,
                    columns
                };
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CHECK') {
                this.eat(TOKEN_TYPES.KEYWORD); // CHECK
                this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                const expression = this.parseExpression();
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                return {
                    type: 'ADD_CHECK',
                    constraintName,
                    expression
                };
            }

            throw new Error(
                `Parser error: Expected PRIMARY KEY, FOREIGN KEY, UNIQUE, or CHECK in ALTER TABLE ... ADD, got ${this.currentToken.value}`
            );
        }

        if (isExplicitColumn) {
            this.eat(TOKEN_TYPES.KEYWORD); // COLUMN
        }

        let ifNotExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            const nextTok = this._peekNextToken();
            if (nextTok.type === TOKEN_TYPES.KEYWORD && nextTok.value === 'NOT') {
                this.eat(TOKEN_TYPES.KEYWORD); // IF
                this.eat(TOKEN_TYPES.KEYWORD); // NOT
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'EXISTS') {
                    throw new Error("Parser error: Expected 'EXISTS' after 'IF NOT'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
                ifNotExists = true;
            }
        }

        const colName = this.consumeIdentifier().value;
        const typeInfo = this.parseColumnType();

        let isPrimaryKey = false;
        let primaryKeyConstraintName = null;
        let isNotNull = false;
        let isExplicitNull = false;
        let hasDefault = false;
        let defaultExpr = null;
        const uniqueConstraints = [];
        const checkConstraints = [];
        const foreignKeys = [];

        while (this.currentToken.type === TOKEN_TYPES.KEYWORD || this.currentToken.type === TOKEN_TYPES.NULL) {
            let inlineConstraintName = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CONSTRAINT') {
                this.eat(TOKEN_TYPES.KEYWORD); // CONSTRAINT
                inlineConstraintName = this.consumeIdentifier().value;
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NOT') {
                this.eat(TOKEN_TYPES.KEYWORD); // NOT
                if (this.currentToken.type !== TOKEN_TYPES.NULL) {
                    throw new Error("Parser error: Expected 'NULL' after 'NOT'");
                }
                this.eat(TOKEN_TYPES.NULL); // NULL
                if (isNotNull) {
                    throw new Error('Parser error: Duplicate NOT NULL constraint');
                }
                if (isExplicitNull) {
                    throw new ValidationError(`Conflicting NULL/NOT NULL declarations for column "${colName}"`, '42601');
                }
                isNotNull = true;
            } else if (this.currentToken.type === TOKEN_TYPES.NULL) {
                this.eat(TOKEN_TYPES.NULL);
                if (isNotNull) {
                    throw new ValidationError(`Conflicting NULL/NOT NULL declarations for column "${colName}"`, '42601');
                }
                isExplicitNull = true;
            } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
                if (inlineConstraintName !== null) {
                    const err = new Error(`Parser error: CONSTRAINT name "${inlineConstraintName}" cannot be used with DEFAULT`);
                    err.sqlState = '42601';
                    throw err;
                }
                if (hasDefault) {
                    throw new ValidationError(`Multiple default values specified for column "${colName}"`, '42601');
                }
                this.eat(TOKEN_TYPES.KEYWORD); // DEFAULT
                defaultExpr = this.parseDefaultExpression();
                hasDefault = true;
            } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'PRIMARY') {
                this.eat(TOKEN_TYPES.KEYWORD); // PRIMARY
                if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'KEY') {
                    throw new Error("Parser error: Expected 'KEY' after 'PRIMARY'");
                }
                this.eat(TOKEN_TYPES.KEYWORD); // KEY
                isPrimaryKey = true;
                primaryKeyConstraintName = inlineConstraintName;
            } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UNIQUE') {
                this.eat(TOKEN_TYPES.KEYWORD); // UNIQUE
                uniqueConstraints.push({
                    name: inlineConstraintName || null,
                    columns: [colName]
                });
            } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CHECK') {
                this.eat(TOKEN_TYPES.KEYWORD); // CHECK
                this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                const checkExpr = this.parseExpression();
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
                checkConstraints.push({
                    name: inlineConstraintName || null,
                    expression: checkExpr
                });
            } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'REFERENCES') {
                this.eat(TOKEN_TYPES.KEYWORD); // REFERENCES
                const refInfo = this._parseReferencesClause();
                if (refInfo.refColumns && refInfo.refColumns.length !== 1) {
                    const err = new Error('foreign key constraint cannot have multiple referenced columns for a single column');
                    err.sqlState = '42830';
                    throw err;
                }
                foreignKeys.push({
                    name: inlineConstraintName || null,
                    columns: [colName],
                    refSchema: refInfo.refSchema,
                    refTable: refInfo.refTable,
                    refColumns: refInfo.refColumns,
                    onDelete: refInfo.onDelete,
                    onUpdate: refInfo.onUpdate,
                    ...(refInfo.deferrable ? { deferrable: true } : {}),
                    ...(refInfo.initiallyDeferred ? { initiallyDeferred: true } : {})
                });
            } else {
                if (inlineConstraintName !== null) {
                    throw new Error(`Parser error: Unexpected token '${this.currentToken.value}' after CONSTRAINT ${inlineConstraintName}`);
                }
                break;
            }
        }

        return {
            type: 'ADD_COLUMN',
            ifNotExists,
            column: {
                name: colName,
                dataType: typeInfo.dataType,
                ...(typeInfo.maxLength !== null && { maxLength: typeInfo.maxLength }),
                ...(typeInfo.precision !== undefined && typeInfo.precision !== null && { precision: typeInfo.precision }),
                ...(typeInfo.scale !== undefined && typeInfo.scale !== null && { scale: typeInfo.scale }),
                ...(isPrimaryKey && { primaryKey: true }),
                ...((isNotNull || isPrimaryKey || typeInfo.isSerial) && { notNull: true }),
                ...(typeInfo.isSerial && { isSerial: true }),
                ...(hasDefault && { hasDefault: true, defaultExpr })
            },
            primaryKeyConstraintName,
            uniqueConstraints,
            checkConstraints,
            foreignKeys
        };
    }

    /**
     * Parses `DROP [COLUMN] [IF EXISTS] col [RESTRICT|CASCADE]` or
     * `DROP CONSTRAINT [IF EXISTS] name [RESTRICT|CASCADE]`.
     * @returns {Object} Parsed DROP action
     * @private
     */
    _parseAlterTableDropAction() {
        const isConstraint = this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CONSTRAINT';
        if (isConstraint) {
            this.eat(TOKEN_TYPES.KEYWORD); // CONSTRAINT
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'COLUMN') {
            this.eat(TOKEN_TYPES.KEYWORD); // COLUMN
        }

        let ifExists = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'IF') {
            const nextTok = this._peekNextToken();
            if (nextTok.type === TOKEN_TYPES.KEYWORD && nextTok.value === 'EXISTS') {
                this.eat(TOKEN_TYPES.KEYWORD); // IF
                this.eat(TOKEN_TYPES.KEYWORD); // EXISTS
                ifExists = true;
            }
        }

        const targetName = this.consumeIdentifier().value;

        let cascade = false;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CASCADE') {
            this.eat(TOKEN_TYPES.KEYWORD);
            cascade = true;
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RESTRICT') {
            this.eat(TOKEN_TYPES.KEYWORD);
            cascade = false;
        }

        if (isConstraint) {
            return { type: 'DROP_CONSTRAINT', constraintName: targetName, ifExists, cascade };
        }
        return { type: 'DROP_COLUMN', columnName: targetName, ifExists, cascade };
    }

    /**
     * Parses `ALTER [COLUMN] col ( [SET DATA] TYPE type [USING expr] | SET DEFAULT expr | DROP DEFAULT | SET NOT NULL | DROP NOT NULL )`.
     * @returns {Object} Parsed ALTER COLUMN action
     * @private
     */
    _parseAlterTableAlterColumnAction() {
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'COLUMN') {
            this.eat(TOKEN_TYPES.KEYWORD); // COLUMN
        }

        const columnName = this.consumeIdentifier().value;

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SET') {
            this.eat(TOKEN_TYPES.KEYWORD); // SET

            if (this._isContextualWord('DATA')) {
                this.eat(this.currentToken.type); // DATA
                this._eatContextualWord('TYPE', "Parser error: Expected 'TYPE' after 'SET DATA'");
                const targetType = this.parseColumnType();
                let usingExpr = null;
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'USING') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                    usingExpr = this.parseExpression();
                }
                return { type: 'ALTER_COLUMN_TYPE', columnName, targetType, usingExpr };
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
                this.eat(TOKEN_TYPES.KEYWORD); // DEFAULT
                const defaultExpr = this.parseDefaultExpression();
                return { type: 'ALTER_COLUMN_SET_DEFAULT', columnName, defaultExpr };
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NOT') {
                this.eat(TOKEN_TYPES.KEYWORD); // NOT
                if (this.currentToken.type !== TOKEN_TYPES.NULL) {
                    throw new Error("Parser error: Expected 'NULL' after 'SET NOT'");
                }
                this.eat(TOKEN_TYPES.NULL);
                return { type: 'ALTER_COLUMN_SET_NOT_NULL', columnName };
            }

            throw new Error(`Parser error: Expected DATA TYPE, DEFAULT, or NOT NULL after SET, got ${this.currentToken.value}`);
        }

        if (this._isContextualWord('TYPE')) {
            this.eat(this.currentToken.type); // TYPE
            const targetType = this.parseColumnType();
            let usingExpr = null;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'USING') {
                this.eat(TOKEN_TYPES.KEYWORD);
                usingExpr = this.parseExpression();
            }
            return { type: 'ALTER_COLUMN_TYPE', columnName, targetType, usingExpr };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DROP') {
            this.eat(TOKEN_TYPES.KEYWORD); // DROP

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DEFAULT') {
                this.eat(TOKEN_TYPES.KEYWORD); // DEFAULT
                return { type: 'ALTER_COLUMN_DROP_DEFAULT', columnName };
            }

            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'NOT') {
                this.eat(TOKEN_TYPES.KEYWORD); // NOT
                if (this.currentToken.type !== TOKEN_TYPES.NULL) {
                    throw new Error("Parser error: Expected 'NULL' after 'DROP NOT'");
                }
                this.eat(TOKEN_TYPES.NULL);
                return { type: 'ALTER_COLUMN_DROP_NOT_NULL', columnName };
            }

            throw new Error(`Parser error: Expected DEFAULT or NOT NULL after DROP, got ${this.currentToken.value}`);
        }

        throw new Error(
            `Parser error: Expected SET, DROP, or TYPE in ALTER COLUMN ${columnName}, got ${this.currentToken.value}`
        );
    }

    /**
     * Parses ALTER USER | ROLE name [[WITH] options...].
     * @returns {Object} AST node for ALTER_ROLE_STATEMENT
     */
    parseAlterRoleStatement() {
        this.eat(this.currentToken.type); // USER | ROLE
        const roleName = this.consumeIdentifier().value;
        const options = this._parseRoleOptions();

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'ALTER_ROLE_STATEMENT',
            roleName,
            options
        };
    }

    /**
     * Parses ALTER DATABASE name (OWNER TO role | SET TABLESPACE ts).
     * @returns {Object} AST node for ALTER_DATABASE_STATEMENT
     */
    parseAlterDatabaseStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT DATABASE
        const databaseName = this.consumeIdentifier().value;

        if (this._isContextualWord('OWNER')) {
            this.eat(this.currentToken.type);
            this._eatContextualWord('TO', "Parser error: Expected 'TO' after OWNER");
            const owner = this.consumeIdentifier().value;
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return {
                type: 'ALTER_DATABASE_STATEMENT',
                databaseName,
                action: 'OWNER_TO',
                owner
            };
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SET') {
            this.eat(TOKEN_TYPES.KEYWORD); // SET
            this._eatContextualWord('TABLESPACE', "Parser error: Expected 'TABLESPACE' after ALTER DATABASE ... SET");
            const tablespace = this.consumeIdentifier().value;
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            return {
                type: 'ALTER_DATABASE_STATEMENT',
                databaseName,
                action: 'SET_TABLESPACE',
                tablespace
            };
        }

        throw new Error(`Parser error: Unsupported ALTER DATABASE clause near '${this.currentToken.value}'`);
    }

    /**
     * Parses the comma-separated privilege names or role names at the start of GRANT/REVOKE.
     * @returns {{ items: string[], sawPrivilegeKeyword: boolean }}
     * @private
     */
    _parseGrantOrRevokeItems() {
        const items = [];
        let sawPrivilegeKeyword = false;
        const privKeywords = new Set(['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'REFERENCES', 'CREATE']);

        const parseOne = () => {
            if (this._isContextualWord('ALL')) {
                this.eat(this.currentToken.type);
                if (this._isContextualWord('PRIVILEGES')) {
                    this.eat(this.currentToken.type);
                }
                sawPrivilegeKeyword = true;
                return 'ALL PRIVILEGES';
            }
            if (this._isContextualWord('TRUNCATE')) {
                this.eat(this.currentToken.type);
                sawPrivilegeKeyword = true;
                return 'TRUNCATE';
            }
            if (
                this.currentToken.type === TOKEN_TYPES.KEYWORD &&
                privKeywords.has(this.currentToken.value)
            ) {
                const kw = this.currentToken.value;
                this.eat(TOKEN_TYPES.KEYWORD);
                sawPrivilegeKeyword = true;
                return kw;
            }
            return this.consumeIdentifier().value;
        };

        items.push(parseOne());
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            items.push(parseOne());
        }
        return { items, sawPrivilegeKeyword };
    }

    /**
     * Parses the ON <object_target> clause for GRANT/REVOKE privilege statements.
     * @returns {{ objectType: 'ALL_TABLES_IN_SCHEMA'|'SCHEMA'|'DATABASE'|'TABLE', targets: Array, schemas: string[]|null }}
     * @private
     */
    _parsePrivilegeObjectTarget() {
        if (this._isContextualWord('ALL')) {
            this.eat(this.currentToken.type); // ALL
            this._eatContextualWord('TABLES', "Parser error: Expected 'TABLES' after ALL in GRANT/REVOKE");
            this._eatContextualWord('IN', "Parser error: Expected 'IN' after ALL TABLES");
            this._eatContextualWord('SCHEMA', "Parser error: Expected 'SCHEMA' after ALL TABLES IN");
            const schemas = [this.consumeIdentifier().value];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                schemas.push(this.consumeIdentifier().value);
            }
            return { objectType: 'ALL_TABLES_IN_SCHEMA', targets: [], schemas };
        }

        if (this._isContextualWord('SCHEMA')) {
            this.eat(this.currentToken.type); // SCHEMA
            const targets = [this.consumeIdentifier().value];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                targets.push(this.consumeIdentifier().value);
            }
            return { objectType: 'SCHEMA', targets, schemas: null };
        }

        if (this._isContextualWord('DATABASE')) {
            this.eat(this.currentToken.type); // DATABASE
            const targets = [this.consumeIdentifier().value];
            while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                this.eat(TOKEN_TYPES.COMMA);
                targets.push(this.consumeIdentifier().value);
            }
            return { objectType: 'DATABASE', targets, schemas: null };
        }

        if (this._isContextualWord('TABLE')) {
            this.eat(this.currentToken.type); // TABLE
        }
        const targets = [this.parseQualifiedTableName()];
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            targets.push(this.parseQualifiedTableName());
        }
        return { objectType: 'TABLE', targets, schemas: null };
    }

    /**
     * Parses a comma-separated grantee list (`PUBLIC` or role names).
     * @returns {string[]}
     * @private
     */
    _parseGranteeList() {
        const parseOne = () => {
            if (
                this.currentToken.type === TOKEN_TYPES.IDENTIFIER &&
                !this.currentToken.quoted &&
                this.currentToken.value === 'public'
            ) {
                this.eat(TOKEN_TYPES.IDENTIFIER);
                return 'PUBLIC';
            }
            return this.consumeIdentifier().value;
        };

        const grantees = [parseOne()];
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            grantees.push(parseOne());
        }
        return grantees;
    }

    /**
     * Parses GRANT role membership or object-level privileges.
     * @returns {Object} AST node for GRANT_ROLE_STATEMENT or GRANT_PRIVILEGES_STATEMENT
     */
    parseGrantStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT GRANT

        const { items, sawPrivilegeKeyword } = this._parseGrantOrRevokeItems();

        if (this._isContextualWord('ON')) {
            this.eat(TOKEN_TYPES.KEYWORD); // ON
            const { objectType, targets, schemas } = this._parsePrivilegeObjectTarget();
            this._eatContextualWord('TO', "Parser error: Expected 'TO' in GRANT statement");
            const grantees = this._parseGranteeList();

            let withGrantOption = false;
            if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
                this.eat(TOKEN_TYPES.KEYWORD);
                this._eatContextualWord('GRANT', "Parser error: Expected 'GRANT' after WITH");
                this._eatContextualWord('OPTION', "Parser error: Expected 'OPTION' after WITH GRANT");
                withGrantOption = true;
            }

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'GRANT_PRIVILEGES_STATEMENT',
                privileges: items,
                objectType,
                targets,
                schemas,
                grantees,
                withGrantOption
            };
        }

        if (sawPrivilegeKeyword) {
            throw new Error(`Parser error: Expected 'ON' after privilege list in GRANT statement`);
        }

        this._eatContextualWord('TO', "Parser error: Expected 'TO' in GRANT statement");

        const grantees = [this.consumeIdentifier().value];
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            grantees.push(this.consumeIdentifier().value);
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
            this.eat(TOKEN_TYPES.KEYWORD);
            this._eatContextualWord('ADMIN');
            this._eatContextualWord('OPTION');
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'GRANT_ROLE_STATEMENT',
            roles: items,
            grantees
        };
    }

    /**
     * Parses REVOKE role membership or object-level privileges.
     * @returns {Object} AST node for REVOKE_ROLE_STATEMENT or REVOKE_PRIVILEGES_STATEMENT
     */
    parseRevokeStatement() {
        this.eat(TOKEN_TYPES.KEYWORD); // EAT REVOKE

        let grantOptionFor = false;
        let adminOptionFor = false;
        if (this._isContextualWord('GRANT') && this._isContextualWord('OPTION', this._peekNextToken())) {
            this.eat(this.currentToken.type); // GRANT
            this._eatContextualWord('OPTION');
            this._eatContextualWord('FOR', "Parser error: Expected 'FOR' after GRANT OPTION");
            grantOptionFor = true;
        } else if (this._isContextualWord('ADMIN') && this._isContextualWord('OPTION', this._peekNextToken())) {
            this.eat(this.currentToken.type); // ADMIN
            this._eatContextualWord('OPTION');
            this._eatContextualWord('FOR', "Parser error: Expected 'FOR' after ADMIN OPTION");
            adminOptionFor = true;
        }

        const { items, sawPrivilegeKeyword } = this._parseGrantOrRevokeItems();

        if (this._isContextualWord('ON')) {
            if (adminOptionFor) {
                throw new Error("Parser error: ADMIN OPTION FOR applies only to role membership REVOKE");
            }
            this.eat(TOKEN_TYPES.KEYWORD); // ON
            const { objectType, targets, schemas } = this._parsePrivilegeObjectTarget();

            if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM')) {
                throw new Error(`Parser error: Expected 'FROM' in REVOKE statement, got ${this.currentToken.value}`);
            }
            this.eat(TOKEN_TYPES.KEYWORD); // FROM
            const grantees = this._parseGranteeList();

            if (this._isContextualWord('CASCADE') || this._isContextualWord('RESTRICT')) {
                this.eat(this.currentToken.type);
            }

            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }

            return {
                type: 'REVOKE_PRIVILEGES_STATEMENT',
                privileges: items,
                objectType,
                targets,
                schemas,
                grantees,
                grantOptionFor
            };
        }

        if (sawPrivilegeKeyword || grantOptionFor) {
            throw new Error(`Parser error: Expected 'ON' after privilege list in REVOKE statement`);
        }

        if (!(this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'FROM')) {
            throw new Error(`Parser error: Expected 'FROM' in REVOKE statement, got ${this.currentToken.value}`);
        }
        this.eat(TOKEN_TYPES.KEYWORD); // FROM

        const grantees = [this.consumeIdentifier().value];
        while (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            grantees.push(this.consumeIdentifier().value);
        }

        if (this._isContextualWord('CASCADE') || this._isContextualWord('RESTRICT')) {
            this.eat(this.currentToken.type);
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'REVOKE_ROLE_STATEMENT',
            roles: items,
            grantees,
            adminOptionFor
        };
    }

    /**
     * Parses RESET (ROLE | SESSION AUTHORIZATION | ALL | variable_name).
     * @returns {Object} AST node for RESET_* statement
     */
    parseResetStatement() {
        this.eat(this.currentToken.type); // EAT RESET

        let ast;
        if (this._isContextualWord('ROLE')) {
            this.eat(this.currentToken.type); // ROLE
            ast = { type: 'RESET_ROLE_STATEMENT' };
        } else if (
            this._isContextualWord('SESSION') &&
            this._isContextualWord('AUTHORIZATION', this._peekNextToken())
        ) {
            this.eat(this.currentToken.type); // SESSION
            this.eat(this.currentToken.type); // AUTHORIZATION
            ast = { type: 'RESET_SESSION_AUTHORIZATION_STATEMENT' };
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ALL') {
            this.eat(TOKEN_TYPES.KEYWORD); // ALL
            ast = { type: 'RESET_STATEMENT', all: true, variable: null };
        } else {
            const variable = this.consumeIdentifier(
                `Parse error: Expected configuration parameter name after RESET, got ${this.currentToken.value}`
            ).value;
            ast = { type: 'RESET_STATEMENT', all: false, variable };
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return ast;
    }

    /**
     * Parses DISCARD (PLANS | ALL | TEMP | TEMPORARY | SEQUENCES) statement.
     * @returns {{ type: 'DISCARD_STATEMENT', target: 'PLANS'|'ALL'|'TEMP'|'SEQUENCES' }}
     */
    parseDiscardStatement() {
        this.eat(this.currentToken.type); // EAT DISCARD

        let target;
        if (this._isContextualWord('PLANS')) {
            this.eat(this.currentToken.type);
            target = 'PLANS';
        } else if (this._isContextualWord('ALL')) {
            this.eat(this.currentToken.type);
            target = 'ALL';
        } else if (this._isContextualWord('TEMP') || this._isContextualWord('TEMPORARY')) {
            this.eat(this.currentToken.type);
            target = 'TEMP';
        } else if (this._isContextualWord('SEQUENCES')) {
            this.eat(this.currentToken.type);
            target = 'SEQUENCES';
        } else {
            throw new Error(
                `Parse error: Expected PLANS, ALL, TEMP, TEMPORARY, or SEQUENCES after DISCARD, got ${this.currentToken.value}`
            );
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'DISCARD_STATEMENT', target };
    }

    /**
     * Parses `PREPARE name [ ( data_type [, ...] ) ] AS statement [;]`.
     * Preserves exact case for double-quoted statement names and captures the inner
     * SQL body so SQL-prepared statements interoperate with PgWire Describe/Bind.
     * @returns {{ type: 'PREPARE_STATEMENT', name: string, paramTypes: string[], statement: Object, sql: string }}
     */
    parsePrepareStatement() {
        this.eat(this.currentToken.type); // EAT PREPARE

        const nameTok = this.consumeIdentifier(
            `Parse error: Expected prepared statement name after PREPARE, got ${this.currentToken.value}`
        );
        const name = nameTok.quoted ? nameTok.rawValue : nameTok.value;

        const paramTypes = [];
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
                while (true) {
                    const typeInfo = this.parseColumnType();
                    paramTypes.push(typeInfo.dataType);
                    if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                        this.eat(TOKEN_TYPES.COMMA);
                    } else {
                        break;
                    }
                }
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        }

        if (this.currentToken.type !== TOKEN_TYPES.KEYWORD || this.currentToken.value !== 'AS') {
            throw new Error(`Parse error: Expected AS in PREPARE statement, got ${this.currentToken.value}`);
        }
        const bodyStartPos = this.lexer.position;
        this.eat(TOKEN_TYPES.KEYWORD); // EAT AS

        let statement;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
            statement = this.parseWithStatement();
        } else if (
            (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SELECT') ||
            this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN
        ) {
            statement = this.parseSelectOrSetOperation();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'INSERT') {
            statement = this.parseInsertStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UPDATE') {
            statement = this.parseUpdateStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DELETE') {
            statement = this.parseDeleteStatement();
        } else {
            throw new Error(
                `Parse error: Expected SELECT, INSERT, UPDATE, or DELETE after PREPARE ... AS, got ${this.currentToken.value}`
            );
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        const sql = this.lexer.input.slice(bodyStartPos).replace(/;\s*$/, '').trim();
        return {
            type: 'PREPARE_STATEMENT',
            name,
            paramTypes,
            statement,
            sql
        };
    }

    /**
     * Parses `EXECUTE name [ ( param_expr [, ...] ) ] [;]`.
     * @returns {{ type: 'EXECUTE_STATEMENT', name: string, arguments: Object[] }}
     */
    parseExecuteStatement() {
        this.eat(this.currentToken.type); // EAT EXECUTE

        const nameTok = this.consumeIdentifier(
            `Parse error: Expected prepared statement name after EXECUTE, got ${this.currentToken.value}`
        );
        const name = nameTok.quoted ? nameTok.rawValue : nameTok.value;

        const args = [];
        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
                while (true) {
                    args.push(this.parseExpression());
                    if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                        this.eat(TOKEN_TYPES.COMMA);
                    } else {
                        break;
                    }
                }
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'EXECUTE_STATEMENT',
            name,
            arguments: args
        };
    }

    /**
     * Parses `DEALLOCATE [ PREPARE ] ( name | ALL ) [;]`.
     * @returns {{ type: 'DEALLOCATE_STATEMENT', all: boolean, name: string|null }}
     */
    parseDeallocateStatement() {
        this.eat(this.currentToken.type); // EAT DEALLOCATE

        if (this._isContextualWord('PREPARE')) {
            this.eat(this.currentToken.type);
        }

        let all = false;
        let name = null;
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ALL') {
            this.eat(TOKEN_TYPES.KEYWORD);
            all = true;
        } else {
            const nameTok = this.consumeIdentifier(
                `Parse error: Expected prepared statement name or ALL after DEALLOCATE, got ${this.currentToken.value}`
            );
            name = nameTok.quoted ? nameTok.rawValue : nameTok.value;
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'DEALLOCATE_STATEMENT',
            all,
            name
        };
    }

    /**
     * Parses USE database statement.
     * Syntax: USE database_name [;]
     * @returns {Object} AST node for USE_DATABASE_STATEMENT
     */
    parseUseStatement() {
        this.eat(this.currentToken.type); // EAT USE

        const databaseName = this.consumeIdentifier().value;

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'USE_DATABASE_STATEMENT',
            databaseName
        };
    }

    parse() {
        let ast = null;

        if (this.currentToken.type === TOKEN_TYPES.EOF) {
            return null;
        }
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
            if (this.currentToken.type === TOKEN_TYPES.EOF) {
                return null;
            }
        }

        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'EXPLAIN') {
            ast = this.parseExplainStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'WITH') {
            ast = this.parseWithStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SELECT') {
            ast = this.parseSelectOrSetOperation();
        } else if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            ast = this.parseSelectOrSetOperation();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CREATE') {
            ast = this.parseCreateStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DROP') {
            ast = this.parseDropStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'INSERT') {
            ast = this.parseInsertStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'CHECKPOINT') {
            this.eat(TOKEN_TYPES.KEYWORD);
            if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
                this.eat(TOKEN_TYPES.SEMICOLON);
            }
            ast = { type: 'CHECKPOINT_STATEMENT' };
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'UPDATE') {
            ast = this.parseUpdateStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'BEGIN') {
            ast = this.parseBeginStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'COMMIT') {
            ast = this.parseCommitStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ROLLBACK') {
            ast = this.parseRollbackStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SAVEPOINT') {
            ast = this.parseSavepointStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'RELEASE') {
            ast = this.parseReleaseSavepointStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DELETE') {
            ast = this.parseDeleteStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SHOW') {
            ast = this.parseShowStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'DESCRIBE') {
            ast = this.parseDescribeStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ANALYZE') {
            ast = this.parseAnalyzeStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'SET') {
            ast = this.parseSetStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'ALTER') {
            ast = this.parseAlterStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'GRANT') {
            ast = this.parseGrantStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'REVOKE') {
            ast = this.parseRevokeStatement();
        } else if (this._isContextualWord('BACKUP')) {
            ast = this.parseBackupStatement();
        } else if (this._isContextualWord('PROMOTE')) {
            ast = this.parsePromoteStatement();
        } else if (this._isContextualWord('TRUNCATE')) {
            ast = this.parseTruncateStatement();
        } else if (this._isContextualWord('LOCK')) {
            ast = this.parseLockTableStatement();
        } else if (this._isContextualWord('COPY')) {
            ast = this.parseCopyStatement();
        } else if (this._isContextualWord('RESET')) {
            ast = this.parseResetStatement();
        } else if (this._isContextualWord('DISCARD')) {
            ast = this.parseDiscardStatement();
        } else if (this._isContextualWord('PREPARE')) {
            ast = this.parsePrepareStatement();
        } else if (this._isContextualWord('EXECUTE')) {
            ast = this.parseExecuteStatement();
        } else if (this._isContextualWord('DEALLOCATE')) {
            ast = this.parseDeallocateStatement();
        } else if (this._isContextualWord('LISTEN') && !this.currentToken.quoted) {
            ast = this.parseListenStatement();
        } else if (this._isContextualWord('UNLISTEN') && !this.currentToken.quoted) {
            ast = this.parseUnlistenStatement();
        } else if (this._isContextualWord('NOTIFY') && !this.currentToken.quoted) {
            ast = this.parseNotifyStatement();
        } else if (this.currentToken.type === TOKEN_TYPES.IDENTIFIER && this.currentToken.value === 'use') {
            ast = this.parseUseStatement();
        } else {
            throw new Error(`Parse error: Unexpected start of statement ${this.currentToken.value}`);
        }

        if (this.currentToken.type !== TOKEN_TYPES.EOF) {
            throw new Error(`Parser error: Unexpected token '${this.currentToken.value}' (${this.currentToken.type}) after end of statement. Expected EOF.`);
        }

        return ast;
    }

    /**
     * Parses `LISTEN <channel>`.
     * @returns {{ type: 'LISTEN_STATEMENT', channel: string }}
     */
    parseListenStatement() {
        this.eat(this.currentToken.type); // LISTEN
        const channel = this.consumeIdentifier(
            `Parser error: Expected channel name after LISTEN, got ${this.currentToken.value}`
        ).value;
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'LISTEN_STATEMENT', channel };
    }

    /**
     * Parses `UNLISTEN (<channel> | *)`.
     * @returns {{ type: 'UNLISTEN_STATEMENT', all: boolean, channel: string|null }}
     */
    parseUnlistenStatement() {
        this.eat(this.currentToken.type); // UNLISTEN
        let all = false;
        let channel = null;
        if (this.currentToken.type === TOKEN_TYPES.ASTERISK) {
            this.eat(TOKEN_TYPES.ASTERISK);
            all = true;
        } else {
            channel = this.consumeIdentifier(
                `Parser error: Expected channel name or '*' after UNLISTEN, got ${this.currentToken.value}`
            ).value;
        }
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'UNLISTEN_STATEMENT', all, channel };
    }

    /**
     * Parses `NOTIFY <channel> [, '<payload>']`.
     * @returns {{ type: 'NOTIFY_STATEMENT', channel: string, payload: string }}
     */
    parseNotifyStatement() {
        this.eat(this.currentToken.type); // NOTIFY
        const channel = this.consumeIdentifier(
            `Parser error: Expected channel name after NOTIFY, got ${this.currentToken.value}`
        ).value;
        let payload = '';
        if (this.currentToken.type === TOKEN_TYPES.COMMA) {
            this.eat(TOKEN_TYPES.COMMA);
            if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                throw new Error(`Parser error: Expected string payload after ',' in NOTIFY, got ${this.currentToken.type}`);
            }
            payload = this.currentToken.value;
            this.eat(TOKEN_TYPES.STRING);
        }
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'NOTIFY_STATEMENT', channel, payload };
    }

    /**
     * Parses `BACKUP [DATABASE] TO '<target_path>' [;]`.
     * Uses contextual matching so `backup` remains unreserved for table/column identifiers.
     * @returns {{ type: 'BACKUP_STATEMENT', scope: 'cluster'|'database', targetPath: string }}
     */
    parseBackupStatement() {
        this._eatContextualWord('BACKUP');
        let scope = 'cluster';
        if (this._isContextualWord('DATABASE')) {
            this.eat(this.currentToken.type);
            scope = 'database';
        }
        this._eatContextualWord('TO', "Parser error: Expected 'TO' in BACKUP statement");
        if (this.currentToken.type !== TOKEN_TYPES.STRING) {
            throw new Error(
                `Parser error: Expected backup destination path string literal, got ${this.currentToken.type}`
            );
        }
        const targetPath = this.currentToken.value;
        this.eat(TOKEN_TYPES.STRING);
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return {
            type: 'BACKUP_STATEMENT',
            scope,
            targetPath
        };
    }

    /**
     * Parses `PROMOTE [;]`. Uses contextual matching so `promote` remains an unreserved identifier.
     * @returns {{ type: 'PROMOTE_STATEMENT' }}
     */
    parsePromoteStatement() {
        this._eatContextualWord('PROMOTE');
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }
        return { type: 'PROMOTE_STATEMENT' };
    }

    /**
     * Parses `TRUNCATE [TABLE] [ONLY] table [, ...] [RESTART IDENTITY | CONTINUE IDENTITY] [CASCADE | RESTRICT] [;]`.
     * @returns {{ type: 'TRUNCATE_STATEMENT', targets: Array<{ schemaName: string|null, tableName: string }>, restartIdentity: boolean, cascade: boolean }}
     */
    parseTruncateStatement() {
        this._eatContextualWord('TRUNCATE');
        if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'TABLE') {
            this.eat(TOKEN_TYPES.KEYWORD);
        } else if (this._isContextualWord('TABLE')) {
            this.eat(this.currentToken.type);
        }

        const targets = [];
        do {
            if (targets.length > 0) {
                this.eat(TOKEN_TYPES.COMMA);
            }
            if (this._isContextualWord('ONLY')) {
                this.eat(this.currentToken.type);
            }
            targets.push(this.parseQualifiedTableName());
        } while (this.currentToken.type === TOKEN_TYPES.COMMA);

        let restartIdentity = false;
        if (this._isContextualWord('RESTART') || this._isContextualWord('CONTINUE')) {
            const action = String(this.currentToken.value).toUpperCase();
            this.eat(this.currentToken.type);
            this._eatContextualWord('IDENTITY', `Parser error: Expected 'IDENTITY' after ${action} in TRUNCATE`);
            restartIdentity = action === 'RESTART';
        }

        let cascade = false;
        if (this._isContextualWord('CASCADE')) {
            this.eat(this.currentToken.type);
            cascade = true;
        } else if (this._isContextualWord('RESTRICT')) {
            this.eat(this.currentToken.type);
            cascade = false;
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'TRUNCATE_STATEMENT',
            targets,
            restartIdentity,
            cascade
        };
    }

    /**
     * Parses `LOCK [TABLE] [ONLY] table [, ...] [IN <lockmode> MODE] [NOWAIT] [;]`.
     * Uses contextual matching so `lock` remains unreserved for table/column identifiers.
     * @returns {{ type: 'LOCK_TABLE_STATEMENT', targets: Array<{ schemaName: string|null, tableName: string }>, lockMode: string, nowait: boolean }}
     */
    parseLockTableStatement() {
        this._eatContextualWord('LOCK');
        if (this._isContextualWord('TABLE')) {
            this.eat(this.currentToken.type);
        }

        const targets = [];
        do {
            if (targets.length > 0) {
                this.eat(TOKEN_TYPES.COMMA);
            }
            if (this._isContextualWord('ONLY')) {
                this.eat(this.currentToken.type);
            }
            targets.push(this.parseQualifiedTableName());
        } while (this.currentToken.type === TOKEN_TYPES.COMMA);

        let lockMode = 'ACCESS EXCLUSIVE';
        if (this._isContextualWord('IN')) {
            this.eat(this.currentToken.type);
            if (this._isContextualWord('ACCESS')) {
                this.eat(this.currentToken.type);
                if (this._isContextualWord('SHARE')) {
                    this.eat(this.currentToken.type);
                    lockMode = 'ACCESS SHARE';
                } else if (this._isContextualWord('EXCLUSIVE')) {
                    this.eat(this.currentToken.type);
                    lockMode = 'ACCESS EXCLUSIVE';
                } else {
                    throw new Error(`Parser error: Expected 'SHARE' or 'EXCLUSIVE' after 'ACCESS' in LOCK TABLE`);
                }
            } else if (this._isContextualWord('ROW')) {
                this.eat(this.currentToken.type);
                if (this._isContextualWord('SHARE')) {
                    this.eat(this.currentToken.type);
                    lockMode = 'ROW SHARE';
                } else if (this._isContextualWord('EXCLUSIVE')) {
                    this.eat(this.currentToken.type);
                    lockMode = 'ROW EXCLUSIVE';
                } else {
                    throw new Error(`Parser error: Expected 'SHARE' or 'EXCLUSIVE' after 'ROW' in LOCK TABLE`);
                }
            } else if (this._isContextualWord('SHARE')) {
                this.eat(this.currentToken.type);
                if (this._isContextualWord('UPDATE')) {
                    this.eat(this.currentToken.type);
                    this._eatContextualWord('EXCLUSIVE', `Parser error: Expected 'EXCLUSIVE' after 'SHARE UPDATE' in LOCK TABLE`);
                    lockMode = 'SHARE UPDATE EXCLUSIVE';
                } else if (this._isContextualWord('ROW')) {
                    this.eat(this.currentToken.type);
                    this._eatContextualWord('EXCLUSIVE', `Parser error: Expected 'EXCLUSIVE' after 'SHARE ROW' in LOCK TABLE`);
                    lockMode = 'SHARE ROW EXCLUSIVE';
                } else {
                    lockMode = 'SHARE';
                }
            } else if (this._isContextualWord('EXCLUSIVE')) {
                this.eat(this.currentToken.type);
                lockMode = 'EXCLUSIVE';
            } else {
                throw new Error(`Parser error: Unexpected lock mode '${this.currentToken.value}' in LOCK TABLE`);
            }
            this._eatContextualWord('MODE', `Parser error: Expected 'MODE' after lock mode '${lockMode}' in LOCK TABLE`);
        }

        let nowait = false;
        if (this._isContextualWord('NOWAIT')) {
            this.eat(this.currentToken.type);
            nowait = true;
        }

        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'LOCK_TABLE_STATEMENT',
            targets,
            lockMode,
            nowait
        };
    }

    /**
     * Parses a single `COPY` boolean option value (`TRUE`/`FALSE`/`ON`/`OFF`/`1`/`0`, or implicit `true`).
     * @returns {boolean}
     * @private
     */
    _parseCopyBooleanValue() {
        if (this.currentToken.type === TOKEN_TYPES.BOOLEAN) {
            const val = Boolean(this.currentToken.value);
            this.eat(TOKEN_TYPES.BOOLEAN);
            return val;
        }
        if (this.currentToken.type === TOKEN_TYPES.NUMBER) {
            const val = Number(this.currentToken.value);
            if (val === 0 || val === 1) {
                this.eat(TOKEN_TYPES.NUMBER);
                return val === 1;
            }
        }
        if (this.currentToken.type === TOKEN_TYPES.IDENTIFIER || this.currentToken.type === TOKEN_TYPES.KEYWORD) {
            const word = String(this.currentToken.value).toUpperCase();
            if (word === 'TRUE' || word === 'ON' || word === 'T') {
                this.eat(this.currentToken.type);
                return true;
            }
            if (word === 'FALSE' || word === 'OFF' || word === 'F') {
                this.eat(this.currentToken.type);
                return false;
            }
        }
        if (this.currentToken.type === TOKEN_TYPES.STRING) {
            const word = String(this.currentToken.value).trim().toLowerCase();
            if (word === 'true' || word === 'on' || word === 't' || word === '1') {
                this.eat(TOKEN_TYPES.STRING);
                return true;
            }
            if (word === 'false' || word === 'off' || word === 'f' || word === '0') {
                this.eat(TOKEN_TYPES.STRING);
                return false;
            }
        }
        return true;
    }

    /**
     * Parses parenthesized or legacy COPY option clauses into a normalized option bag.
     * @returns {{ format?: string, delimiter?: string, nullString?: string, header?: boolean, quote?: string, escape?: string }}
     * @private
     */
    _parseCopyOptions() {
        const options = {};

        if (this._isContextualWord('WITH')) {
            this.eat(this.currentToken.type);
        }

        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            while (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
                if (this._isContextualWord('FORMAT')) {
                    this.eat(this.currentToken.type);
                    if (
                        this.currentToken.type !== TOKEN_TYPES.IDENTIFIER &&
                        this.currentToken.type !== TOKEN_TYPES.KEYWORD &&
                        this.currentToken.type !== TOKEN_TYPES.STRING
                    ) {
                        throw new Error('Parser error: Expected format name after FORMAT in COPY');
                    }
                    options.format = String(this.currentToken.value).toLowerCase();
                    this.eat(this.currentToken.type);
                } else if (this._isContextualWord('DELIMITER')) {
                    this.eat(this.currentToken.type);
                    if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                        throw new Error('Parser error: Expected string literal after DELIMITER in COPY');
                    }
                    options.delimiter = this.currentToken.value;
                    this.eat(TOKEN_TYPES.STRING);
                } else if (this._isContextualWord('NULL') || this.currentToken.type === TOKEN_TYPES.NULL) {
                    this.eat(this.currentToken.type);
                    if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                        throw new Error('Parser error: Expected string literal after NULL in COPY');
                    }
                    options.nullString = this.currentToken.value;
                    this.eat(TOKEN_TYPES.STRING);
                } else if (this._isContextualWord('HEADER')) {
                    this.eat(this.currentToken.type);
                    if (
                        this.currentToken.type !== TOKEN_TYPES.COMMA &&
                        this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE
                    ) {
                        options.header = this._parseCopyBooleanValue();
                    } else {
                        options.header = true;
                    }
                } else if (this._isContextualWord('QUOTE')) {
                    this.eat(this.currentToken.type);
                    if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                        throw new Error('Parser error: Expected string literal after QUOTE in COPY');
                    }
                    options.quote = this.currentToken.value;
                    this.eat(TOKEN_TYPES.STRING);
                } else if (this._isContextualWord('ESCAPE')) {
                    this.eat(this.currentToken.type);
                    if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                        throw new Error('Parser error: Expected string literal after ESCAPE in COPY');
                    }
                    options.escape = this.currentToken.value;
                    this.eat(TOKEN_TYPES.STRING);
                } else {
                    throw new Error(`Parser error: Unrecognized COPY option '${this.currentToken.value}'`);
                }

                if (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                } else if (this.currentToken.type !== TOKEN_TYPES.PARENTHESIS_CLOSE) {
                    break;
                }
            }
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            return options;
        }

        while (
            this.currentToken.type !== TOKEN_TYPES.EOF &&
            this.currentToken.type !== TOKEN_TYPES.SEMICOLON
        ) {
            if (this._isContextualWord('BINARY')) {
                this.eat(this.currentToken.type);
                options.format = 'binary';
            } else if (this._isContextualWord('CSV')) {
                this.eat(this.currentToken.type);
                options.format = 'csv';
            } else if (this._isContextualWord('HEADER')) {
                this.eat(this.currentToken.type);
                options.header = true;
            } else if (this._isContextualWord('DELIMITER')) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                }
                if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                    throw new Error('Parser error: Expected string literal after DELIMITER in COPY');
                }
                options.delimiter = this.currentToken.value;
                this.eat(TOKEN_TYPES.STRING);
            } else if (this._isContextualWord('NULL')) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                }
                if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                    throw new Error('Parser error: Expected string literal after NULL in COPY');
                }
                options.nullString = this.currentToken.value;
                this.eat(TOKEN_TYPES.STRING);
            } else if (this._isContextualWord('QUOTE')) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                }
                if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                    throw new Error('Parser error: Expected string literal after QUOTE in COPY');
                }
                options.quote = this.currentToken.value;
                this.eat(TOKEN_TYPES.STRING);
            } else if (this._isContextualWord('ESCAPE')) {
                this.eat(this.currentToken.type);
                if (this.currentToken.type === TOKEN_TYPES.KEYWORD && this.currentToken.value === 'AS') {
                    this.eat(TOKEN_TYPES.KEYWORD);
                }
                if (this.currentToken.type !== TOKEN_TYPES.STRING) {
                    throw new Error('Parser error: Expected string literal after ESCAPE in COPY');
                }
                options.escape = this.currentToken.value;
                this.eat(TOKEN_TYPES.STRING);
            } else {
                throw new Error(`Parser error: Unexpected token '${this.currentToken.value}' in COPY options`);
            }
        }
        return options;
    }

    /**
     * Parses `COPY table [(cols)] FROM STDIN | TO STDOUT ...` and `COPY (query) TO STDOUT ...`.
     * @returns {Object} COPY_STATEMENT AST node
     */
    parseCopyStatement() {
        this._eatContextualWord('COPY');

        let targetType = 'TABLE';
        let schemaName = null;
        let tableName = null;
        let columns = null;
        let query = null;

        if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
            this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
            targetType = 'QUERY';
            query = this.parseSelectOrSetOperation({ consumeSemicolon: false });
            this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
        } else {
            const targetRef = this.parseQualifiedTableName();
            schemaName = targetRef.schemaName;
            tableName = targetRef.tableName;

            if (this.currentToken.type === TOKEN_TYPES.PARENTHESIS_OPEN) {
                this.eat(TOKEN_TYPES.PARENTHESIS_OPEN);
                columns = [this.consumeIdentifier().value];
                while (this.currentToken.type === TOKEN_TYPES.COMMA) {
                    this.eat(TOKEN_TYPES.COMMA);
                    columns.push(this.consumeIdentifier().value);
                }
                this.eat(TOKEN_TYPES.PARENTHESIS_CLOSE);
            }
        }

        let direction;
        if (this._isContextualWord('FROM')) {
            this.eat(this.currentToken.type);
            direction = 'FROM';
            if (targetType === 'QUERY') {
                throw new Error('Parser error: COPY (query) only supports TO STDOUT');
            }
        } else if (this._isContextualWord('TO')) {
            this.eat(this.currentToken.type);
            direction = 'TO';
        } else {
            throw new Error(`Parser error: Expected FROM or TO in COPY statement, got ${this.currentToken.value}`);
        }

        let source;
        let filePath = null;
        if (direction === 'FROM' && this._isContextualWord('STDIN')) {
            this.eat(this.currentToken.type);
            source = 'STDIN';
        } else if (direction === 'TO' && this._isContextualWord('STDOUT')) {
            this.eat(this.currentToken.type);
            source = 'STDOUT';
        } else if (this.currentToken.type === TOKEN_TYPES.STRING) {
            source = 'FILE';
            filePath = this.currentToken.value;
            this.eat(TOKEN_TYPES.STRING);
        } else {
            const expected = direction === 'FROM' ? 'STDIN' : 'STDOUT';
            throw new Error(`Parser error: Expected ${expected} in COPY statement, got ${this.currentToken.value}`);
        }

        const options = this._parseCopyOptions();
        if (this.currentToken.type === TOKEN_TYPES.SEMICOLON) {
            this.eat(TOKEN_TYPES.SEMICOLON);
        }

        return {
            type: 'COPY_STATEMENT',
            direction,
            targetType,
            schemaName,
            tableName,
            columns,
            query,
            source,
            filePath,
            options
        };
    }
}