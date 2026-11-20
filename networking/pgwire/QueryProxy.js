import parseSql from '../../parser/index.js';
import executeSql, {
    ValidationError,
    DivisionByZeroError,
    getCatalogReader,
    releaseTransactionSnapshot
} from '../../execution-engine/index.js';
import { RELATIONAL_VERSION } from '../../utils/version.js';
import { IntrospectionHandler } from './IntrospectionHandler.js';

const SQLSTATE_PATTERNS = [
    { pattern: /Serialization Error:/i, code: '40001' },
    { pattern: /Duplicate key value violates unique constraint|Cannot create unique index:\s*duplicate values/i, code: '23505' },
    { pattern: /NULL value not allowed|Missing value for NOT NULL/i, code: '23502' },
    { pattern: /Table .+ (?:doesn't|does not) exist|Unknown table:/i, code: '42P01' },
    { pattern: /Table .+ already exists/i, code: '42P07' },
    { pattern: /Schema .+ (?:doesn't|does not) exist|No schema has been selected/i, code: '3F000' },
    { pattern: /Schema .+ already exists/i, code: '42P06' },
    { pattern: /Index .+ already exists/i, code: '42P07' },
    { pattern: /Index .+ (?:doesn't|does not) exist/i, code: '42704' },
    { pattern: /Column .+ (?:does not|doesn't) exist|Unknown column:|Column .+ not found/i, code: '42703' },
    { pattern: /Column reference .+ is ambiguous|ORDER BY .+ is ambiguous/i, code: '42702' },
    { pattern: /Database .+ (?:doesn't|does not) exist/i, code: '3D000' },
    { pattern: /Database .+ already exists/i, code: '42P04' },
    { pattern: /invalid value for parameter/i, code: '22023' },
    { pattern: /unrecognized configuration parameter/i, code: '42704' },
    { pattern: /division by zero/i, code: '22012' },
    { pattern: /current transaction is aborted/i, code: '25P02' },
    { pattern: /inside a transaction|Transaction already in progress/i, code: '25001' },
    { pattern: /^(?:Parse(?:r)?|Lexer) error:|Unterminated string literal|Unknown keyword:/i, code: '42601' }
];

/**
 * Maps a thrown engine, binder, catalog, storage, or parser error to a standard
 * 5-character PostgreSQL SQLSTATE code. Prefers an explicit `err.sqlState` attached
 * at the throw site and falls back to message classification for errors originating
 * in lower-level storage or utility modules.
 * @param {Error} err - Error caught during query parsing or execution
 * @returns {string} 5-character PostgreSQL SQLSTATE code
 */
export function classifySqlState(err) {
    if (!err) return 'XX000';
    if (err.sqlState) return err.sqlState;
    if (err instanceof DivisionByZeroError) return '22012';

    const message = typeof err.message === 'string' ? err.message : '';
    for (const { pattern, code } of SQLSTATE_PATTERNS) {
        if (pattern.test(message)) {
            return code;
        }
    }

    if (err instanceof ValidationError) {
        // Generic semantic/access class rather than misreporting as a syntax error (42601)
        return '42000';
    }
    return 'XX000';
}

export class QueryProxy {
    /**
     * Executes a raw SQL query string through the relational database engine.
     * @param {string} query 
     * @param {object} session 
     * @param {function} callback - callback(error, result)
     */
    static async execute(query, session, callback) {
        try {
            if (session) {
                if (!Array.isArray(session.searchPath)) {
                    session.searchPath = ['public'];
                }
                if (!session.currentDatabase) {
                    session.currentDatabase = 'relational';
                }
                if (session.trackFailedTransaction === undefined) {
                    session.trackFailedTransaction = true;
                }
            }

            // Trim any trailing null bytes or whitespace just in case
            query = query.replace(/\0$/, '').trim();
            if (!query) {
                // Empty query string behavior in postgres returns empty result
                return callback(null, []);
            }

            // While a transaction is aborted, shortcut handlers (backslash commands and
            // SELECT version()) must not bypass the 25P02 aborted-transaction rejection.
            if (session?.transaction?.failed) {
                if (query.startsWith('\\') || /^\s*SELECT\s+version\s*\(\s*\)\s*;?\s*$/i.test(query)) {
                    const abortedErr = new ValidationError(
                        'current transaction is aborted, commands ignored until end of transaction block',
                        '25P02'
                    );
                    throw abortedErr;
                }
            }

            const introspectionResult = IntrospectionHandler.handle(
                query,
                session,
                getCatalogReader(session?.currentDatabase)
            );
            if (introspectionResult) {
                return callback(null, introspectionResult);
            }

            // PGWire compatibility: spoof PostgreSQL version for client drivers/ORMs
            // that probe version() during connection initialization
            if (/^\s*SELECT\s+version\s*\(\s*\)\s*;?\s*$/i.test(query)) {
                const versionString = `PostgreSQL 13.0.0 (compatible; Relational v${RELATIONAL_VERSION})`;
                return callback(null, {
                    column_names: ['version'],
                    column_types: ['TEXT'],
                    rows: [[versionString]],
                    command: 'SELECT 1'
                });
            }

            let ast;
            try {
                ast = parseSql(query);
            } catch (parseErr) {
                // Lexer and parser failures are always SQLSTATE 42601 (syntax_error)
                if (parseErr && typeof parseErr === 'object' && !parseErr.sqlState) {
                    parseErr.sqlState = '42601';
                }
                throw parseErr;
            }

            let result = await executeSql(ast, session);
            
            // executeSql returns a null-terminated JSON string (e.g. `{"status":"ok"}\0`)
            if (typeof result === 'string' && result.endsWith('\0')) {
                result = result.slice(0, -1);
                try {
                    result = JSON.parse(result);
                } catch {
                    // Ignore parse error, pass string as is if not JSON
                }
            }

            // Populate command tags so the pgwire protocol handler can reply with standard response headers.
            if (result && typeof result === 'object') {
                const COMMAND_TAGS = {
                    'BEGIN_TRANSACTION': 'BEGIN',
                    'COMMIT_TRANSACTION': 'COMMIT',
                    'ROLLBACK_TRANSACTION': 'ROLLBACK',
                    'CREATE_DATABASE_STATEMENT': 'CREATE DATABASE',
                    'DROP_DATABASE_STATEMENT': 'DROP DATABASE',
                    'USE_DATABASE_STATEMENT': 'USE',
                    'CREATE_SCHEMA_STATEMENT': 'CREATE SCHEMA',
                    'DROP_SCHEMA_STATEMENT': 'DROP SCHEMA',
                    'SET_STATEMENT': 'SET',
                    'CREATE_TABLE_EXPRESSION': 'CREATE TABLE',
                    'DROP_TABLE_EXPRESSION': 'DROP TABLE',
                    'CREATE_INDEX_STATEMENT': 'CREATE INDEX',
                    'DROP_INDEX_STATEMENT': 'DROP INDEX',
                    'CHECKPOINT_STATEMENT': 'CHECKPOINT',
                    'ANALYZE_STATEMENT': 'ANALYZE',
                    'EXPLAIN_STATEMENT': 'EXPLAIN',
                    'SHOW_STATEMENT': 'SHOW',
                    'SHOW_COLUMN_STATS_STATEMENT': 'SHOW',
                    'SHOW_TABLE_STATS_STATEMENT': 'SHOW',
                    'DESCRIBE_STATEMENT': 'DESCRIBE'
                };
                if (!result.command && ast && ast.type) {
                    if (ast.type === 'INSERT_INTO_EXPRESSION') {
                        result.command = `INSERT 0 ${result.rowCount ?? 0}`;
                    } else if (ast.type === 'UPDATE_STATEMENT') {
                        result.command = `UPDATE ${result.rowCount ?? 0}`;
                    } else if (ast.type === 'DELETE_STATEMENT') {
                        result.command = `DELETE ${result.rowCount ?? 0}`;
                    } else {
                        result.command = COMMAND_TAGS[ast.type] || ast.type;
                    }
                }
            }

            callback(null, result);
        } catch (e) {
            console.error('Error executing query via pgwire:', e);
            // Parse/introspection errors before executeSql must still abort an active transaction
            if (session && session.transaction) {
                releaseTransactionSnapshot(session.transaction);
                session.transaction.failed = true;
            }
            e.code = classifySqlState(e);
            callback(e, null);
        }
    }
}
