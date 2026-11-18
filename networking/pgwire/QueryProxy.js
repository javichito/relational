import parseSql from '../../parser/index.js';
import executeSql, { ValidationError, DivisionByZeroError, getCatalogReader } from '../../execution-engine/index.js';
import { RELATIONAL_VERSION } from '../../utils/version.js';
import { IntrospectionHandler } from './IntrospectionHandler.js';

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
                        'current transaction is aborted, commands ignored until end of transaction block'
                    );
                    abortedErr.sqlState = '25P02';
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

            const ast = parseSql(query);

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
                session.transaction.failed = true;
            }
            let errorCode = 'XX000'; // internal_error
            if (e.sqlState) {
                errorCode = e.sqlState;
            } else if (e instanceof DivisionByZeroError) {
                errorCode = '22012'; // division_by_zero
            } else if (e instanceof ValidationError) {
                errorCode = '42601'; // syntax_error
            }

            e.code = errorCode; // Hack to pass error code back
            callback(e, null);
        }
    }
}
