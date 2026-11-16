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
            if (session && !Array.isArray(session.searchPath)) {
                session.searchPath = ['public'];
            }

            // Trim any trailing null bytes or whitespace just in case
            query = query.replace(/\0$/, '').trim();
            if (!query) {
                // Empty query string behavior in postgres returns empty result
                return callback(null, []);
            }

            const introspectionResult = IntrospectionHandler.handle(query, session, getCatalogReader());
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

            // PGWire compatibility: silently accept only known driver-negotiation
            // SET commands (never swallow parse errors for SET search_path).
            if (/^\s*SET\s+/i.test(query)) {
                try {
                    parseSql(query);
                } catch (err) {
                    const match = query.match(/^\s*SET\s+(?:SESSION\s+|LOCAL\s+)?([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:=|TO)\s*/i);
                    const paramName = match ? match[1].toLowerCase() : null;
                    const DRIVER_NEGOTIATION_PARAMS = new Set([
                        'extra_float_digits',
                        'client_encoding',
                        'application_name',
                        'timezone',
                        'datestyle',
                        'standard_conforming_strings',
                        'integer_datetimes',
                        'intervalstyle',
                        'statement_timeout',
                        'lock_timeout',
                        'idle_in_transaction_session_timeout',
                        'default_transaction_isolation',
                        'transaction_isolation'
                    ]);
                    if (paramName && DRIVER_NEGOTIATION_PARAMS.has(paramName)) {
                        return callback(null, { status: 'ok', command: 'SET' });
                    }
                    throw err;
                }
            }

            // PGWire compatibility: mock SHOW for session variables that ORMs query
            // during startup (e.g. SHOW TRANSACTION ISOLATION LEVEL, SHOW server_version)
            if (/^\s*SHOW\s+/i.test(query)) {
                try {
                    parseSql(query);
                } catch {
                    // Parser doesn't recognize this SHOW target — return an empty mock
                    return callback(null, {
                        column_names: ['setting'],
                        column_types: ['TEXT'],
                        rows: [['']],
                        command: 'SHOW'
                    });
                }
            }

            const ast = parseSql(query);
            
            console.dir(ast, {
                showHidden: true,
                showColors: true,
                depth: null
            });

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
                    'CREATE_SCHEMA_STATEMENT': 'CREATE SCHEMA',
                    'DROP_SCHEMA_STATEMENT': 'DROP SCHEMA',
                    'SET_STATEMENT': 'SET',
                    'CREATE_TABLE_EXPRESSION': 'CREATE TABLE',
                    'DROP_TABLE_EXPRESSION': 'DROP TABLE',
                    'CREATE_INDEX_STATEMENT': 'CREATE INDEX',
                    'DROP_INDEX_STATEMENT': 'DROP INDEX',
                    'INSERT_INTO_EXPRESSION': 'INSERT',
                    'UPDATE_STATEMENT': 'UPDATE',
                    'DELETE_STATEMENT': 'DELETE',
                    'CHECKPOINT_STATEMENT': 'CHECKPOINT',
                    'ANALYZE_STATEMENT': 'ANALYZE',
                    'EXPLAIN_STATEMENT': 'EXPLAIN',
                    'SHOW_STATEMENT': 'SHOW',
                    'SHOW_COLUMN_STATS_STATEMENT': 'SHOW',
                    'SHOW_TABLE_STATS_STATEMENT': 'SHOW',
                    'DESCRIBE_STATEMENT': 'DESCRIBE'
                };
                if (ast && ast.type) {
                    result.command = COMMAND_TAGS[ast.type] || ast.type;
                }
            }

            callback(null, result);
        } catch (e) {
            console.error('Error executing query via pgwire:', e);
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
