import parseSql from '../../parser/index.js';
import executeSql, {
    describeSql,
    ValidationError,
    DivisionByZeroError,
    getCatalogReader,
    markTransactionAborted
} from '../../execution-engine/index.js';
import { RELATIONAL_VERSION } from '../../utils/version.js';
import { IntrospectionHandler } from './IntrospectionHandler.js';
import { resolveFieldDescriptor, oidToInternalType } from './PgTypeOids.js';

const SQLSTATE_PATTERNS = [
    { pattern: /deadlock detected/i, code: '40P01' },
    { pattern: /could not obtain lock|canceling statement due to lock timeout/i, code: '55P03' },
    { pattern: /Serialization Error:|could not serialize access/i, code: '40001' },
    { pattern: /Duplicate key value violates unique constraint|Cannot create unique index:\s*duplicate values/i, code: '23505' },
    { pattern: /violates check constraint/i, code: '23514' },
    { pattern: /violates foreign key constraint/i, code: '23503' },
    { pattern: /NULL value not allowed|Missing value for NOT NULL|violates not-null constraint/i, code: '23502' },
    { pattern: /there is no unique constraint matching given keys|there is no primary key for referenced table|number of referencing and referenced columns for foreign key/i, code: '42830' },
    { pattern: /Multiple primary keys for table/i, code: '42P16' },
    { pattern: /Duplicate column .+ in primary key/i, code: '42701' },
    { pattern: /cannot drop .+ because other objects depend on it|is not empty and cascade is false/i, code: '2BP01' },
    { pattern: /Table .+ (?:doesn't|does not) exist|Referenced table .+ does not exist|Unknown table:/i, code: '42P01' },
    { pattern: /Table .+ already exists|Relation .+ already exists/i, code: '42P07' },
    { pattern: /Schema .+ (?:doesn't|does not) exist|No schema has been selected/i, code: '3F000' },
    { pattern: /Schema .+ already exists/i, code: '42P06' },
    { pattern: /Index .+ already exists/i, code: '42P07' },
    { pattern: /Index .+ (?:doesn't|does not) exist/i, code: '42704' },
    { pattern: /Column .+ (?:does not|doesn't) exist|Column .+ named in key does not exist|Unknown column:|Column .+ not found/i, code: '42703' },
    { pattern: /Column reference .+ is ambiguous|ORDER BY .+ is ambiguous/i, code: '42702' },
    { pattern: /Database .+ (?:doesn't|does not) exist/i, code: '3D000' },
    { pattern: /Database .+ already exists/i, code: '42P04' },
    { pattern: /there is no parameter \$\d+/i, code: '42P02' },
    { pattern: /Invalid input syntax for type/i, code: '22P02' },
    { pattern: /invalid value for parameter|precision for type float must be between 1 and 53/i, code: '22023' },
    { pattern: /unrecognized configuration parameter/i, code: '42704' },
    { pattern: /division by zero/i, code: '22012' },
    { pattern: /savepoint .+ does not exist/i, code: '3B001' },
    { pattern: /can only be used in transaction blocks|No active transaction/i, code: '25P01' },
    { pattern: /current transaction is aborted/i, code: '25P02' },
    { pattern: /inside a transaction|Transaction already in progress/i, code: '25001' },
    { pattern: /^(?:Parse(?:r)?|Lexer) error:|Unterminated string literal|Unterminated block comment|Unknown keyword:/i, code: '42601' }
];

/**
 * Returns true when verbose PgWire query/protocol logging is explicitly enabled.
 * @returns {boolean}
 */
export function isPgWireDebugEnabled() {
    return process.env.PG_WIRE_DEBUG === 'true';
}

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
    if (err.code && typeof err.code === 'string' && err.code.length === 5) return err.code;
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

/**
 * Ensures default session properties are initialized before describing or executing a query.
 * @param {Object|null} session
 */
function ensureSessionDefaults(session) {
    if (!session) return;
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

/**
 * Builds RowDescription field descriptors for psql backslash commands without executing side effects.
 * @param {string} query - Trimmed backslash command
 * @returns {Array<Object>|null}
 */
function describeBackslashCommand(query) {
    const trimmed = query.replace(/;+\s*$/, '').trim();
    const makeTextFields = (names) => names.map(name => ({
        name,
        tableOid: 0,
        columnAttrNum: 0,
        ...resolveFieldDescriptor('TEXT')
    }));

    if (/^\\c(?:onnect)?(?:\s+\S+)?\s*$/i.test(trimmed)) {
        return makeTextFields(['current_database']);
    }
    if (/^\\dn\+?\s*$/i.test(trimmed)) {
        return makeTextFields(['schema_name']);
    }
    if (/^\\dt\+?(?:\s+\S+)?\s*$/i.test(trimmed)) {
        return makeTextFields(['schema_name', 'table_name']);
    }
    if (/^\\d\+?\s+\S+\s*$/i.test(trimmed)) {
        return makeTextFields([
            'schema_name', 'table_name', 'column_name', 'data_type', 'is_not_null', 'constraints', 'indexes'
        ]);
    }
    return null;
}

export class QueryProxy {
    /**
     * Parses and analyzes a SQL statement for PgWire Parse and Describe ('S'/'P') messages,
     * returning inferred `$1..$N` parameter OIDs and output column descriptors without executing it.
     * @param {string} rawQuery - Raw SQL query string
     * @param {Object|null} session - Connection session state
     * @param {number[]} [clientParamOids=[]] - Client-supplied parameter OIDs from Parse
     * @returns {{ isEmpty: boolean, paramOids: number[], inferredParamTypes: (string|null)[], resultFields: Array<Object>|null }}
     */
    static describeStatement(rawQuery, session, clientParamOids = []) {
        ensureSessionDefaults(session);

        const query = rawQuery.replace(/\0$/, '').trim();
        if (!query) {
            return {
                isEmpty: true,
                paramOids: [],
                inferredParamTypes: [],
                resultFields: null
            };
        }

        if (session?.transaction?.failed) {
            if (query.startsWith('\\') || /^\s*SELECT\s+version\s*\(\s*\)\s*;?\s*$/i.test(query)) {
                throw new ValidationError(
                    'current transaction is aborted, commands ignored until end of transaction block',
                    '25P02'
                );
            }
        }

        if (query.startsWith('\\')) {
            const fields = describeBackslashCommand(query);
            if (fields) {
                return {
                    isEmpty: false,
                    paramOids: [],
                    inferredParamTypes: [],
                    resultFields: fields
                };
            }
        }

        if (/^\s*SELECT\s+version\s*\(\s*\)\s*;?\s*$/i.test(query)) {
            return {
                isEmpty: false,
                paramOids: [],
                inferredParamTypes: [],
                resultFields: [{
                    name: 'version',
                    tableOid: 0,
                    columnAttrNum: 0,
                    ...resolveFieldDescriptor('TEXT')
                }]
            };
        }

        let ast;
        try {
            ast = parseSql(query);
        } catch (parseErr) {
            if (parseErr && typeof parseErr === 'object' && !parseErr.sqlState) {
                parseErr.sqlState = '42601';
            }
            throw parseErr;
        }

        if (!ast) {
            return {
                isEmpty: true,
                paramOids: [],
                inferredParamTypes: [],
                resultFields: null
            };
        }

        const clientParamTypes = clientParamOids.map(oid => oidToInternalType(oid));
        const { inferredParamTypes, resultColumns } = describeSql(ast, session, clientParamTypes);

        const effectiveParamCount = Math.max(clientParamOids.length, inferredParamTypes.length);
        const paramOids = [];
        for (let i = 0; i < effectiveParamCount; i++) {
            const clientOid = clientParamOids[i] ?? 0;
            if (clientOid !== 0) {
                paramOids.push(clientOid);
            } else {
                const inferred = inferredParamTypes[i] ?? null;
                // Unconstrained standalone parameters default to TEXT (OID 25) in ParameterDescription
                paramOids.push(inferred ? resolveFieldDescriptor(inferred).typeOid : 25);
            }
        }

        const resultFields = resultColumns === null
            ? null
            : resultColumns.map(col => ({
                name: col.name,
                tableOid: col.tableOid ?? 0,
                columnAttrNum: col.columnAttrNum ?? 0,
                ...resolveFieldDescriptor(col.dataType)
            }));

        return {
            isEmpty: false,
            paramOids,
            inferredParamTypes,
            resultFields
        };
    }

    /**
     * Executes a raw SQL query string through the relational database engine.
     * Supports optional native Extended Query parameters via `options.params`.
     * @param {string} query
     * @param {object} session
     * @param {function} callback - callback(error, result)
     * @param {{ params?: Array<*>|null, paramOids?: number[] }} [options={}]
     */
    static async execute(query, session, callback, options = {}) {
        try {
            ensureSessionDefaults(session);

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

            if (!ast) {
                return callback(null, []);
            }

            const params = options?.params ?? null;
            const paramOids = Array.isArray(options?.paramOids) ? options.paramOids : [];
            const paramTypes = paramOids.map(oid => oidToInternalType(oid));

            let result = await executeSql(ast, session, params, paramTypes);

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
                    'SAVEPOINT_STATEMENT': 'SAVEPOINT',
                    'RELEASE_SAVEPOINT_STATEMENT': 'RELEASE',
                    'ROLLBACK_TO_SAVEPOINT_STATEMENT': 'ROLLBACK',
                    'CREATE_DATABASE_STATEMENT': 'CREATE DATABASE',
                    'DROP_DATABASE_STATEMENT': 'DROP DATABASE',
                    'USE_DATABASE_STATEMENT': 'USE',
                    'CREATE_SCHEMA_STATEMENT': 'CREATE SCHEMA',
                    'DROP_SCHEMA_STATEMENT': 'DROP SCHEMA',
                    'SET_STATEMENT': 'SET',
                    'CREATE_TABLE_EXPRESSION': 'CREATE TABLE',
                    'DROP_TABLE_EXPRESSION': 'DROP TABLE',
                    'CREATE_VIEW_STATEMENT': 'CREATE VIEW',
                    'DROP_VIEW_STATEMENT': 'DROP VIEW',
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
            e.code = classifySqlState(e);
            if (isPgWireDebugEnabled() || e.code === 'XX000') {
                console.error('Error executing query via pgwire:', e);
            }
            // Parse/introspection errors before executeSql must still abort an active transaction
            if (session && session.transaction) {
                markTransactionAborted(session.transaction);
            }
            callback(e, null);
        }
    }
}
