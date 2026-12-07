import { SystemTables } from '../../catalog/SystemTables.js';
import { computeAttTypmod } from '../../catalog/ColumnDescriptor.js';
import { getPgTypeMeta, getColumnDefaultDisplay } from '../../catalog/VirtualSystemTables.js';
import { resolveFieldDescriptor } from './PgTypeOids.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { getCurrentUser, hasDatabasePrivilege } from '../../execution-engine/AccessControl.js';

const CURRENT_SCHEMA_RE = /^\s*SELECT\s+current_schema\s*\(\s*\)(?:\s+(?:AS\s+)?[a-z_][a-z0-9_$]*)?\s*;?\s*$/i;

const JDBC_FK_RULE_CODES = Object.freeze({
    'CASCADE': 0,
    'RESTRICT': 1,
    'SET NULL': 2,
    'NO ACTION': 3,
    'SET DEFAULT': 4
});

const PGJDBC_GET_TABLES_SCHEMA = Object.freeze({
    columnNames: [
        'table_cat', 'table_schem', 'table_name', 'table_type', 'remarks',
        'type_cat', 'type_schem', 'type_name', 'self_referencing_col_name', 'ref_generation'
    ],
    columnTypes: [
        'TEXT', 'TEXT', 'TEXT', 'TEXT', 'TEXT',
        'TEXT', 'TEXT', 'TEXT', 'TEXT', 'TEXT'
    ]
});

const PGJDBC_GET_COLUMNS_SCHEMA = Object.freeze({
    columnNames: [
        'nspname', 'relname', 'attname', 'atttypid', 'attnotnull',
        'atttypmod', 'attlen', 'typtypmod', 'attnum', 'attidentity',
        'attgenerated', 'adsrc', 'description', 'typbasetype', 'typtype'
    ],
    columnTypes: [
        'TEXT', 'TEXT', 'TEXT', 'INTEGER', 'BOOLEAN',
        'INTEGER', 'INTEGER', 'INTEGER', 'INTEGER', 'TEXT',
        'TEXT', 'TEXT', 'TEXT', 'INTEGER', 'TEXT'
    ]
});

const PGJDBC_GET_PRIMARY_KEYS_SCHEMA = Object.freeze({
    columnNames: ['table_cat', 'table_schem', 'table_name', 'column_name', 'key_seq', 'pk_name'],
    columnTypes: ['TEXT', 'TEXT', 'TEXT', 'TEXT', 'SMALLINT', 'TEXT']
});

const PGJDBC_GET_INDEX_INFO_SCHEMA = Object.freeze({
    columnNames: [
        'table_cat', 'table_schem', 'table_name', 'non_unique', 'index_qualifier',
        'index_name', 'type', 'ordinal_position', 'column_name', 'asc_or_desc',
        'cardinality', 'pages', 'filter_condition'
    ],
    columnTypes: [
        'TEXT', 'TEXT', 'TEXT', 'BOOLEAN', 'TEXT',
        'TEXT', 'SMALLINT', 'SMALLINT', 'TEXT', 'TEXT',
        'INTEGER', 'INTEGER', 'TEXT'
    ]
});

const PGJDBC_GET_FK_SCHEMA = Object.freeze({
    columnNames: [
        'pktable_cat', 'pktable_schem', 'pktable_name', 'pkcolumn_name',
        'fktable_cat', 'fktable_schem', 'fktable_name', 'fkcolumn_name',
        'key_seq', 'update_rule', 'delete_rule', 'fk_name', 'pk_name', 'deferrability'
    ],
    columnTypes: [
        'TEXT', 'TEXT', 'TEXT', 'TEXT',
        'TEXT', 'TEXT', 'TEXT', 'TEXT',
        'SMALLINT', 'SMALLINT', 'SMALLINT', 'TEXT', 'TEXT', 'SMALLINT'
    ]
});

/**
 * Formats a SystemTables-style result into the PgWire QueryProxy result shape.
 * @param {{ rows: Array<Array>, columnNames: string[], columnTypes: string[] }} result
 * @param {string|null} [command=null] - Optional command tag override
 * @returns {{ status: string, rows: Array<Array>, column_names: string[], column_types: string[], command: string }}
 */
function formatQueryResult(result, command = null) {
    return {
        status: 'ok',
        rows: result.rows,
        column_names: result.columnNames,
        column_types: result.columnTypes,
        command: command || `SELECT ${result.rows.length}`
    };
}

/**
 * Builds PgWire RowDescription field descriptors from column name and type arrays.
 * @param {string[]} columnNames
 * @param {string[]} columnTypes
 * @returns {Array<Object>}
 */
function buildResultFields(columnNames, columnTypes) {
    return columnNames.map((name, i) => ({
        name,
        tableOid: 0,
        columnAttrNum: 0,
        ...resolveFieldDescriptor(columnTypes[i])
    }));
}

/**
 * Counts the highest `$N` parameter placeholder referenced outside single-quoted literals.
 * @param {string} sql
 * @returns {number}
 */
function countSqlParams(sql) {
    let maxParam = 0;
    let inString = false;
    for (let i = 0; i < sql.length; i++) {
        const ch = sql[i];
        if (inString) {
            if (ch === "'") {
                if (sql[i + 1] === "'") {
                    i++;
                } else {
                    inString = false;
                }
            } else if (ch === '\\' && i + 1 < sql.length) {
                i++;
            }
            continue;
        }
        if (ch === "'") {
            inString = true;
            continue;
        }
        if (ch === '$' && i + 1 < sql.length && sql[i + 1] >= '1' && sql[i + 1] <= '9') {
            let j = i + 1;
            while (j < sql.length && sql[j] >= '0' && sql[j] <= '9') j++;
            const num = Number(sql.slice(i + 1, j));
            if (num > maxParam) maxParam = num;
            i = j - 1;
        }
    }
    return maxParam;
}

/**
 * Decodes a SQL string literal (`'...'` or `E'...'`) or `$N` bind parameter value.
 * @param {string|undefined} token - Captured SQL literal or `$N` token
 * @param {Array<*>|null} params - Extended Query bound parameter values
 * @returns {string|null}
 */
function resolveSqlTokenValue(token, params) {
    if (!token) return null;
    if (token.startsWith('$')) {
        const idx = Number(token.slice(1)) - 1;
        if (!Array.isArray(params) || idx < 0 || idx >= params.length) {
            return null;
        }
        const entry = params[idx];
        const raw = (entry !== null && typeof entry === 'object' && Object.hasOwn(entry, 'value'))
            ? entry.value
            : entry;
        return raw === null || raw === undefined ? null : String(raw);
    }
    const isEscape = token[0] === 'E' || token[0] === 'e';
    const inner = token.slice(isEscape ? 2 : 1, -1);
    if (isEscape) {
        return inner.replace(/''/g, "'").replace(/\\(.)/g, '$1');
    }
    return inner.replace(/''/g, "'");
}

/**
 * Extracts a single literal or `$N` parameter value from a SQL predicate matching `regex`.
 * Expects capture group 1 to hold the quoted literal or `$N` placeholder.
 * @param {string} sql
 * @param {RegExp} regex
 * @param {Array<*>|null} params
 * @returns {string|null}
 */
function extractPredicateValue(sql, regex, params) {
    const match = sql.match(regex);
    if (!match) return null;
    return resolveSqlTokenValue(match[1], params);
}

/**
 * Evaluates a PostgreSQL `LIKE` pattern (`%`, `_`, backslash escape) against `value`.
 * @param {string} value
 * @param {string|null} pattern
 * @returns {boolean}
 */
function sqlLikeMatch(value, pattern) {
    if (pattern === null || pattern === undefined) return true;
    let regexStr = '^';
    for (let i = 0; i < pattern.length; i++) {
        const ch = pattern[i];
        if (ch === '\\' && i + 1 < pattern.length) {
            const next = pattern[++i];
            regexStr += next.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        } else if (ch === '%') {
            regexStr += '.*';
        } else if (ch === '_') {
            regexStr += '.';
        } else {
            regexStr += ch.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        }
    }
    regexStr += '$';
    return new RegExp(regexStr, 's').test(value);
}

/**
 * Compares two strings lexicographically by UTF-16 code units (matching PostgreSQL C locale).
 * @param {string} a
 * @param {string} b
 * @returns {number}
 */
function cmpStr(a, b) {
    const sa = a ?? '';
    const sb = b ?? '';
    return sa < sb ? -1 : (sa > sb ? 1 : 0);
}

/**
 * Classifies a PgJDBC `DatabaseMetaData` or `current_schema()` introspection query.
 * Returns a kind identifier string, or null if the query should flow through the SQL engine.
 * @param {string} query - Trimmed SQL query
 * @returns {string|null}
 */
function classifyIntrospectionQuery(query) {
    if (CURRENT_SCHEMA_RE.test(query)) {
        return 'CURRENT_SCHEMA';
    }
    if (/SELECT\s+NULL\s+AS\s+TABLE_CAT\b/i.test(query)
        && /\bpg_catalog\.pg_namespace\b/i.test(query)
        && /\bpg_catalog\.pg_class\b/i.test(query)
        && /\bAS\s+TABLE_TYPE\b/i.test(query)) {
        return 'PGJDBC_GET_TABLES';
    }
    if (/\bpg_catalog\.pg_attribute\b/i.test(query)
        && /\bpg_catalog\.pg_type\b/i.test(query)
        && /\bpg_catalog\.pg_attrdef\b/i.test(query)
        && /\bAS\s+adsrc\b/i.test(query)) {
        return 'PGJDBC_GET_COLUMNS';
    }
    if (/\bresult\.TABLE_CAT\b/i.test(query)
        && /\bresult\.KEY_SEQ\b/i.test(query)
        && /\bresult\.PK_NAME\b/i.test(query)
        && /\bindisprimary\b/i.test(query)) {
        return 'PGJDBC_GET_PRIMARY_KEYS';
    }
    if (/\btmp\.NON_UNIQUE\b/i.test(query)
        && /\btmp\.INDEX_NAME\b/i.test(query)
        && /\btmp\.ORDINAL_POSITION\b/i.test(query)
        && /\bpg_get_indexdef\b/i.test(query)) {
        return 'PGJDBC_GET_INDEX_INFO';
    }
    if (/\bAS\s+PKTABLE_CAT\b/i.test(query)
        && /\bAS\s+FKTABLE_CAT\b/i.test(query)
        && /\bpg_catalog\.pg_constraint\b/i.test(query)
        && /\bAS\s+DEFERRABILITY\b/i.test(query)) {
        return 'PGJDBC_GET_FK';
    }
    return null;
}

/**
 * Resolves the primary key column names for a TableDescriptor.
 * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} table
 * @returns {string[]}
 */
function getTablePkColumns(table) {
    if (!table) return [];
    if (typeof table.getPrimaryKeyColumns === 'function') {
        return table.getPrimaryKeyColumns();
    }
    return table.primaryKey ? [table.primaryKey] : [];
}

/**
 * Resolves the primary key constraint / synthetic index name for a TableDescriptor.
 * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} table
 * @returns {string}
 */
function getPkIndexName(table) {
    return table.primaryKeyConstraintName || `${table.name}_pkey`;
}

/**
 * Lists all SchemaDescriptors from a catalog or catalogReader.
 * @param {Object} catalog
 * @returns {Array<import('../../catalog/SchemaDescriptor.js').SchemaDescriptor>}
 */
function getAllSchemas(catalog) {
    if (catalog.schemas instanceof Map) {
        return Array.from(catalog.schemas.values());
    }
    const names = typeof catalog.listSchemas === 'function' ? catalog.listSchemas(true) : [];
    const out = [];
    for (const name of names) {
        const desc = catalog.getSchema(name);
        if (desc) out.push(desc);
    }
    return out;
}

/**
 * Parses the requested JDBC table types from PgJDBC's `AND (false OR ...)` filter clause.
 * Returns null when no type filter is present (meaning all relation types are allowed).
 * @param {string} sql
 * @returns {Set<string>|null}
 */
function parseRequestedTableTypes(sql) {
    const match = sql.match(/\bAND\s*\(\s*false\b([\s\S]*?)\)\s*(?:ORDER\s+BY|$)/i);
    if (!match) return null;
    const body = match[1];
    const allowed = new Set();
    if (/c\.relkind\s*=\s*'r'[^)]*n\.nspname\s*!~\s*'\^pg_'/i.test(body)) {
        allowed.add('TABLE');
    }
    if (/c\.relkind\s*=\s*'r'[^)]*n\.nspname\s*=\s*'pg_catalog'/i.test(body)) {
        allowed.add('SYSTEM TABLE');
    }
    if (/c\.relkind\s*=\s*'i'[^)]*n\.nspname\s*!~\s*'\^pg_'/i.test(body)) {
        allowed.add('INDEX');
    }
    if (/c\.relkind\s*=\s*'i'[^)]*n\.nspname\s*=\s*'pg_catalog'/i.test(body)) {
        allowed.add('SYSTEM INDEX');
    }
    if (/c\.relkind\s*=\s*'v'[^)]*n\.nspname\s*!~\s*'\^pg_'/i.test(body)) {
        allowed.add('VIEW');
    }
    if (/c\.relkind\s*=\s*'v'[^)]*n\.nspname\s*=\s*'pg_catalog'/i.test(body)) {
        allowed.add('SYSTEM VIEW');
    }
    return allowed;
}

const SQL_VAL_PATTERN = `(E?'(?:''|\\\\.|[^'])*'|\\$\\d+)`;

/**
 * Handles psql-style backslash introspection commands (\c, \dn, \dt, \d),
 * `SELECT current_schema()`, and PgJDBC `DatabaseMetaData` queries that use
 * PostgreSQL-specific catalog functions (`_pg_expandarray`, `pg_get_indexdef`,
 * `pg_get_expr`, `generate_series`, `::regclass`) for PgWire.
 * Standard SQL queries against `pg_catalog` and `information_schema` flow through
 * the core Parser -> Binder -> Planner -> PlanExecutor (PhysicalVirtualScan).
 */
export class IntrospectionHandler {
    /**
     * Returns true if `query` is handled by `IntrospectionHandler`.
     * @param {string} query - Trimmed SQL or backslash command
     * @returns {boolean}
     */
    static matches(query) {
        if (!query) return false;
        if (query.startsWith('\\')) return true;
        return classifyIntrospectionQuery(query) !== null;
    }

    /**
     * Describes an introspection query for PgWire Parse / Describe ('S'/'P') without executing it.
     * Returns null if the query should be parsed and described by the core SQL engine.
     * @param {string} query - Trimmed SQL or backslash command
     * @param {number[]} [clientParamOids=[]] - Client-supplied parameter OIDs from Parse
     * @returns {{ isEmpty: boolean, paramOids: number[], inferredParamTypes: (string|null)[], resultFields: Array<Object> }|null}
     */
    static describe(query, clientParamOids = []) {
        if (!query) return null;

        if (query.startsWith('\\')) {
            const fields = this._describeBackslashCommand(query);
            if (!fields) return null;
            return {
                isEmpty: false,
                paramOids: [],
                inferredParamTypes: [],
                resultFields: fields
            };
        }

        const kind = classifyIntrospectionQuery(query);
        if (!kind) return null;

        let schema;
        switch (kind) {
            case 'CURRENT_SCHEMA':
                schema = { columnNames: ['current_schema'], columnTypes: ['TEXT'] };
                break;
            case 'PGJDBC_GET_TABLES':
                schema = PGJDBC_GET_TABLES_SCHEMA;
                break;
            case 'PGJDBC_GET_COLUMNS':
                schema = PGJDBC_GET_COLUMNS_SCHEMA;
                break;
            case 'PGJDBC_GET_PRIMARY_KEYS':
                schema = PGJDBC_GET_PRIMARY_KEYS_SCHEMA;
                break;
            case 'PGJDBC_GET_INDEX_INFO':
                schema = PGJDBC_GET_INDEX_INFO_SCHEMA;
                break;
            case 'PGJDBC_GET_FK':
                schema = PGJDBC_GET_FK_SCHEMA;
                break;
            default:
                return null;
        }

        const paramCount = Math.max(clientParamOids.length, countSqlParams(query));
        const paramOids = [];
        const inferredParamTypes = [];
        for (let i = 0; i < paramCount; i++) {
            const oid = clientParamOids[i] ?? 0;
            paramOids.push(oid !== 0 ? oid : 25);
            inferredParamTypes.push('TEXT');
        }

        return {
            isEmpty: false,
            paramOids,
            inferredParamTypes,
            resultFields: buildResultFields(schema.columnNames, schema.columnTypes)
        };
    }

    /**
     * Attempts to handle a psql backslash command or PgJDBC introspection query.
     * Returns a formatted result object if handled, or null if the query should
     * proceed through the normal SQL parser and execution engine.
     * @param {string} query - Trimmed SQL or backslash command
     * @param {{ searchPath?: string[] }|null} session - Connection session state
     * @param {Object} catalog - Database catalog or catalog reader
     * @param {Array<*>|null} [params=null] - Extended Query bound parameter values
     * @param {Object|null} [databaseManager=null] - Cluster database manager for RBAC checks
     * @returns {Object|null} Formatted result object or null
     */
    static handle(query, session, catalog, params = null, databaseManager = null) {
        if (!query) return null;
        const searchPath = session?.searchPath || ['public'];
        if (query.startsWith('\\')) {
            const activeRole = getCurrentUser(session);
            const dbManager = databaseManager || session?.databaseManager ||
                (typeof catalog?.getDatabaseMeta === 'function' && typeof catalog?.getRole === 'function' ? catalog : null);
            return this._handleBackslashCommand(query, session, searchPath, catalog, activeRole, dbManager);
        }

        const kind = classifyIntrospectionQuery(query);
        if (!kind) return null;

        switch (kind) {
            case 'CURRENT_SCHEMA':
                return this._handleCurrentSchema(searchPath, catalog);
            case 'PGJDBC_GET_TABLES':
                return this._handleGetTables(query, catalog, params);
            case 'PGJDBC_GET_COLUMNS':
                return this._handleGetColumns(query, catalog, params);
            case 'PGJDBC_GET_PRIMARY_KEYS':
                return this._handleGetPrimaryKeys(query, searchPath, catalog, params);
            case 'PGJDBC_GET_INDEX_INFO':
                return this._handleGetIndexInfo(query, searchPath, catalog, params);
            case 'PGJDBC_GET_FK':
                return this._handleGetForeignKeys(query, catalog, params);
            default:
                return null;
        }
    }

    /**
     * Evaluates `SELECT current_schema()` returning the first existing schema in `search_path`.
     * @param {string[]} searchPath
     * @param {Object} catalog
     * @returns {Object}
     */
    static _handleCurrentSchema(searchPath, catalog) {
        let current = null;
        for (const s of searchPath) {
            if (catalog.getSchema(s)) {
                current = s;
                break;
            }
        }
        if (current === null && searchPath.length > 0) {
            current = searchPath[0];
        }
        return formatQueryResult({
            rows: [[current]],
            columnNames: ['current_schema'],
            columnTypes: ['TEXT']
        });
    }

    /**
     * Executes PgJDBC's `DatabaseMetaData.getTables` query against live catalog state.
     * @param {string} sql
     * @param {Object} catalog
     * @param {Array<*>|null} params
     * @returns {Object}
     */
    static _handleGetTables(sql, catalog, params) {
        // Scope predicate extraction to the WHERE clause so `n.nspname = 'information_schema'`
        // inside the SELECT CASE expression is never mistaken for a schema filter.
        const whereIdx = sql.search(/\bWHERE\b/i);
        const whereSql = whereIdx >= 0 ? sql.slice(whereIdx) : sql;
        const schemaPattern = extractPredicateValue(
            whereSql,
            new RegExp(`\\bAND\\s+n\\.nspname\\s+(?:LIKE|=)\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const tablePattern = extractPredicateValue(
            whereSql,
            new RegExp(`\\bAND\\s+c\\.relname\\s+(?:LIKE|=)\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const allowedTypes = parseRequestedTableTypes(whereSql);

        const rows = [];
        for (const schema of getAllSchemas(catalog)) {
            if (!sqlLikeMatch(schema.name, schemaPattern)) continue;
            const isSystem = schema.name === 'pg_catalog' || schema.name === 'information_schema';
            const tableType = isSystem ? 'SYSTEM TABLE' : 'TABLE';
            const indexType = isSystem ? 'SYSTEM INDEX' : 'INDEX';

            const viewType = isSystem ? 'SYSTEM VIEW' : 'VIEW';

            if (!allowedTypes || allowedTypes.has(tableType)) {
                for (const table of schema.tables.values()) {
                    if (!sqlLikeMatch(table.name, tablePattern)) continue;
                    rows.push([null, schema.name, table.name, tableType, null, '', '', '', '', '']);
                }
            }

            if (schema.views && (!allowedTypes || allowedTypes.has(viewType))) {
                for (const view of schema.views.values()) {
                    if (!sqlLikeMatch(view.name, tablePattern)) continue;
                    rows.push([null, schema.name, view.name, viewType, null, '', '', '', '', '']);
                }
            }

            if (!allowedTypes || allowedTypes.has(indexType)) {
                for (const table of schema.tables.values()) {
                    for (const idx of table.indexes.values()) {
                        if (!sqlLikeMatch(idx.name, tablePattern)) continue;
                        rows.push([null, schema.name, idx.name, indexType, null, '', '', '', '', '']);
                    }
                    if (!table.isVirtual) {
                        const pkCols = getTablePkColumns(table);
                        if (pkCols.length > 0) {
                            const pkName = getPkIndexName(table);
                            if (!table.indexes.has(pkName) && sqlLikeMatch(pkName, tablePattern)) {
                                rows.push([null, schema.name, pkName, indexType, null, '', '', '', '', '']);
                            }
                        }
                    }
                }
            }
        }

        rows.sort((a, b) => cmpStr(a[3], b[3]) || cmpStr(a[1], b[1]) || cmpStr(a[2], b[2]));
        return formatQueryResult({ rows, ...PGJDBC_GET_TABLES_SCHEMA });
    }

    /**
     * Executes PgJDBC's `DatabaseMetaData.getColumns` query against live catalog state.
     * @param {string} sql
     * @param {Object} catalog
     * @param {Array<*>|null} params
     * @returns {Object}
     */
    static _handleGetColumns(sql, catalog, params) {
        const schemaPattern = extractPredicateValue(
            sql,
            new RegExp(`\\bn\\.nspname\\s+(?:LIKE|=)\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const tablePattern = extractPredicateValue(
            sql,
            new RegExp(`\\bc\\.relname\\s+(?:LIKE|=)\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const colPattern = extractPredicateValue(
            sql,
            new RegExp(`\\bWHERE\\s+true\\s+AND\\s+(?:a\\.)?attname\\s+(?:LIKE|=)\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );

        const rows = [];
        for (const schema of getAllSchemas(catalog)) {
            if (!sqlLikeMatch(schema.name, schemaPattern)) continue;
            const relations = [
                ...schema.tables.values(),
                ...(schema.views ? schema.views.values() : [])
            ];
            for (const table of relations) {
                if (!sqlLikeMatch(table.name, tablePattern)) continue;
                for (let i = 0; i < table.columns.length; i++) {
                    const col = table.columns[i];
                    if (!sqlLikeMatch(col.name, colPattern)) continue;
                    const meta = getPgTypeMeta(col.dataType);
                    const atttypmod = computeAttTypmod(col);
                    const adsrc = getColumnDefaultDisplay(col, schema.name, table.name);
                    rows.push([
                        schema.name,
                        table.name,
                        col.name,
                        meta.oid,
                        // PgJDBC reads boolean catalog flags in PostgreSQL text wire format ('t'/'f')
                        (col.notNull || col.primaryKey) ? 't' : 'f',
                        atttypmod,
                        meta.typlen,
                        -1,
                        i + 1,
                        null,
                        null,
                        adsrc,
                        null,
                        0,
                        'b'
                    ]);
                }
            }
        }

        rows.sort((a, b) => cmpStr(a[0], b[0]) || cmpStr(a[1], b[1]) || (a[8] - b[8]));
        return formatQueryResult({ rows, ...PGJDBC_GET_COLUMNS_SCHEMA });
    }

    /**
     * Executes PgJDBC's `DatabaseMetaData.getPrimaryKeys` query against live catalog state.
     * @param {string} sql
     * @param {string[]} searchPath
     * @param {Object} catalog
     * @param {Array<*>|null} params
     * @returns {Object}
     */
    static _handleGetPrimaryKeys(sql, searchPath, catalog, params) {
        const schemaFilter = extractPredicateValue(
            sql,
            new RegExp(`\\bn\\.nspname\\s*=\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const tableFilter = extractPredicateValue(
            sql,
            new RegExp(`\\bct\\.relname\\s*=\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const visibleOnly = schemaFilter === null && /\bpg_table_is_visible\b/i.test(sql);
        const visibleSet = visibleOnly ? new Set(searchPath) : null;

        const rows = [];
        for (const schema of getAllSchemas(catalog)) {
            if (schemaFilter !== null && schema.name !== schemaFilter) continue;
            if (visibleSet && !visibleSet.has(schema.name)) continue;
            for (const table of schema.tables.values()) {
                if (table.isVirtual) continue;
                if (tableFilter !== null && table.name !== tableFilter) continue;
                const pkCols = getTablePkColumns(table);
                if (pkCols.length === 0) continue;
                const pkName = getPkIndexName(table);
                for (let i = 0; i < pkCols.length; i++) {
                    rows.push([null, schema.name, table.name, pkCols[i], i + 1, pkName]);
                }
            }
        }

        rows.sort((a, b) => cmpStr(a[2], b[2]) || cmpStr(a[5], b[5]) || (a[4] - b[4]));
        return formatQueryResult({ rows, ...PGJDBC_GET_PRIMARY_KEYS_SCHEMA });
    }

    /**
     * Executes PgJDBC's `DatabaseMetaData.getIndexInfo` query against live catalog state.
     * @param {string} sql
     * @param {string[]} searchPath
     * @param {Object} catalog
     * @param {Array<*>|null} params
     * @returns {Object}
     */
    static _handleGetIndexInfo(sql, searchPath, catalog, params) {
        const schemaFilter = extractPredicateValue(
            sql,
            new RegExp(`\\bn\\.nspname\\s*=\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const tableFilter = extractPredicateValue(
            sql,
            new RegExp(`\\bct\\.relname\\s*=\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const uniqueOnly = /\bAND\s+i\.indisunique\b/i.test(sql);
        const visibleOnly = schemaFilter === null && /\bpg_table_is_visible\b/i.test(sql);
        const visibleSet = visibleOnly ? new Set(searchPath) : null;

        const rows = [];
        for (const schema of getAllSchemas(catalog)) {
            if (schemaFilter !== null && schema.name !== schemaFilter) continue;
            if (visibleSet && !visibleSet.has(schema.name)) continue;
            for (const table of schema.tables.values()) {
                if (table.isVirtual) continue;
                if (tableFilter !== null && table.name !== tableFilter) continue;
                const cardinality = typeof catalog.getRowCount === 'function'
                    ? catalog.getRowCount(`${schema.name}.${table.name}`)
                    : 0;

                const pkCols = getTablePkColumns(table);
                const pkName = getPkIndexName(table);
                if (pkCols.length > 0 && !table.indexes.has(pkName)) {
                    for (let i = 0; i < pkCols.length; i++) {
                        rows.push([
                            null, schema.name, table.name, 'f', null,
                            pkName, 3, i + 1, pkCols[i], 'A', cardinality, 0, null
                        ]);
                    }
                }

                for (const idx of table.indexes.values()) {
                    if (uniqueOnly && !idx.unique) continue;
                    const nonUnique = !idx.unique ? 't' : 'f';
                    for (let i = 0; i < idx.columns.length; i++) {
                        const ascOrDesc = idx.columnOptions?.[i]?.direction === 'DESC' ? 'D' : 'A';
                        rows.push([
                            null, schema.name, table.name, nonUnique, null,
                            idx.name, 3, i + 1, idx.columns[i], ascOrDesc, cardinality, 0, null
                        ]);
                    }
                }
            }
        }

        rows.sort((a, b) =>
            ((a[3] === 't' ? 1 : 0) - (b[3] === 't' ? 1 : 0)) ||
            (a[6] - b[6]) ||
            cmpStr(a[5], b[5]) ||
            (a[7] - b[7])
        );
        return formatQueryResult({ rows, ...PGJDBC_GET_INDEX_INFO_SCHEMA });
    }

    /**
     * Executes PgJDBC's `getImportedKeys`, `getExportedKeys`, and `getCrossReference`
     * query against live catalog foreign-key metadata.
     * @param {string} sql
     * @param {Object} catalog
     * @param {Array<*>|null} params
     * @returns {Object}
     */
    static _handleGetForeignKeys(sql, catalog, params) {
        const pkSchemaFilter = extractPredicateValue(
            sql,
            new RegExp(`\\bpkn\\.nspname\\s*=\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const pkTableFilter = extractPredicateValue(
            sql,
            new RegExp(`\\bpkc\\.relname\\s*=\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const fkSchemaFilter = extractPredicateValue(
            sql,
            new RegExp(`\\bfkn\\.nspname\\s*=\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );
        const fkTableFilter = extractPredicateValue(
            sql,
            new RegExp(`\\bfkc\\.relname\\s*=\\s*${SQL_VAL_PATTERN}`, 'i'),
            params
        );

        const rows = [];
        for (const schema of getAllSchemas(catalog)) {
            if (fkSchemaFilter !== null && schema.name !== fkSchemaFilter) continue;
            for (const table of schema.tables.values()) {
                if (table.isVirtual) continue;
                if (fkTableFilter !== null && table.name !== fkTableFilter) continue;

                for (const fk of table.foreignKeys || []) {
                    const refSchema = fk.refSchema ?? schema.name;
                    if (pkSchemaFilter !== null && refSchema !== pkSchemaFilter) continue;
                    if (pkTableFilter !== null && fk.refTable !== pkTableFilter) continue;

                    const refTable = catalog.resolveTable(refSchema, fk.refTable);
                    const pkName = refTable ? getPkIndexName(refTable) : `${fk.refTable}_pkey`;
                    const updateRule = JDBC_FK_RULE_CODES[String(fk.onUpdate || 'NO ACTION').toUpperCase()] ?? 3;
                    const deleteRule = JDBC_FK_RULE_CODES[String(fk.onDelete || 'NO ACTION').toUpperCase()] ?? 3;

                    for (let i = 0; i < fk.columns.length; i++) {
                        rows.push([
                            null,
                            refSchema,
                            fk.refTable,
                            fk.refColumns[i],
                            null,
                            schema.name,
                            table.name,
                            fk.columns[i],
                            i + 1,
                            updateRule,
                            deleteRule,
                            fk.name,
                            pkName,
                            7
                        ]);
                    }
                }
            }
        }

        const orderByPk = /ORDER\s+BY\s+pkn\.nspname/i.test(sql);
        rows.sort((a, b) => {
            if (orderByPk) {
                return cmpStr(a[1], b[1]) || cmpStr(a[2], b[2]) || cmpStr(a[11], b[11]) || (a[8] - b[8]);
            }
            return cmpStr(a[5], b[5]) || cmpStr(a[6], b[6]) || cmpStr(a[11], b[11]) || (a[8] - b[8]);
        });
        return formatQueryResult({ rows, ...PGJDBC_GET_FK_SCHEMA });
    }

    /**
     * Builds RowDescription field descriptors for psql backslash commands without side effects.
     * @param {string} query - Trimmed backslash command
     * @returns {Array<Object>|null}
     */
    static _describeBackslashCommand(query) {
        const trimmed = query.replace(/;+\s*$/, '').trim();
        const makeTextFields = (names) => buildResultFields(names, names.map(() => 'TEXT'));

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

    /**
     * Handles psql backslash commands: \c, \connect, \dn, \dt, \dt schema.*, \dt *.*, \d table.
     * @param {string} query
     * @param {Object|null} session
     * @param {string[]} searchPath
     * @param {Object} catalog
     * @param {string} [activeRole='postgres']
     * @param {Object|null} [databaseManager=null]
     * @returns {Object|null}
     */
    static _handleBackslashCommand(query, session, searchPath, catalog, activeRole = 'postgres', databaseManager = null) {
        const trimmed = query.replace(/;+\s*$/, '').trim();

        // \c[onnect] <database> — switch active database
        const cMatch = trimmed.match(/^\\c(?:onnect)?(?:\s+(\S+))?\s*$/i);
        if (cMatch) {
            const targetDb = cMatch[1];
            if (!targetDb) {
                throw new ValidationError('Database name is required for \\c');
            }
            if (session?.transaction) {
                const err = new ValidationError('Cannot switch database inside a transaction');
                err.sqlState = '25001';
                throw err;
            }
            if (catalog.hasDatabase && !catalog.hasDatabase(targetDb)) {
                const err = new ValidationError(`Database ${targetDb} doesn't exist`);
                err.sqlState = '3D000';
                throw err;
            }
            if (databaseManager && !hasDatabasePrivilege(databaseManager, targetDb, activeRole, 'CONNECT')) {
                throw new ValidationError(`permission denied for database "${targetDb}"`, '42501');
            }
            if (session) {
                session.currentDatabase = targetDb;
                if (session.gucs) {
                    session.gucs.reset('search_path');
                }
                session.searchPath = ['public'];
            }
            return formatQueryResult({
                rows: [[targetDb]],
                columnNames: ['current_database'],
                columnTypes: ['TEXT']
            });
        }

        // \dn[+] — list schemas
        if (/^\\dn\+?\s*$/i.test(trimmed)) {
            return formatQueryResult(SystemTables.getSchemasList(catalog));
        }

        // \dt [pattern] — list tables
        const dtMatch = trimmed.match(/^\\dt\+?(?:\s+(\S+))?\s*$/i);
        if (dtMatch) {
            const pattern = dtMatch[1];
            if (!pattern) {
                const rows = [];
                for (const schemaName of searchPath) {
                    if (!catalog.getSchema(schemaName)) continue;
                    for (const tableName of catalog.listTables(schemaName).sort()) {
                        rows.push([schemaName, tableName]);
                    }
                }
                return formatQueryResult({
                    rows,
                    columnNames: ['schema_name', 'table_name'],
                    columnTypes: ['TEXT', 'TEXT']
                });
            }

            if (pattern === '*.*') {
                return formatQueryResult(SystemTables.getTablesList(catalog));
            }

            if (pattern.endsWith('.*')) {
                const targetSchema = pattern.slice(0, -2);
                if (!catalog.getSchema(targetSchema)) {
                    const err = new ValidationError(`Schema '${targetSchema}' does not exist`);
                    err.sqlState = '3F000';
                    throw err;
                }
                const rows = catalog.listTables(targetSchema).sort().map(t => [targetSchema, t]);
                return formatQueryResult({
                    rows,
                    columnNames: ['schema_name', 'table_name'],
                    columnTypes: ['TEXT', 'TEXT']
                });
            }

            const parts = pattern.split('.');
            const targetSchema = parts.length === 2 ? parts[0] : searchPath[0] || 'public';
            const targetTable = parts.length === 2 ? parts[1] : parts[0];
            const desc = catalog.resolveTable(targetSchema, targetTable);
            const rows = desc ? [[targetSchema, targetTable]] : [];
            return formatQueryResult({
                rows,
                columnNames: ['schema_name', 'table_name'],
                columnTypes: ['TEXT', 'TEXT']
            });
        }

        // \d[+] [schema.]table — describe table
        const dMatch = trimmed.match(/^\\d\+?\s+(\S+)\s*$/i);
        if (dMatch) {
            const target = dMatch[1];
            let schemaName = null;
            let tableName = target;
            if (target.includes('.')) {
                const parts = target.split('.');
                schemaName = parts[0];
                tableName = parts[1];
            } else {
                for (const s of searchPath) {
                    if (catalog.resolveTable(s, tableName)) {
                        schemaName = s;
                        break;
                    }
                }
                if (!schemaName) schemaName = searchPath[0] || 'public';
            }

            const desc = SystemTables.describeTable(catalog, tableName, schemaName);
            if (!desc) {
                const err = new ValidationError(`Table ${target} doesn't exist`);
                err.sqlState = '42P01';
                throw err;
            }

            const qualifiedRows = desc.rows.map(row => [schemaName, tableName, ...row]);
            return formatQueryResult({
                rows: qualifiedRows,
                columnNames: ['schema_name', 'table_name', ...desc.columnNames],
                columnTypes: ['TEXT', 'TEXT', ...desc.columnTypes]
            });
        }

        return null;
    }
}
