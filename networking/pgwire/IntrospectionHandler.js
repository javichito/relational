import { SystemTables } from '../../catalog/SystemTables.js';
import { computeSchemaOid, computeTableOid } from '../../catalog/oid.js';
import { resolveFieldDescriptor } from './PgTypeOids.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';

/**
 * Formats a SystemTables-style result into the PgWire QueryProxy result shape.
 * @param {{ rows: Array<Array>, columnNames: string[], columnTypes: string[] }} result
 * @param {string} [command] - Optional command tag override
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
 * Replaces SQL string literals and comments with spaces so regex-based
 * introspection checks only inspect top-level SQL tokens.
 * @param {string} sql - Raw SQL string
 * @returns {string} Masked SQL string
 */
function maskSqlLiteralsAndComments(sql) {
    let out = '';
    let i = 0;
    while (i < sql.length) {
        const ch = sql[i];
        const next = sql[i + 1];
        if (ch === '-' && next === '-') {
            while (i < sql.length && sql[i] !== '\n') {
                out += ' ';
                i++;
            }
        } else if (ch === '/' && next === '*') {
            out += '  ';
            i += 2;
            while (i < sql.length && !(sql[i] === '*' && sql[i + 1] === '/')) {
                out += sql[i] === '\n' ? '\n' : ' ';
                i++;
            }
            if (i < sql.length) {
                out += '  ';
                i += 2;
            }
        } else if (ch === '\'') {
            out += ' ';
            i++;
            while (i < sql.length) {
                if (sql[i] === '\'' && sql[i + 1] === '\'') {
                    out += '  ';
                    i += 2;
                } else if (sql[i] === '\'') {
                    out += ' ';
                    i++;
                    break;
                } else {
                    out += ' ';
                    i++;
                }
            }
        } else if (ch === '"') {
            out += ch;
            i++;
            while (i < sql.length) {
                out += sql[i];
                if (sql[i] === '"') {
                    i++;
                    break;
                }
                i++;
            }
        } else {
            out += ch;
            i++;
        }
    }
    return out;
}

/**
 * Splits a SELECT projection list on top-level commas (respecting quotes and parentheses).
 * @param {string} rawList - Raw projection list
 * @returns {string[]} Split projection items
 */
function splitSelectList(rawList) {
    const items = [];
    let current = '';
    let depth = 0;
    let quote = null;
    for (let i = 0; i < rawList.length; i++) {
        const ch = rawList[i];
        if (quote) {
            current += ch;
            if (ch === quote) {
                if (quote === '\'' && rawList[i + 1] === '\'') {
                    current += rawList[i + 1];
                    i++;
                } else {
                    quote = null;
                }
            }
            continue;
        }
        if (ch === '\'' || ch === '"') {
            quote = ch;
            current += ch;
        } else if (ch === '(') {
            depth++;
            current += ch;
        } else if (ch === ')') {
            depth = Math.max(0, depth - 1);
            current += ch;
        } else if (ch === ',' && depth === 0) {
            items.push(current.trim());
            current = '';
        } else {
            current += ch;
        }
    }
    if (current.trim()) {
        items.push(current.trim());
    }
    return items;
}

/**
 * Parses simple `SELECT <cols> FROM ... [WHERE ...] [ORDER BY ...] [LIMIT n]` projection,
 * equality predicates, and optional LIMIT for virtual catalog/information_schema views.
 * @param {string} sql - Raw SQL query
 * @param {{ strictWhere?: boolean }} [options]
 * @returns {{ selectItems: Array<{ expr: string, alias: string|null }>|null, whereFilters: Array<{ col: string, val: string }>, limit: number|null }}
 */
function parseSimpleSelectMeta(sql, options = {}) {
    const { strictWhere = true } = options;
    const selectMatch = sql.match(/^\s*SELECT\s+([\s\S]+?)\s+FROM\s+/i);
    let selectItems = null;
    if (selectMatch) {
        const rawList = selectMatch[1].trim();
        if (rawList !== '*') {
            selectItems = splitSelectList(rawList).map(item => {
                const asMatch = item.match(/^([\s\S]+?)\s+AS\s+"?([^"\s]+)"?\s*$/i);
                if (asMatch) {
                    return { expr: asMatch[1].trim(), alias: asMatch[2].trim() };
                }
                const clean = item.trim().replace(/^"|"$/g, '');
                const colPart = clean.includes('.') ? clean.split('.').pop() : clean;
                return { expr: clean, alias: colPart };
            });
        }
    }

    const limitMatch = sql.match(/\bLIMIT\s+(\d+)\s*(?:;|$)/i);
    const limit = limitMatch ? Number(limitMatch[1]) : null;

    const whereFilters = [];
    const whereMatch = sql.match(/\bWHERE\b([\s\S]+?)(?:\bORDER\s+BY\b|\bLIMIT\b|;|$)/i);
    if (whereMatch) {
        const whereClause = whereMatch[1].trim();
        const eqRegex = /(?:[a-z_][a-z0-9_]*\.)?([a-z_][a-z0-9_]*)\s*=\s*(?:'((?:[^']|'')*)'|(\d+|true|false))/gi;
        let remainder = whereClause;
        let m;
        while ((m = eqRegex.exec(whereClause)) !== null) {
            const val = m[2] !== undefined ? m[2].replace(/''/g, '\'') : m[3];
            whereFilters.push({ col: m[1].toLowerCase(), val });
            remainder = remainder.replace(m[0], ' ');
        }
        if (strictWhere) {
            const leftover = remainder.replace(/\bAND\b/gi, '').replace(/[()\s]/g, '');
            if (leftover.length > 0) {
                throw new ValidationError(`Unsupported WHERE predicate in catalog query: ${whereClause}`);
            }
        }
    }

    return { selectItems, whereFilters, limit };
}

/**
 * Projects rows from a column-keyed virtual table according to requested SELECT columns.
 * @param {Array<Object>} records - Array of record objects keyed by lowercase column name
 * @param {Array<{ name: string, type: string }>} allColumns - Full schema of the virtual view
 * @param {Array<{ expr: string, alias: string|null }>|null} selectItems - Requested projection, or null for `*`
 * @returns {{ rows: Array<Array>, columnNames: string[], columnTypes: string[] }}
 */
function projectVirtualView(records, allColumns, selectItems) {
    if (!selectItems) {
        return {
            rows: records.map(rec => allColumns.map(c => rec[c.name] ?? null)),
            columnNames: allColumns.map(c => c.name),
            columnTypes: allColumns.map(c => c.type)
        };
    }

    const colMap = new Map(allColumns.map(c => [c.name, c]));
    const resolvedCols = selectItems.map(item => {
        const key = item.expr.includes('.') ? item.expr.split('.').pop().toLowerCase() : item.expr.toLowerCase();
        const def = colMap.get(key);
        return {
            key,
            name: item.alias || key,
            type: def ? def.type : 'TEXT'
        };
    });

    return {
        rows: records.map(rec => resolvedCols.map(c => rec[c.key] ?? null)),
        columnNames: resolvedCols.map(c => c.name),
        columnTypes: resolvedCols.map(c => c.type)
    };
}

/**
 * Filters records by simple equality predicates parsed from a WHERE clause.
 * Throws SQLSTATE 42703 if a predicate references an unknown column.
 * @param {Array<Object>} records
 * @param {Array<{ col: string, val: string }>} filters
 * @param {Set<string>} validColumns
 * @returns {Array<Object>}
 */
function applyWhereFilters(records, filters, validColumns) {
    if (filters.length === 0) return records;
    for (const f of filters) {
        if (!validColumns.has(f.col)) {
            const err = new ValidationError(`Column "${f.col}" does not exist`);
            err.sqlState = '42703';
            throw err;
        }
    }
    return records.filter(rec =>
        filters.every(f => String(rec[f.col]) === f.val)
    );
}

/**
 * Handles psql-style backslash introspection commands, pg_catalog queries,
 * and information_schema views for the PgWire protocol layer.
 */
export class IntrospectionHandler {
    /**
     * Attempts to handle an introspection command or system-catalog query.
     * Returns a formatted result object if handled, or null if the query should
     * proceed through the normal SQL parser and execution engine.
     * @param {string} query - Trimmed SQL or backslash command
     * @param {{ searchPath?: string[] }} session - Connection session state
     * @param {import('../../catalog/Catalog.js').Catalog} catalog - Database catalog
     * @returns {Object|null} Formatted result object or null
     */
    static handle(query, session, catalog) {
        const searchPath = session?.searchPath || ['public'];

        if (query.startsWith('\\')) {
            return this._handleBackslashCommand(query, searchPath, catalog);
        }

        const normalized = query.replace(/;+\s*$/, '').trim();
        const masked = maskSqlLiteralsAndComments(normalized);

        // Never intercept multi-statement batches
        if (masked.includes(';')) {
            return null;
        }

        if (/^\s*SELECT\b[\s\S]*\bFROM\s+(?:pg_catalog\.)?(pg_namespace|pg_class|pg_attribute|pg_tables)\b/i.test(masked)) {
            return this._handlePgCatalogQuery(normalized, searchPath, catalog);
        }

        if (/^\s*SELECT\b[\s\S]*\bFROM\s+information_schema\.(schemata|tables|columns)\b/i.test(masked)) {
            return this._handleInformationSchemaQuery(normalized, catalog);
        }

        return null;
    }

    /**
     * Handles psql backslash commands: \dn, \dt, \dt schema.*, \dt *.*, \d table.
     * @param {string} query
     * @param {string[]} searchPath
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object|null}
     */
    static _handleBackslashCommand(query, searchPath, catalog) {
        const trimmed = query.replace(/;+\s*$/, '').trim();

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

            const schemaPatternMatch = pattern.match(/^([a-zA-Z_][a-zA-Z0-9_]*)\.\*$/);
            if (schemaPatternMatch) {
                const targetSchema = schemaPatternMatch[1];
                const rows = catalog.getSchema(targetSchema)
                    ? catalog.listTables(targetSchema).sort().map(t => [targetSchema, t])
                    : [];
                return formatQueryResult({
                    rows,
                    columnNames: ['schema_name', 'table_name'],
                    columnTypes: ['TEXT', 'TEXT']
                });
            }

            // Specific table pattern (optionally schema.table)
            const parts = pattern.split('.');
            const rows = [];
            if (parts.length === 2) {
                const [schemaName, tableName] = parts;
                if (catalog.resolveTable(schemaName, tableName)) {
                    rows.push([schemaName, tableName]);
                }
            } else {
                const resolved = catalog.resolveTableBySearchPath(pattern, searchPath);
                if (resolved) {
                    rows.push([resolved.schema, resolved.table.name]);
                }
            }
            return formatQueryResult({
                rows,
                columnNames: ['schema_name', 'table_name'],
                columnTypes: ['TEXT', 'TEXT']
            });
        }

        // \d[+] [schema.]table — describe table with schema-qualified output
        const dMatch = trimmed.match(/^\\d\+?\s+([a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*)?)\s*$/i);
        if (dMatch) {
            const target = dMatch[1];
            let schemaName;
            let tableName;
            if (target.includes('.')) {
                [schemaName, tableName] = target.split('.');
            } else {
                const resolved = catalog.resolveTableBySearchPath(target, searchPath);
                if (!resolved) {
                    const err = new ValidationError(`Table ${target} doesn't exist`);
                    err.sqlState = '42P01';
                    throw err;
                }
                schemaName = resolved.schema;
                tableName = resolved.table.name;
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

    /**
     * Intercepts pg_catalog queries issued by psql and PostgreSQL client drivers.
     * @param {string} sql
     * @param {string[]} searchPath
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object}
     */
    static _handlePgCatalogQuery(sql, searchPath, catalog) {
        // pg_class (usually joined with pg_namespace for \dt, \dt *.*, \dt schema.*, \d table)
        if (/\bFROM\s+(?:pg_catalog\.)?pg_class\b/i.test(sql)) {
            return this._queryPgClass(sql, searchPath, catalog);
        }

        // pg_namespace (\dn or direct query)
        if (/\bFROM\s+(?:pg_catalog\.)?pg_namespace\b/i.test(sql)) {
            return this._queryPgNamespace(sql, catalog);
        }

        // pg_attribute (\d table column metadata lookup by attrelid)
        if (/\bFROM\s+(?:pg_catalog\.)?pg_attribute\b/i.test(sql)) {
            return this._queryPgAttribute(sql, catalog);
        }

        // pg_tables
        return this._queryPgTables(sql, catalog);
    }

    /**
     * Serves pg_namespace rows for \dn and direct pg_namespace queries.
     * @param {string} sql
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object}
     */
    static _queryPgNamespace(sql, catalog) {
        const schemas = catalog.listSchemas().sort();
        const records = schemas.map(name => ({
            oid: computeSchemaOid(name),
            nspname: name,
            nspowner: 10,
            name,
            owner: 'postgres'
        }));

        // psql \dn query uses AS "Name" and pg_get_userbyid(...) AS "Owner"
        if (/pg_get_userbyid/i.test(sql) || /\bAS\s+"Name"/i.test(sql)) {
            return formatQueryResult({
                rows: records.map(r => [r.nspname, r.owner]),
                columnNames: ['Name', 'Owner'],
                columnTypes: ['TEXT', 'TEXT']
            });
        }

        const { selectItems, whereFilters, limit } = parseSimpleSelectMeta(sql);
        const cols = [
            { name: 'oid', type: 'INTEGER' },
            { name: 'nspname', type: 'TEXT' },
            { name: 'nspowner', type: 'INTEGER' }
        ];
        let filtered = applyWhereFilters(records, whereFilters, new Set(cols.map(c => c.name)));
        if (limit !== null) filtered = filtered.slice(0, limit);
        return formatQueryResult(projectVirtualView(filtered, cols, selectItems));
    }

    /**
     * Serves pg_class rows for psql \dt, \dt schema.*, \dt *.*, and \d table queries.
     * @param {string} sql
     * @param {string[]} searchPath
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object}
     */
    static _queryPgClass(sql, searchPath, catalog) {
        let targetSchemas;
        const nspRegexMatch = sql.match(/nspname\s*~\s*'\^\(([^)]+)\)\$'/i) || sql.match(/nspname\s*=\s*'([^']+)'/i);
        if (nspRegexMatch) {
            const candidates = nspRegexMatch[1].split('|').map(s => s.trim()).filter(Boolean);
            targetSchemas = candidates.filter(s => Boolean(catalog.getSchema(s)));
        } else if (/pg_table_is_visible/i.test(sql)) {
            targetSchemas = searchPath.filter(s => Boolean(catalog.getSchema(s)));
        } else {
            targetSchemas = catalog.listSchemas().sort();
        }

        const relRegexMatch = sql.match(/relname\s*~\s*'\^\(([^)]+)\)\$'/i) || sql.match(/relname\s*=\s*'([^']+)'/i);
        const targetTableSet = relRegexMatch
            ? new Set(relRegexMatch[1].split('|').map(t => t.trim()).filter(Boolean))
            : null;

        const isPsqlShape = /\bAS\s+"Schema"/i.test(sql) || /pg_table_is_visible/i.test(sql) || Boolean(nspRegexMatch) || Boolean(relRegexMatch);
        const { selectItems, whereFilters, limit } = parseSimpleSelectMeta(sql, { strictWhere: !isPsqlShape });

        const records = [];
        for (const schemaName of targetSchemas) {
            for (const tableName of catalog.listTables(schemaName).sort()) {
                if (targetTableSet && !targetTableSet.has(tableName)) continue;
                records.push({
                    oid: computeTableOid(schemaName, tableName),
                    nspname: schemaName,
                    relname: tableName,
                    relnamespace: computeSchemaOid(schemaName),
                    relkind: 'r',
                    relowner: 10,
                    type: 'table',
                    owner: 'postgres'
                });
            }
        }

        const cols = [
            { name: 'oid', type: 'INTEGER' },
            { name: 'nspname', type: 'TEXT' },
            { name: 'relname', type: 'TEXT' },
            { name: 'relnamespace', type: 'INTEGER' },
            { name: 'relkind', type: 'TEXT' }
        ];
        const validCols = new Set([...cols.map(c => c.name), 'relowner']);
        let filtered = isPsqlShape
            ? records.filter(rec => whereFilters.every(f => !(f.col in rec) || String(rec[f.col]) === f.val))
            : applyWhereFilters(records, whereFilters, validCols);
        if (limit !== null) filtered = filtered.slice(0, limit);

        // psql \dt / \dt schema.* / \dt *.* query shape
        if (/\bAS\s+"Schema"/i.test(sql) && /\bAS\s+"Name"/i.test(sql)) {
            return formatQueryResult({
                rows: filtered.map(r => [r.nspname, r.relname, r.type, r.owner]),
                columnNames: ['Schema', 'Name', 'Type', 'Owner'],
                columnTypes: ['TEXT', 'TEXT', 'TEXT', 'TEXT']
            });
        }

        return formatQueryResult(projectVirtualView(filtered, cols, selectItems));
    }

    /**
     * Serves pg_attribute rows for a table identified by attrelid.
     * @param {string} sql
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object}
     */
    static _queryPgAttribute(sql, catalog) {
        const { selectItems, whereFilters, limit } = parseSimpleSelectMeta(sql);
        const oidFilter = whereFilters.find(f => f.col === 'attrelid');
        const targetOid = oidFilter ? Number(oidFilter.val) : null;

        const cols = [
            { name: 'attrelid', type: 'INTEGER' },
            { name: 'attname', type: 'TEXT' },
            { name: 'atttypid', type: 'INTEGER' },
            { name: 'attnum', type: 'INTEGER' },
            { name: 'attnotnull', type: 'BOOLEAN' },
            { name: 'attisdropped', type: 'BOOLEAN' }
        ];
        const validCols = new Set(cols.map(c => c.name));
        for (const f of whereFilters) {
            if (!validCols.has(f.col)) {
                const err = new ValidationError(`Column "${f.col}" does not exist`);
                err.sqlState = '42703';
                throw err;
            }
        }

        const records = [];
        outer:
        for (const schemaName of catalog.listSchemas().sort()) {
            for (const tableName of catalog.listTables(schemaName).sort()) {
                const tableOid = computeTableOid(schemaName, tableName);
                if (targetOid !== null && tableOid !== targetOid) continue;
                const table = catalog.resolveTable(schemaName, tableName);
                if (!table) continue;
                for (let idx = 0; idx < table.columns.length; idx++) {
                    const col = table.columns[idx];
                    const { typeOid } = resolveFieldDescriptor(col.dataType);
                    const rec = {
                        attrelid: tableOid,
                        attname: col.name,
                        atttypid: typeOid,
                        attnum: idx + 1,
                        attnotnull: Boolean(col.notNull || col.primaryKey),
                        attisdropped: false
                    };
                    if (whereFilters.every(f => String(rec[f.col]) === f.val)) {
                        records.push(rec);
                        if (limit !== null && records.length >= limit) break outer;
                    }
                }
            }
        }

        return formatQueryResult(projectVirtualView(records, cols, selectItems));
    }

    /**
     * Serves pg_tables rows across all schemas.
     * @param {string} sql
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object}
     */
    static _queryPgTables(sql, catalog) {
        const records = [];
        for (const schemaName of catalog.listSchemas().sort()) {
            for (const tableName of catalog.listTables(schemaName).sort()) {
                const hasIndexes = catalog.getIndexesForTable(tableName, schemaName).length > 0;
                records.push({
                    schemaname: schemaName,
                    tablename: tableName,
                    tableowner: 'postgres',
                    tablespace: null,
                    hasindexes: hasIndexes,
                    hasrules: false,
                    hastriggers: false,
                    rowsecurity: false
                });
            }
        }

        const cols = [
            { name: 'schemaname', type: 'TEXT' },
            { name: 'tablename', type: 'TEXT' },
            { name: 'tableowner', type: 'TEXT' },
            { name: 'tablespace', type: 'TEXT' },
            { name: 'hasindexes', type: 'BOOLEAN' },
            { name: 'hasrules', type: 'BOOLEAN' },
            { name: 'hastriggers', type: 'BOOLEAN' },
            { name: 'rowsecurity', type: 'BOOLEAN' }
        ];
        const { selectItems, whereFilters, limit } = parseSimpleSelectMeta(sql);
        let filtered = applyWhereFilters(records, whereFilters, new Set(cols.map(c => c.name)));
        if (limit !== null) filtered = filtered.slice(0, limit);
        return formatQueryResult(projectVirtualView(filtered, cols, selectItems));
    }

    /**
     * Serves information_schema.schemata, information_schema.tables, and information_schema.columns.
     * @param {string} sql
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object}
     */
    static _handleInformationSchemaQuery(sql, catalog) {
        const { selectItems, whereFilters, limit } = parseSimpleSelectMeta(sql);

        if (/\binformation_schema\.schemata\b/i.test(sql)) {
            const cols = [
                { name: 'catalog_name', type: 'TEXT' },
                { name: 'schema_name', type: 'TEXT' },
                { name: 'schema_owner', type: 'TEXT' },
                { name: 'default_character_set_catalog', type: 'TEXT' },
                { name: 'default_character_set_schema', type: 'TEXT' },
                { name: 'default_character_set_name', type: 'TEXT' },
                { name: 'sql_path', type: 'TEXT' }
            ];
            const records = catalog.listSchemas().sort().map(schemaName => ({
                catalog_name: 'relational',
                schema_name: schemaName,
                schema_owner: 'postgres',
                default_character_set_catalog: null,
                default_character_set_schema: null,
                default_character_set_name: 'UTF8',
                sql_path: null
            }));
            let filtered = applyWhereFilters(records, whereFilters, new Set(cols.map(c => c.name)));
            if (limit !== null) filtered = filtered.slice(0, limit);
            return formatQueryResult(projectVirtualView(filtered, cols, selectItems));
        }

        if (/\binformation_schema\.tables\b/i.test(sql)) {
            const cols = [
                { name: 'table_catalog', type: 'TEXT' },
                { name: 'table_schema', type: 'TEXT' },
                { name: 'table_name', type: 'TEXT' },
                { name: 'table_type', type: 'TEXT' }
            ];
            const records = [];
            for (const schemaName of catalog.listSchemas().sort()) {
                for (const tableName of catalog.listTables(schemaName).sort()) {
                    records.push({
                        table_catalog: 'relational',
                        table_schema: schemaName,
                        table_name: tableName,
                        table_type: 'BASE TABLE'
                    });
                }
            }
            let filtered = applyWhereFilters(records, whereFilters, new Set(cols.map(c => c.name)));
            if (limit !== null) filtered = filtered.slice(0, limit);
            return formatQueryResult(projectVirtualView(filtered, cols, selectItems));
        }

        // information_schema.columns
        const cols = [
            { name: 'table_catalog', type: 'TEXT' },
            { name: 'table_schema', type: 'TEXT' },
            { name: 'table_name', type: 'TEXT' },
            { name: 'column_name', type: 'TEXT' },
            { name: 'ordinal_position', type: 'INTEGER' },
            { name: 'is_nullable', type: 'TEXT' },
            { name: 'data_type', type: 'TEXT' }
        ];
        const validCols = new Set(cols.map(c => c.name));
        for (const f of whereFilters) {
            if (!validCols.has(f.col)) {
                const err = new ValidationError(`Column "${f.col}" does not exist`);
                err.sqlState = '42703';
                throw err;
            }
        }
        const records = [];
        outerCols:
        for (const schemaName of catalog.listSchemas().sort()) {
            for (const tableName of catalog.listTables(schemaName).sort()) {
                const table = catalog.resolveTable(schemaName, tableName);
                if (!table) continue;
                for (let idx = 0; idx < table.columns.length; idx++) {
                    const col = table.columns[idx];
                    const rec = {
                        table_catalog: 'relational',
                        table_schema: schemaName,
                        table_name: tableName,
                        column_name: col.name,
                        ordinal_position: idx + 1,
                        is_nullable: col.notNull || col.primaryKey ? 'NO' : 'YES',
                        data_type: col.maxLength ? `${col.dataType}(${col.maxLength})` : col.dataType
                    };
                    if (whereFilters.every(f => String(rec[f.col]) === f.val)) {
                        records.push(rec);
                        if (limit !== null && records.length >= limit) break outerCols;
                    }
                }
            }
        }
        return formatQueryResult(projectVirtualView(records, cols, selectItems));
    }
}
