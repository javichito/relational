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
 * Parses simple `SELECT <cols> FROM ... [WHERE ...] [ORDER BY ...]` projection
 * and equality predicates for virtual catalog/information_schema views.
 * @param {string} sql - Raw SQL query
 * @returns {{ selectItems: Array<{ expr: string, alias: string|null }>|null, whereFilters: Array<{ col: string, val: string }> }}
 */
function parseSimpleSelectMeta(sql) {
    const selectMatch = sql.match(/^\s*SELECT\s+([\s\S]+?)\s+FROM\s+/i);
    let selectItems = null;
    if (selectMatch) {
        const rawList = selectMatch[1].trim();
        if (rawList !== '*') {
            selectItems = rawList.split(',').map(item => {
                const asMatch = item.trim().match(/^([\s\S]+?)\s+AS\s+"?([^"\s]+)"?\s*$/i);
                if (asMatch) {
                    return { expr: asMatch[1].trim(), alias: asMatch[2].trim() };
                }
                const clean = item.trim().replace(/^"|"$/g, '');
                const colPart = clean.includes('.') ? clean.split('.').pop() : clean;
                return { expr: clean, alias: colPart };
            });
        }
    }

    const whereFilters = [];
    const whereMatch = sql.match(/\bWHERE\b([\s\S]+?)(?:\bORDER\s+BY\b|\bLIMIT\b|;|$)/i);
    if (whereMatch) {
        const eqRegex = /(?:[a-z_][a-z0-9_]*\.)?([a-z_][a-z0-9_]*)\s*=\s*'([^']*)'/gi;
        let m;
        while ((m = eqRegex.exec(whereMatch[1])) !== null) {
            whereFilters.push({ col: m[1].toLowerCase(), val: m[2] });
        }
    }

    return { selectItems, whereFilters };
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
 * @param {Array<Object>} records
 * @param {Array<{ col: string, val: string }>} filters
 * @returns {Array<Object>}
 */
function applyWhereFilters(records, filters) {
    if (filters.length === 0) return records;
    return records.filter(rec =>
        filters.every(f => {
            if (!(f.col in rec)) return true;
            return String(rec[f.col]) === f.val;
        })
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

        if (/^\s*SELECT\b[\s\S]*\bFROM\s+(?:pg_catalog\.)?(pg_namespace|pg_class|pg_attribute|pg_tables)\b/i.test(normalized)) {
            return this._handlePgCatalogQuery(normalized, searchPath, catalog);
        }

        if (/^\s*SELECT\b[\s\S]*\bFROM\s+information_schema\.(schemata|tables|columns)\b/i.test(normalized)) {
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
                    throw new ValidationError(`Table ${target} doesn't exist`);
                }
                schemaName = resolved.schema;
                tableName = resolved.table.name;
            }

            const desc = SystemTables.describeTable(catalog, tableName, schemaName);
            if (!desc) {
                throw new ValidationError(`Table ${target} doesn't exist`);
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

        const { selectItems, whereFilters } = parseSimpleSelectMeta(sql);
        const filtered = applyWhereFilters(records, whereFilters);
        return formatQueryResult(projectVirtualView(
            filtered,
            [
                { name: 'oid', type: 'INTEGER' },
                { name: 'nspname', type: 'TEXT' },
                { name: 'nspowner', type: 'INTEGER' }
            ],
            selectItems
        ));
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
            targetSchemas = [nspRegexMatch[1]].filter(s => Boolean(catalog.getSchema(s)));
        } else if (/pg_table_is_visible/i.test(sql)) {
            targetSchemas = searchPath.filter(s => Boolean(catalog.getSchema(s)));
        } else {
            targetSchemas = catalog.listSchemas().sort();
        }

        const relRegexMatch = sql.match(/relname\s*~\s*'\^\(([^)]+)\)\$'/i) || sql.match(/relname\s*=\s*'([^']+)'/i);
        const targetTableFilter = relRegexMatch ? relRegexMatch[1] : null;

        const records = [];
        for (const schemaName of targetSchemas) {
            for (const tableName of catalog.listTables(schemaName).sort()) {
                if (targetTableFilter && tableName !== targetTableFilter) continue;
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

        // psql \dt / \dt schema.* / \dt *.* query shape
        if (/\bAS\s+"Schema"/i.test(sql) && /\bAS\s+"Name"/i.test(sql)) {
            return formatQueryResult({
                rows: records.map(r => [r.nspname, r.relname, r.type, r.owner]),
                columnNames: ['Schema', 'Name', 'Type', 'Owner'],
                columnTypes: ['TEXT', 'TEXT', 'TEXT', 'TEXT']
            });
        }

        const { selectItems } = parseSimpleSelectMeta(sql);
        return formatQueryResult(projectVirtualView(
            records,
            [
                { name: 'oid', type: 'INTEGER' },
                { name: 'nspname', type: 'TEXT' },
                { name: 'relname', type: 'TEXT' },
                { name: 'relnamespace', type: 'INTEGER' },
                { name: 'relkind', type: 'TEXT' }
            ],
            selectItems
        ));
    }

    /**
     * Serves pg_attribute rows for a table identified by attrelid.
     * @param {string} sql
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object}
     */
    static _queryPgAttribute(sql, catalog) {
        const oidMatch = sql.match(/attrelid\s*=\s*'?(\d+)'?/i);
        const targetOid = oidMatch ? Number(oidMatch[1]) : null;

        const records = [];
        for (const schemaName of catalog.listSchemas().sort()) {
            for (const tableName of catalog.listTables(schemaName).sort()) {
                const tableOid = computeTableOid(schemaName, tableName);
                if (targetOid !== null && tableOid !== targetOid) continue;
                const table = catalog.resolveTable(schemaName, tableName);
                if (!table) continue;
                table.columns.forEach((col, idx) => {
                    const { typeOid } = resolveFieldDescriptor(col.dataType);
                    records.push({
                        attrelid: tableOid,
                        attname: col.name,
                        atttypid: typeOid,
                        attnum: idx + 1,
                        attnotnull: Boolean(col.notNull || col.primaryKey),
                        attisdropped: false
                    });
                });
            }
        }

        const { selectItems } = parseSimpleSelectMeta(sql);
        return formatQueryResult(projectVirtualView(
            records,
            [
                { name: 'attrelid', type: 'INTEGER' },
                { name: 'attname', type: 'TEXT' },
                { name: 'atttypid', type: 'INTEGER' },
                { name: 'attnum', type: 'INTEGER' },
                { name: 'attnotnull', type: 'BOOLEAN' },
                { name: 'attisdropped', type: 'BOOLEAN' }
            ],
            selectItems
        ));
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

        const { selectItems, whereFilters } = parseSimpleSelectMeta(sql);
        const filtered = applyWhereFilters(records, whereFilters);
        return formatQueryResult(projectVirtualView(
            filtered,
            [
                { name: 'schemaname', type: 'TEXT' },
                { name: 'tablename', type: 'TEXT' },
                { name: 'tableowner', type: 'TEXT' },
                { name: 'tablespace', type: 'TEXT' },
                { name: 'hasindexes', type: 'BOOLEAN' },
                { name: 'hasrules', type: 'BOOLEAN' },
                { name: 'hastriggers', type: 'BOOLEAN' },
                { name: 'rowsecurity', type: 'BOOLEAN' }
            ],
            selectItems
        ));
    }

    /**
     * Serves information_schema.schemata, information_schema.tables, and information_schema.columns.
     * @param {string} sql
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object}
     */
    static _handleInformationSchemaQuery(sql, catalog) {
        const { selectItems, whereFilters } = parseSimpleSelectMeta(sql);

        if (/\binformation_schema\.schemata\b/i.test(sql)) {
            const records = catalog.listSchemas().sort().map(schemaName => ({
                catalog_name: 'relational',
                schema_name: schemaName,
                schema_owner: 'postgres',
                default_character_set_catalog: null,
                default_character_set_schema: null,
                default_character_set_name: 'UTF8',
                sql_path: null
            }));
            const filtered = applyWhereFilters(records, whereFilters);
            return formatQueryResult(projectVirtualView(
                filtered,
                [
                    { name: 'catalog_name', type: 'TEXT' },
                    { name: 'schema_name', type: 'TEXT' },
                    { name: 'schema_owner', type: 'TEXT' },
                    { name: 'default_character_set_catalog', type: 'TEXT' },
                    { name: 'default_character_set_schema', type: 'TEXT' },
                    { name: 'default_character_set_name', type: 'TEXT' },
                    { name: 'sql_path', type: 'TEXT' }
                ],
                selectItems
            ));
        }

        if (/\binformation_schema\.tables\b/i.test(sql)) {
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
            const filtered = applyWhereFilters(records, whereFilters);
            return formatQueryResult(projectVirtualView(
                filtered,
                [
                    { name: 'table_catalog', type: 'TEXT' },
                    { name: 'table_schema', type: 'TEXT' },
                    { name: 'table_name', type: 'TEXT' },
                    { name: 'table_type', type: 'TEXT' }
                ],
                selectItems
            ));
        }

        // information_schema.columns
        const records = [];
        for (const schemaName of catalog.listSchemas().sort()) {
            for (const tableName of catalog.listTables(schemaName).sort()) {
                const table = catalog.resolveTable(schemaName, tableName);
                if (!table) continue;
                table.columns.forEach((col, idx) => {
                    records.push({
                        table_catalog: 'relational',
                        table_schema: schemaName,
                        table_name: tableName,
                        column_name: col.name,
                        ordinal_position: idx + 1,
                        is_nullable: col.notNull || col.primaryKey ? 'NO' : 'YES',
                        data_type: col.maxLength ? `${col.dataType}(${col.maxLength})` : col.dataType
                    });
                });
            }
        }
        const filtered = applyWhereFilters(records, whereFilters);
        return formatQueryResult(projectVirtualView(
            filtered,
            [
                { name: 'table_catalog', type: 'TEXT' },
                { name: 'table_schema', type: 'TEXT' },
                { name: 'table_name', type: 'TEXT' },
                { name: 'column_name', type: 'TEXT' },
                { name: 'ordinal_position', type: 'INTEGER' },
                { name: 'is_nullable', type: 'TEXT' },
                { name: 'data_type', type: 'TEXT' }
            ],
            selectItems
        ));
    }
}
