import { SystemTables } from '../../catalog/SystemTables.js';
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
 * Handles psql-style backslash introspection commands (\dn, \dt, \d) for PgWire.
 * Standard SQL queries against pg_catalog and information_schema flow through
 * the core Parser -> Binder -> Planner -> PlanExecutor (PhysicalVirtualScan).
 */
export class IntrospectionHandler {
    /**
     * Attempts to handle a psql backslash introspection command.
     * Returns a formatted result object if handled, or null if the query should
     * proceed through the normal SQL parser and execution engine.
     * @param {string} query - Trimmed SQL or backslash command
     * @param {{ searchPath?: string[] }} session - Connection session state
     * @param {import('../../catalog/Catalog.js').Catalog} catalog - Database catalog
     * @returns {Object|null} Formatted result object or null
     */
    static handle(query, session, catalog) {
        if (!query.startsWith('\\')) {
            return null;
        }
        const searchPath = session?.searchPath || ['public'];
        return this._handleBackslashCommand(query, session, searchPath, catalog);
    }

    /**
     * Handles psql backslash commands: \c, \connect, \dn, \dt, \dt schema.*, \dt *.*, \d table.
     * @param {string} query
     * @param {Object|null} session
     * @param {string[]} searchPath
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     * @returns {Object|null}
     */
    static _handleBackslashCommand(query, session, searchPath, catalog) {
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
