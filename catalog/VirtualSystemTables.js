import { ColumnDescriptor, formatDefaultExpr } from './ColumnDescriptor.js';
import { TableDescriptor } from './TableDescriptor.js';
import { SchemaDescriptor } from './SchemaDescriptor.js';
import {
    PG_CATALOG_OID,
    INFORMATION_SCHEMA_OID,
    BUILTIN_TYPE_OIDS,
    VIRTUAL_TABLE_OIDS
} from './oid.js';

const BUILTIN_TYPE_METADATA = Object.freeze([
    { oid: BUILTIN_TYPE_OIDS.BOOLEAN,          typname: 'bool',        typlen: 1,  typcategory: 'B', sqlNames: ['BOOLEAN', 'BOOL'] },
    { oid: BUILTIN_TYPE_OIDS.BIGINT,           typname: 'int8',        typlen: 8,  typcategory: 'N', sqlNames: ['BIGINT', 'INT8'] },
    { oid: BUILTIN_TYPE_OIDS.SMALLINT,         typname: 'int2',        typlen: 2,  typcategory: 'N', sqlNames: ['SMALLINT', 'INT2'] },
    { oid: BUILTIN_TYPE_OIDS.INTEGER,          typname: 'int4',        typlen: 4,  typcategory: 'N', sqlNames: ['INTEGER', 'INT', 'INT4'] },
    { oid: BUILTIN_TYPE_OIDS.TEXT,             typname: 'text',        typlen: -1, typcategory: 'S', sqlNames: ['TEXT', 'STRING'] },
    { oid: BUILTIN_TYPE_OIDS.REAL,             typname: 'float4',      typlen: 4,  typcategory: 'N', sqlNames: ['REAL', 'FLOAT4'] },
    { oid: BUILTIN_TYPE_OIDS.DOUBLE_PRECISION, typname: 'float8',      typlen: 8,  typcategory: 'N', sqlNames: ['DOUBLE PRECISION', 'FLOAT8', 'FLOAT', 'DOUBLE'] },
    { oid: BUILTIN_TYPE_OIDS.CHAR,             typname: 'bpchar',      typlen: -1, typcategory: 'S', sqlNames: ['CHAR', 'BPCHAR', 'CHARACTER'] },
    { oid: BUILTIN_TYPE_OIDS.VARCHAR,          typname: 'varchar',     typlen: -1, typcategory: 'S', sqlNames: ['VARCHAR', 'CHARACTER VARYING'] },
    { oid: BUILTIN_TYPE_OIDS.DATE,             typname: 'date',        typlen: 4,  typcategory: 'D', sqlNames: ['DATE'] },
    { oid: BUILTIN_TYPE_OIDS.TIME,             typname: 'time',        typlen: 8,  typcategory: 'D', sqlNames: ['TIME'] },
    { oid: BUILTIN_TYPE_OIDS.TIMESTAMP,        typname: 'timestamp',   typlen: 8,  typcategory: 'D', sqlNames: ['TIMESTAMP'] },
    { oid: BUILTIN_TYPE_OIDS.TIMESTAMPTZ,      typname: 'timestamptz', typlen: 8,  typcategory: 'D', sqlNames: ['TIMESTAMPTZ'] },
    { oid: BUILTIN_TYPE_OIDS.INTERVAL,         typname: 'interval',    typlen: 16, typcategory: 'T', sqlNames: ['INTERVAL'] },
    { oid: BUILTIN_TYPE_OIDS.NUMERIC,          typname: 'numeric',     typlen: -1, typcategory: 'N', sqlNames: ['NUMERIC', 'DECIMAL'] }
]);

const SQL_TYPE_TO_PG_META = new Map();
for (const entry of BUILTIN_TYPE_METADATA) {
    for (const sqlName of entry.sqlNames) {
        SQL_TYPE_TO_PG_META.set(sqlName, entry);
    }
}
const DEFAULT_PG_TYPE_META = BUILTIN_TYPE_METADATA.find(t => t.oid === BUILTIN_TYPE_OIDS.TEXT);

const VIRTUAL_SCHEMA_DEFS = [
    {
        name: 'pg_catalog',
        oid: PG_CATALOG_OID,
        tables: [
            {
                name: 'pg_namespace',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_namespace'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'nspname', dataType: 'TEXT', notNull: true },
                    { name: 'nspowner', dataType: 'INTEGER', notNull: true },
                    { name: 'nspacl', dataType: 'TEXT' }
                ]
            },
            {
                name: 'pg_class',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_class'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'relname', dataType: 'TEXT', notNull: true },
                    { name: 'relnamespace', dataType: 'INTEGER', notNull: true },
                    { name: 'relkind', dataType: 'TEXT', notNull: true },
                    { name: 'reltuples', dataType: 'INTEGER', notNull: true },
                    { name: 'relnatts', dataType: 'INTEGER', notNull: true },
                    { name: 'relhasindex', dataType: 'BOOLEAN', notNull: true },
                    { name: 'relispopulated', dataType: 'BOOLEAN', notNull: true },
                    { name: 'relpersistence', dataType: 'TEXT', notNull: true },
                    { name: 'relowner', dataType: 'INTEGER', notNull: true }
                ]
            },
            {
                name: 'pg_attribute',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_attribute'],
                columns: [
                    { name: 'attrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'attname', dataType: 'TEXT', notNull: true },
                    { name: 'atttypid', dataType: 'INTEGER', notNull: true },
                    { name: 'attlen', dataType: 'INTEGER', notNull: true },
                    { name: 'attnum', dataType: 'INTEGER', notNull: true },
                    { name: 'atttypmod', dataType: 'INTEGER', notNull: true },
                    { name: 'attnotnull', dataType: 'BOOLEAN', notNull: true },
                    { name: 'atthasdef', dataType: 'BOOLEAN', notNull: true },
                    { name: 'attisdropped', dataType: 'BOOLEAN', notNull: true }
                ]
            },
            {
                name: 'pg_tables',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_tables'],
                columns: [
                    { name: 'schemaname', dataType: 'TEXT', notNull: true },
                    { name: 'tablename', dataType: 'TEXT', notNull: true },
                    { name: 'tableowner', dataType: 'TEXT', notNull: true },
                    { name: 'tablespace', dataType: 'TEXT' },
                    { name: 'hasindexes', dataType: 'BOOLEAN', notNull: true },
                    { name: 'hasrules', dataType: 'BOOLEAN', notNull: true },
                    { name: 'hastriggers', dataType: 'BOOLEAN', notNull: true },
                    { name: 'rowsecurity', dataType: 'BOOLEAN', notNull: true }
                ]
            },
            {
                name: 'pg_index',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_index'],
                columns: [
                    { name: 'indexrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'indrelid', dataType: 'INTEGER', notNull: true },
                    { name: 'indnatts', dataType: 'INTEGER', notNull: true },
                    { name: 'indnkeyatts', dataType: 'INTEGER', notNull: true },
                    { name: 'indisunique', dataType: 'BOOLEAN', notNull: true },
                    { name: 'indisprimary', dataType: 'BOOLEAN', notNull: true },
                    { name: 'indisvalid', dataType: 'BOOLEAN', notNull: true },
                    { name: 'indkey', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'pg_type',
                oid: VIRTUAL_TABLE_OIDS['pg_catalog.pg_type'],
                columns: [
                    { name: 'oid', dataType: 'INTEGER', notNull: true },
                    { name: 'typname', dataType: 'TEXT', notNull: true },
                    { name: 'typnamespace', dataType: 'INTEGER', notNull: true },
                    { name: 'typlen', dataType: 'INTEGER', notNull: true },
                    { name: 'typtype', dataType: 'TEXT', notNull: true },
                    { name: 'typcategory', dataType: 'TEXT', notNull: true },
                    { name: 'typisdefined', dataType: 'BOOLEAN', notNull: true },
                    { name: 'typdelim', dataType: 'TEXT', notNull: true },
                    { name: 'typbasetype', dataType: 'INTEGER', notNull: true }
                ]
            }
        ]
    },
    {
        name: 'information_schema',
        oid: INFORMATION_SCHEMA_OID,
        tables: [
            {
                name: 'schemata',
                oid: VIRTUAL_TABLE_OIDS['information_schema.schemata'],
                columns: [
                    { name: 'catalog_name', dataType: 'TEXT', notNull: true },
                    { name: 'schema_name', dataType: 'TEXT', notNull: true },
                    { name: 'schema_owner', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'tables',
                oid: VIRTUAL_TABLE_OIDS['information_schema.tables'],
                columns: [
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'table_type', dataType: 'TEXT', notNull: true }
                ]
            },
            {
                name: 'columns',
                oid: VIRTUAL_TABLE_OIDS['information_schema.columns'],
                columns: [
                    { name: 'table_catalog', dataType: 'TEXT', notNull: true },
                    { name: 'table_schema', dataType: 'TEXT', notNull: true },
                    { name: 'table_name', dataType: 'TEXT', notNull: true },
                    { name: 'column_name', dataType: 'TEXT', notNull: true },
                    { name: 'ordinal_position', dataType: 'INTEGER', notNull: true },
                    { name: 'column_default', dataType: 'TEXT' },
                    { name: 'is_nullable', dataType: 'TEXT', notNull: true },
                    { name: 'data_type', dataType: 'TEXT', notNull: true },
                    { name: 'character_maximum_length', dataType: 'INTEGER' },
                    { name: 'is_identity', dataType: 'TEXT', notNull: true },
                    { name: 'is_updatable', dataType: 'TEXT', notNull: true }
                ]
            }
        ]
    }
];

/**
 * Return true if a schema name is a built-in virtual system schema.
 * @param {string} schemaName - Schema name to check
 * @returns {boolean}
 */
export function isVirtualSchemaName(schemaName) {
    return schemaName === 'pg_catalog' || schemaName === 'information_schema';
}

/**
 * Register built-in virtual system schemas (`pg_catalog`, `information_schema`)
 * and their `isVirtual: true` TableDescriptors into the Catalog without
 * advancing `nextOid` or persisting anything to `MANIFEST`.
 * @param {import('./Catalog.js').Catalog} catalog - Target catalog instance
 */
export function registerVirtualSystemTables(catalog) {
    for (const schemaDef of VIRTUAL_SCHEMA_DEFS) {
        const tablesMap = new Map();
        const schemaDesc = new SchemaDescriptor(schemaDef.name, tablesMap, schemaDef.oid, true);

        for (const tblDef of schemaDef.tables) {
            const cols = tblDef.columns.map(c => new ColumnDescriptor(c));
            const tableDesc = new TableDescriptor(tblDef.name, cols, null, schemaDef.name, tblDef.oid, true);
            tablesMap.set(tblDef.name, tableDesc);
            catalog.oidToObject.set(tblDef.oid, { type: 'table', descriptor: tableDesc });
        }

        catalog.schemas.set(schemaDef.name, schemaDesc);
        catalog.oidToObject.set(schemaDef.oid, { type: 'schema', descriptor: schemaDesc });
    }
}

/**
 * Lazily stream rows for a virtual system table from live Catalog state.
 * Supports equality predicate hints for O(1) schema/table/OID pruning so
 * large catalogs never materialize O(T * C) intermediate arrays.
 *
 * @param {import('./Catalog.js').Catalog} catalog - Live catalog instance
 * @param {string} schemaName - Virtual schema name (`pg_catalog` or `information_schema`)
 * @param {string} tableName - Virtual table name
 * @param {Object} [hints={}] - Pushed-down equality predicate hints (column -> value)
 * @returns {AsyncGenerator<Array>} Stream of row value arrays
 */
export async function* streamVirtualTableRows(catalog, schemaName, tableName, hints = {}) {
    const key = `${schemaName}.${tableName}`;

    switch (key) {
        case 'pg_catalog.pg_namespace': {
            if (hints.oid !== undefined) {
                const obj = catalog.getObjectByOid(hints.oid);
                if (obj && obj.type === 'schema') {
                    const s = obj.descriptor;
                    if (hints.nspname === undefined || s.name === hints.nspname) {
                        yield [s.oid, s.name, 10, null];
                    }
                }
                return;
            }
            if (hints.nspname !== undefined) {
                const s = catalog.getSchema(hints.nspname);
                if (s) {
                    yield [s.oid, s.name, 10, null];
                }
                return;
            }
            for (const s of catalog.schemas.values()) {
                yield [s.oid, s.name, 10, null];
            }
            return;
        }

        case 'pg_catalog.pg_class': {
            if (hints.oid !== undefined) {
                const obj = catalog.getObjectByOid(hints.oid);
                if (obj && obj.type === 'table') {
                    const t = obj.descriptor;
                    const s = catalog.getSchema(t.schema ?? 'public');
                    if (s && _matchesClassHints(t.name, s.oid, 'r', hints)) {
                        yield _buildClassTableRow(catalog, s, t);
                    }
                } else if (obj && obj.type === 'view') {
                    const v = obj.descriptor;
                    const s = catalog.getSchema(v.schema ?? 'public');
                    if (s && _matchesClassHints(v.name, s.oid, 'v', hints)) {
                        yield _buildClassViewRow(s, v);
                    }
                } else if (obj && obj.type === 'index') {
                    const idx = obj.descriptor;
                    const s = catalog.getSchema(idx.schema ?? 'public');
                    if (s && _matchesClassHints(idx.name, s.oid, 'i', hints)) {
                        yield _buildClassIndexRow(s, idx);
                    }
                }
                return;
            }

            let schemasIter = catalog.schemas.values();
            if (hints.relnamespace !== undefined) {
                const nsObj = catalog.getObjectByOid(hints.relnamespace);
                schemasIter = (nsObj && nsObj.type === 'schema') ? [nsObj.descriptor] : [];
            }

            for (const s of schemasIter) {
                if (hints.relkind === undefined || hints.relkind === 'r') {
                    if (hints.relname !== undefined) {
                        const t = s.tables.get(hints.relname);
                        if (t) yield _buildClassTableRow(catalog, s, t);
                    } else {
                        for (const t of s.tables.values()) {
                            yield _buildClassTableRow(catalog, s, t);
                        }
                    }
                }
                if (hints.relkind === undefined || hints.relkind === 'v') {
                    if (hints.relname !== undefined) {
                        const v = s.views?.get(hints.relname);
                        if (v) yield _buildClassViewRow(s, v);
                    } else if (s.views) {
                        for (const v of s.views.values()) {
                            yield _buildClassViewRow(s, v);
                        }
                    }
                }
                if (hints.relkind === undefined || hints.relkind === 'i') {
                    for (const t of s.tables.values()) {
                        for (const idx of t.indexes.values()) {
                            if (hints.relname === undefined || idx.name === hints.relname) {
                                yield _buildClassIndexRow(s, idx);
                            }
                        }
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_attribute': {
            let tablesIter;
            if (hints.attrelid !== undefined) {
                const obj = catalog.getObjectByOid(hints.attrelid);
                tablesIter = (obj && (obj.type === 'table' || obj.type === 'view')) ? [obj.descriptor] : [];
            } else {
                tablesIter = _iterateAllTablesAndViews(catalog);
            }

            for (const table of tablesIter) {
                for (let i = 0; i < table.columns.length; i++) {
                    const col = table.columns[i];
                    if (hints.attname !== undefined && col.name !== hints.attname) continue;
                    const meta = SQL_TYPE_TO_PG_META.get(col.dataType?.toUpperCase()) ?? DEFAULT_PG_TYPE_META;
                    const typmod = col.maxLength ? col.maxLength + 4 : -1;
                    yield [
                        table.oid,
                        col.name,
                        meta.oid,
                        meta.typlen,
                        i + 1,
                        typmod,
                        Boolean(col.notNull || col.primaryKey),
                        Boolean(col.hasDefault),
                        false
                    ];
                }
            }
            return;
        }

        case 'pg_catalog.pg_tables': {
            let schemasIter = catalog.schemas.values();
            if (hints.schemaname !== undefined) {
                const s = catalog.getSchema(hints.schemaname);
                schemasIter = s ? [s] : [];
            }

            for (const s of schemasIter) {
                if (hints.tablename !== undefined) {
                    const t = s.tables.get(hints.tablename);
                    if (t) {
                        yield [s.name, t.name, 'postgres', null, t.indexes.size > 0, false, false, false];
                    }
                } else {
                    for (const t of s.tables.values()) {
                        yield [s.name, t.name, 'postgres', null, t.indexes.size > 0, false, false, false];
                    }
                }
            }
            return;
        }

        case 'pg_catalog.pg_index': {
            if (hints.indexrelid !== undefined) {
                const obj = catalog.getObjectByOid(hints.indexrelid);
                if (obj && obj.type === 'index') {
                    const idx = obj.descriptor;
                    const table = catalog.resolveTable(idx.schema ?? 'public', idx.tableName);
                    if (hints.indrelid === undefined || table?.oid === hints.indrelid) {
                        yield _buildPgIndexRow(idx, table);
                    }
                }
                return;
            }
            if (hints.indrelid !== undefined) {
                const obj = catalog.getObjectByOid(hints.indrelid);
                if (obj && obj.type === 'table') {
                    const table = obj.descriptor;
                    for (const idx of table.indexes.values()) {
                        yield _buildPgIndexRow(idx, table);
                    }
                }
                return;
            }
            for (const idx of catalog.indexes.values()) {
                const table = catalog.resolveTable(idx.schema ?? 'public', idx.tableName);
                yield _buildPgIndexRow(idx, table);
            }
            return;
        }

        case 'pg_catalog.pg_type': {
            for (const t of BUILTIN_TYPE_METADATA) {
                if (hints.oid !== undefined && t.oid !== hints.oid) continue;
                if (hints.typname !== undefined && t.typname !== hints.typname) continue;
                yield [t.oid, t.typname, PG_CATALOG_OID, t.typlen, 'b', t.typcategory, true, ',', 0];
            }
            return;
        }

        case 'information_schema.schemata': {
            if (hints.schema_name !== undefined) {
                const s = catalog.getSchema(hints.schema_name);
                if (s) {
                    yield ['relational', s.name, 'postgres'];
                }
                return;
            }
            for (const s of catalog.schemas.values()) {
                yield ['relational', s.name, 'postgres'];
            }
            return;
        }

        case 'information_schema.tables': {
            let schemasIter = catalog.schemas.values();
            if (hints.table_schema !== undefined) {
                const s = catalog.getSchema(hints.table_schema);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                if (hints.table_name !== undefined) {
                    const t = s.tables.get(hints.table_name);
                    if (t) {
                        yield ['relational', s.name, t.name, t.isVirtual ? 'VIEW' : 'BASE TABLE'];
                    }
                    const v = s.views?.get(hints.table_name);
                    if (v) {
                        yield ['relational', s.name, v.name, 'VIEW'];
                    }
                } else {
                    for (const t of s.tables.values()) {
                        yield ['relational', s.name, t.name, t.isVirtual ? 'VIEW' : 'BASE TABLE'];
                    }
                    if (s.views) {
                        for (const v of s.views.values()) {
                            yield ['relational', s.name, v.name, 'VIEW'];
                        }
                    }
                }
            }
            return;
        }

        case 'information_schema.columns': {
            let schemasIter = catalog.schemas.values();
            if (hints.table_schema !== undefined) {
                const s = catalog.getSchema(hints.table_schema);
                schemasIter = s ? [s] : [];
            }
            for (const s of schemasIter) {
                const tablesIter = hints.table_name !== undefined
                    ? (s.tables.has(hints.table_name) ? [s.tables.get(hints.table_name)] : [])
                    : s.tables.values();

                for (const t of tablesIter) {
                    for (let i = 0; i < t.columns.length; i++) {
                        const col = t.columns[i];
                        if (hints.column_name !== undefined && col.name !== hints.column_name) continue;
                        yield [
                            'relational',
                            s.name,
                            t.name,
                            col.name,
                            i + 1,
                            col.hasDefault ? formatDefaultExpr(col.defaultExpr) : null,
                            (col.notNull || col.primaryKey) ? 'NO' : 'YES',
                            col.dataType.toLowerCase(),
                            col.maxLength ?? null,
                            'NO',
                            'YES'
                        ];
                    }
                }

                if (s.views) {
                    const viewsIter = hints.table_name !== undefined
                        ? (s.views.has(hints.table_name) ? [s.views.get(hints.table_name)] : [])
                        : s.views.values();
                    for (const v of viewsIter) {
                        for (let i = 0; i < v.columns.length; i++) {
                            const col = v.columns[i];
                            if (hints.column_name !== undefined && col.name !== hints.column_name) continue;
                            yield [
                                'relational',
                                s.name,
                                v.name,
                                col.name,
                                i + 1,
                                null,
                                'YES',
                                col.dataType.toLowerCase(),
                                col.maxLength ?? null,
                                'NO',
                                'NO'
                            ];
                        }
                    }
                }
            }
            return;
        }

        default:
            throw new Error(`Unknown virtual system table: ${key}`);
    }
}

function* _iterateAllTablesAndViews(catalog) {
    for (const s of catalog.schemas.values()) {
        for (const t of s.tables.values()) {
            yield t;
        }
        if (s.views) {
            for (const v of s.views.values()) {
                yield v;
            }
        }
    }
}

function _buildClassViewRow(schema, view) {
    return [
        view.oid,
        view.name,
        schema.oid,
        'v',
        0,
        view.columns.length,
        false,
        true,
        'p',
        10
    ];
}

function _matchesClassHints(relname, relnamespace, relkind, hints) {
    if (hints.relname !== undefined && relname !== hints.relname) return false;
    if (hints.relnamespace !== undefined && relnamespace !== hints.relnamespace) return false;
    if (hints.relkind !== undefined && relkind !== hints.relkind) return false;
    return true;
}

function _buildClassTableRow(catalog, schema, table) {
    const rowCount = table.isVirtual ? 0 : catalog.getRowCount(`${schema.name}.${table.name}`);
    return [
        table.oid,
        table.name,
        schema.oid,
        'r',
        rowCount,
        table.columns.length,
        table.indexes.size > 0,
        true,
        'p',
        10
    ];
}

function _buildClassIndexRow(schema, index) {
    return [
        index.oid,
        index.name,
        schema.oid,
        'i',
        0,
        index.columns.length,
        false,
        true,
        'p',
        10
    ];
}

function _buildPgIndexRow(index, table) {
    const indkey = table
        ? index.columns.map(colName => {
            const idx = table.columns.findIndex(c => c.name === colName);
            return idx >= 0 ? idx + 1 : 0;
        }).join(' ')
        : '';
    const pkCols = table && typeof table.getPrimaryKeyColumns === 'function'
        ? table.getPrimaryKeyColumns()
        : (table?.primaryKey ? [table.primaryKey] : []);
    const isPrimary = Boolean(
        pkCols.length > 0 &&
        index.columns.length === pkCols.length &&
        pkCols.every((c, i) => index.columns[i] === c)
    );
    return [
        index.oid,
        table?.oid ?? null,
        index.columns.length,
        index.columns.length,
        Boolean(index.unique),
        isPrimary,
        true,
        indkey
    ];
}
