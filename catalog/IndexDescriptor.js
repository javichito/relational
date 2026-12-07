import { serializeDefaultExpr, deserializeDefaultExpr, formatDefaultExpr } from './ColumnDescriptor.js';
import { collectColumnRefsInExpr, renameColumnInExpr, renameTableInExpr } from './ExprAstUtils.js';

export const INDOPTION_DESC = 0x0001;
export const INDOPTION_NULLS_FIRST = 0x0002;
export const INDEX_KEY_ENCODING_V1 = 1;
export const INDEX_KEY_ENCODING_V2 = 2;

/**
 * Normalize index column names, per-column sort/null ordering options, and key encoding version
 * from either modern structured definitions or legacy string-only `columns` arrays.
 *
 * @param {Object} def - Index definition or descriptor
 * @returns {{ columns: string[], columnOptions: Array<{ direction: 'ASC'|'DESC', nullsOrder: 'FIRST'|'LAST' }>, encodingVersion: number }}
 */
export function normalizeIndexColumnDefinitions(def) {
    const rawCols = Array.isArray(def?.columns) ? def.columns : [];
    const hasObjectCols = rawCols.some(c => c !== null && typeof c === 'object');
    const explicitSpecs = Array.isArray(def?.columnOptions)
        ? def.columnOptions
        : (Array.isArray(def?.columnSpecs) ? def.columnSpecs : null);

    const hasV2Metadata = Number(def?.encodingVersion) >= INDEX_KEY_ENCODING_V2
        || explicitSpecs !== null
        || hasObjectCols;
    const encodingVersion = Number.isInteger(def?.encodingVersion)
        ? def.encodingVersion
        : (hasV2Metadata ? INDEX_KEY_ENCODING_V2 : INDEX_KEY_ENCODING_V1);

    const columns = [];
    const columnOptions = [];
    for (let i = 0; i < rawCols.length; i++) {
        const entry = rawCols[i];
        const isObj = entry !== null && typeof entry === 'object';
        const colName = isObj ? (entry.columnName ?? entry.name) : entry;
        columns.push(colName);

        const rawOpt = explicitSpecs?.[i] ?? (isObj ? entry : null);
        const dirRaw = String(rawOpt?.direction ?? rawOpt?.order ?? 'ASC').toUpperCase();
        const direction = dirRaw === 'DESC' ? 'DESC' : 'ASC';
        const defaultNulls = direction === 'DESC' ? 'FIRST' : 'LAST';
        const nullsRaw = rawOpt?.nullsOrder ? String(rawOpt.nullsOrder).toUpperCase() : defaultNulls;
        const nullsOrder = nullsRaw === 'FIRST' ? 'FIRST' : 'LAST';
        columnOptions.push(Object.freeze({ direction, nullsOrder }));
    }

    return { columns, columnOptions, encodingVersion };
}

/**
 * Return normalized sort direction, SQL null ordering, and effective on-disk storage null ordering
 * for column `colIndex` of `indexDef`. Legacy v1 indexes always stored NULLs first (`'!'`).
 *
 * @param {Object} indexDef - IndexDescriptor or plain index definition
 * @param {number} colIndex - Zero-based index column position
 * @returns {{ direction: 'ASC'|'DESC', nullsOrder: 'FIRST'|'LAST', effectiveStorageNullsOrder: 'FIRST'|'LAST' }}
 */
export function getIndexColumnOption(indexDef, colIndex) {
    const encodingVersion = Number.isInteger(indexDef?.encodingVersion)
        ? indexDef.encodingVersion
        : ((Array.isArray(indexDef?.columnOptions) || Array.isArray(indexDef?.columnSpecs))
            ? INDEX_KEY_ENCODING_V2
            : INDEX_KEY_ENCODING_V1);
    const rawOpt = indexDef?.columnOptions?.[colIndex] ?? indexDef?.columnSpecs?.[colIndex] ?? null;
    const dirRaw = String(rawOpt?.direction ?? rawOpt?.order ?? 'ASC').toUpperCase();
    const direction = dirRaw === 'DESC' ? 'DESC' : 'ASC';
    const defaultNulls = direction === 'DESC' ? 'FIRST' : 'LAST';
    const nullsRaw = rawOpt?.nullsOrder ? String(rawOpt.nullsOrder).toUpperCase() : defaultNulls;
    const nullsOrder = nullsRaw === 'FIRST' ? 'FIRST' : 'LAST';
    const effectiveStorageNullsOrder = encodingVersion >= INDEX_KEY_ENCODING_V2 ? nullsOrder : 'FIRST';
    return { direction, nullsOrder, effectiveStorageNullsOrder };
}

/**
 * Format a single indexed column specification using PostgreSQL's canonical display rules
 * (omitting default `ASC` and default `NULLS LAST` for `ASC` / `NULLS FIRST` for `DESC`).
 *
 * @param {Object} indexDef - IndexDescriptor or plain index definition
 * @param {number} colIndex - Zero-based index column position
 * @returns {string}
 */
export function formatIndexColumnDef(indexDef, colIndex) {
    const rawCol = indexDef?.columns?.[colIndex];
    const colName = (rawCol && typeof rawCol === 'object') ? (rawCol.columnName ?? rawCol.name) : rawCol;
    const exprSql = indexDef?.expressions?.[colIndex]?.sql;
    const itemSql = (colName !== null && colName !== undefined)
        ? String(colName)
        : (exprSql ? `(${exprSql})` : `expr_${colIndex}`);
    const { direction, nullsOrder } = getIndexColumnOption(indexDef, colIndex);
    if (direction === 'DESC') {
        return nullsOrder === 'LAST' ? `${itemSql} DESC NULLS LAST` : `${itemSql} DESC`;
    }
    return nullsOrder === 'FIRST' ? `${itemSql} NULLS FIRST` : itemSql;
}

/**
 * Format all indexed columns of `indexDef` as a comma-separated display string.
 *
 * @param {Object} indexDef - IndexDescriptor or plain index definition
 * @returns {string}
 */
export function formatIndexColumnsDisplay(indexDef) {
    const cols = indexDef?.columns || [];
    return cols.map((_, i) => formatIndexColumnDef(indexDef, i)).join(', ');
}

/**
 * Format the full PostgreSQL `CREATE [UNIQUE] INDEX ... USING btree (...)` DDL definition.
 *
 * @param {Object} indexDef - IndexDescriptor or plain index definition
 * @param {string|null} [schemaOverride=null] - Optional schema name override
 * @returns {string}
 */
export function formatCreateIndexDefSql(indexDef, schemaOverride = null) {
    const uniqueSql = indexDef.unique ? 'UNIQUE ' : '';
    const schemaName = schemaOverride ?? indexDef.schema ?? 'public';
    const colsSql = formatIndexColumnsDisplay(indexDef);
    const incCols = indexDef.includeColumns || [];
    const includeSql = incCols.length > 0 ? ` INCLUDE (${incCols.join(', ')})` : '';
    const whereSql = indexDef.whereClause?.sql ? ` WHERE ${indexDef.whereClause.sql}` : '';
    return `CREATE ${uniqueSql}INDEX ${indexDef.name} ON ${schemaName}.${indexDef.tableName} USING btree (${colsSql})${includeSql}${whereSql}`;
}

/**
 * Compute PostgreSQL `pg_index.indoption` bitmask array for `indexDef`.
 * Bit 0 (`0x0001`): `DESC`; bit 1 (`0x0002`): `NULLS FIRST`.
 *
 * @param {Object} indexDef - IndexDescriptor or plain index definition
 * @returns {number[]}
 */
export function getIndexIndoptionArray(indexDef) {
    const cols = indexDef?.columns || [];
    const out = [];
    for (let i = 0; i < cols.length; i++) {
        const { direction, nullsOrder } = getIndexColumnOption(indexDef, i);
        let flags = 0;
        if (direction === 'DESC') flags |= INDOPTION_DESC;
        if (nullsOrder === 'FIRST') flags |= INDOPTION_NULLS_FIRST;
        out.push(flags);
    }
    return out;
}

/**
 * Formats an index key item list + sort/null options + INCLUDE + WHERE predicate into canonical
 * PostgreSQL `CREATE [UNIQUE] INDEX ... ON schema.table USING btree (...)` SQL syntax.
 * @param {IndexDescriptor|Object} idx - Index descriptor or definition
 * @returns {string}
 */
export function formatIndexDefinition(idx) {
    return formatCreateIndexDefSql(idx);
}

/**
 * Checks whether an index references `columnName` in its key columns, INCLUDE columns,
 * expression items, or partial `WHERE` predicate.
 * @param {IndexDescriptor|Object} idx - Index descriptor
 * @param {string} columnName - Column name
 * @returns {boolean}
 */
export function indexReferencesColumn(idx, columnName) {
    if (!idx) return false;
    if ((idx.columns || []).includes(columnName) || (idx.includeColumns || []).includes(columnName)) {
        return true;
    }
    if (Array.isArray(idx.expressions)) {
        for (const expr of idx.expressions) {
            if (!expr) continue;
            if (collectColumnRefsInExpr(expr.ast).has(columnName) || collectColumnRefsInExpr(expr.bound).has(columnName)) {
                return true;
            }
        }
    }
    if (idx.whereClause) {
        if (
            collectColumnRefsInExpr(idx.whereClause.ast).has(columnName) ||
            collectColumnRefsInExpr(idx.whereClause.bound).has(columnName)
        ) {
            return true;
        }
    }
    return false;
}

/**
 * Rewrites column references inside an index JSON definition during `ALTER TABLE RENAME COLUMN`.
 * @param {Object} idxJson - Serialized/plain index definition object
 * @param {string} oldColumnName - Existing column name
 * @param {string} newColumnName - Target column name
 * @returns {Object} Updated index definition object
 */
export function renameColumnInIndexDef(idxJson, oldColumnName, newColumnName) {
    const next = {
        ...idxJson,
        columns: (idxJson.columns || []).map(c => (c === oldColumnName ? newColumnName : c)),
        includeColumns: (idxJson.includeColumns || []).map(c => (c === oldColumnName ? newColumnName : c))
    };
    if (Array.isArray(idxJson.expressions)) {
        next.expressions = idxJson.expressions.map(expr => {
            if (!expr) return null;
            const nextAst = renameColumnInExpr(expr.ast, oldColumnName, newColumnName);
            return {
                ...expr,
                ast: nextAst,
                bound: renameColumnInExpr(expr.bound, oldColumnName, newColumnName),
                sql: nextAst ? formatDefaultExpr(nextAst) : expr.sql
            };
        });
    }
    if (idxJson.whereClause) {
        const nextAst = renameColumnInExpr(idxJson.whereClause.ast, oldColumnName, newColumnName);
        next.whereClause = {
            ast: nextAst,
            bound: renameColumnInExpr(idxJson.whereClause.bound, oldColumnName, newColumnName),
            sql: nextAst ? formatDefaultExpr(nextAst) : idxJson.whereClause.sql
        };
    }
    return next;
}

/**
 * Rewrites table references inside an index JSON definition during `ALTER TABLE RENAME TO`.
 * @param {Object} idxJson - Serialized/plain index definition object
 * @param {string} oldTableName - Existing table name
 * @param {string} newTableName - Target table name
 * @returns {Object} Updated index definition object
 */
export function renameTableInIndexDef(idxJson, oldTableName, newTableName) {
    const next = { ...idxJson, tableName: newTableName };
    if (Array.isArray(idxJson.expressions)) {
        next.expressions = idxJson.expressions.map(expr => {
            if (!expr) return null;
            const nextAst = renameTableInExpr(expr.ast, oldTableName, newTableName);
            return {
                ...expr,
                ast: nextAst,
                bound: renameTableInExpr(expr.bound, oldTableName, newTableName),
                sql: nextAst ? formatDefaultExpr(nextAst) : expr.sql
            };
        });
    }
    if (idxJson.whereClause) {
        const nextAst = renameTableInExpr(idxJson.whereClause.ast, oldTableName, newTableName);
        next.whereClause = {
            ast: nextAst,
            bound: renameTableInExpr(idxJson.whereClause.bound, oldTableName, newTableName),
            sql: nextAst ? formatDefaultExpr(nextAst) : idxJson.whereClause.sql
        };
    }
    return next;
}

function deserializeExprSlot(slot) {
    if (!slot) return null;
    return {
        ...slot,
        ast: deserializeDefaultExpr(slot.ast),
        bound: deserializeDefaultExpr(slot.bound)
    };
}

function serializeExprSlot(slot) {
    if (!slot) return null;
    return {
        ...slot,
        ast: serializeDefaultExpr(slot.ast),
        bound: serializeDefaultExpr(slot.bound)
    };
}

/**
 * IndexDescriptor - Encapsulates index metadata.
 *
 * Immutable value object representing an index's schema definition,
 * supporting partial indexes (`whereClause`) and expression indexes (`expressions`).
 */
export class IndexDescriptor {
    /**
     * @param {Object} def - Index definition
     * @param {string} def.name - Index name
     * @param {string} def.tableName - Table this index belongs to
     * @param {(string|null|{ columnName: string, direction?: string, nullsOrder?: string })[]} def.columns - Indexed columns (`null` at expression positions)
     * @param {Array<{ direction?: string, nullsOrder?: string }>} [def.columnOptions] - Per-column sort and null options
     * @param {number} [def.encodingVersion] - Storage key encoding version (1 = legacy, 2 = ASC/DESC + NULLS FIRST/LAST)
     * @param {string[]} [def.includeColumns=[]] - INCLUDE columns (covering index)
     * @param {boolean} [def.unique=false] - UNIQUE constraint
     * @param {string} [def.schema='public'] - Schema name
     * @param {number|null} [def.oid=null] - Persistent object identifier
     * @param {Array<Object|null>|null} [def.expressions=null] - Per-position expression definitions
     * @param {Object|null} [def.whereClause=null] - Partial index predicate definition
     */
    constructor(def) {
        const { columns, columnOptions, encodingVersion } = normalizeIndexColumnDefinitions(def);
        this.name = def.name;
        this.tableName = def.tableName;
        this.columns = Object.freeze(columns);
        this.columnOptions = Object.freeze(columnOptions);
        this.encodingVersion = encodingVersion;
        this.includeColumns = Object.freeze([...(def.includeColumns || [])]);
        this.unique = def.unique ?? false;
        this.schema = def.schema ?? 'public';
        this.oid = def.oid ?? null;
        this.expressions = Array.isArray(def.expressions)
            ? Object.freeze(def.expressions.map(deserializeExprSlot))
            : null;
        this.whereClause = def.whereClause ? deserializeExprSlot(def.whereClause) : null;
        if (def.isUncommitted) {
            this.isUncommitted = true;
        }
        Object.freeze(this);
    }

    /**
     * Serializes this IndexDescriptor to a JSON-safe MANIFEST object.
     * @returns {Object}
     */
    toJSON() {
        const json = {
            name: this.name,
            tableName: this.tableName,
            columns: [...this.columns],
            includeColumns: [...this.includeColumns],
            unique: this.unique,
            schema: this.schema,
            oid: this.oid,
            ...(this.expressions ? { expressions: this.expressions.map(serializeExprSlot) } : {}),
            ...(this.whereClause ? { whereClause: serializeExprSlot(this.whereClause) } : {})
        };
        if (this.encodingVersion >= INDEX_KEY_ENCODING_V2) {
            json.encodingVersion = this.encodingVersion;
            json.columnOptions = this.columnOptions.map(opt => ({ ...opt }));
        }
        return json;
    }

    /**
     * Reconstructs an IndexDescriptor from a MANIFEST JSON object.
     * @param {Object} json
     * @returns {IndexDescriptor}
     */
    static fromJSON(json) {
        return new IndexDescriptor(json);
    }
}
