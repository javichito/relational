import ValidationError from './errors/ValidationError.js';
import * as TypeSystem from '../query-processor/binder/TypeSystem.js';
import { checkCancellation, checkCancellationAndYield } from './QueryCancellation.js';
import {
    ForeignKeyManager,
    areForeignKeyTypesCompatible,
    validateAndResolveForeignKeys
} from './ForeignKeyManager.js';
import {
    Decimal,
    encodeCompositePrimaryKey,
    fromStorageRow,
    isDecimal,
    serializeKeyValue,
    toStorageRow,
    validateAndCastValue
} from './ValueUtils.js';
import { evaluateColumnDefault, validateColumnDefaults } from './DefaultUtils.js';
import { enforceCheckConstraints, validateCheckConstraints } from './CheckConstraintUtils.js';
import evaluateExpression from './evaluateExpression.js';
import { ColumnDescriptor, serializeDefaultExpr } from '../catalog/ColumnDescriptor.js';
import { IndexDescriptor, indexReferencesColumn, renameColumnInIndexDef, renameTableInIndexDef } from '../catalog/IndexDescriptor.js';
import { TableDescriptor } from '../catalog/TableDescriptor.js';
import {
    collectColumnRefsInExpr,
    renameColumnInExpr,
    renameTableInExpr
} from '../catalog/ExprAstUtils.js';
import {
    cloneTableDescriptor,
    createOverlayFilteredLsm,
    createTransactionalCatalogView,
    getHiddenCommittedTables,
    validatePrimaryKeyColumnsAndRows
} from './TransactionCatalogOverlay.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { BindingContext } from '../query-processor/binder/BindingContext.js';
import parseSql from '../parser/index.js';
import { buildRowKey, buildRowScanRange } from '../storage/lsm/keyUtils.js';
import {
    encodeVersionedKey,
    MVCC_RANGE_END_SUFFIX,
    MVCC_TOMBSTONE
} from '../storage/lsm/mvccUtils.js';

const MIGRATION_CHUNK_SIZE = 1000;
const FK_VERIFIED_CACHE_LIMIT = 50000;

const SUPPORTED_PK_TYPES = new Set([
    'INTEGER', 'INT', 'SMALLINT', 'BIGINT',
    'TEXT', 'VARCHAR', 'CHAR',
    'NUMERIC', 'DECIMAL', 'REAL', 'DOUBLE PRECISION',
    'DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'BOOLEAN',
    'UUID', 'BYTEA', 'JSONB'
]);

/**
 * Validates and executes a crash-safe migration of a heap/UUID-keyed table to a
 * primary-key-ordered storage layout, updating any pre-existing secondary indexes
 * atomically via `UnifiedWal` before committing updated table constraints to `MANIFEST`.
 *
 * When invoked during crash recovery (`skipValidation = true`), skips pre-flight
 * constraint checks and idempotently migrates any remaining un-migrated rows whose
 * key differs from the target PK key before clearing the pending `ALTER_PK` marker.
 *
 * @param {Object} params
 * @param {import('../catalog/Catalog.js').Catalog} params.catalog
 * @param {import('../storage/lsm/LSMTree.js').LSMTree} params.lsm
 * @param {import('../storage/lsm/IndexManager.js').IndexManager} params.indexManager
 * @param {import('../storage/lsm/UnifiedWal.js').UnifiedWal} params.unifiedWal
 * @param {import('./TransactionManager.js').TransactionManager} params.txManager
 * @param {string} params.schemaName
 * @param {import('../catalog/TableDescriptor.js').TableDescriptor} params.table
 * @param {string[]} params.pkColumns
 * @param {string|null} [params.constraintName=null]
 * @param {boolean} [params.skipValidation=false]
 * @param {boolean} [params.deferCatalogCommit=false] - When true, stage migrated rows at `allocatedCommitTs` without mutating Catalog or publishing commitTs
 * @param {number|null} [params.allocatedCommitTs=null] - Pre-allocated commitTs when `deferCatalogCommit=true`
 */
export async function migrateTablePrimaryKey({
    catalog,
    lsm,
    indexManager,
    unifiedWal,
    txManager,
    schemaName,
    table,
    pkColumns,
    constraintName = null,
    skipValidation = false,
    deferCatalogCommit = false,
    allocatedCommitTs = null,
    session = null
}) {
    if (!Array.isArray(pkColumns) || pkColumns.length === 0) {
        throw new ValidationError('Primary key must specify at least one column', '42601');
    }

    const seenCols = new Set();
    const pkColIndices = [];
    const pkColDefs = [];

    for (const colName of pkColumns) {
        if (seenCols.has(colName)) {
            throw new ValidationError(`Duplicate column "${colName}" in primary key`, '42701');
        }
        seenCols.add(colName);
        const colIdx = table.columns.findIndex(c => c.name === colName);
        if (colIdx === -1) {
            throw new ValidationError(`Column "${colName}" named in key does not exist`, '42703');
        }
        const colDef = table.columns[colIdx];
        if (!SUPPORTED_PK_TYPES.has((colDef.dataType || 'TEXT').toUpperCase())) {
            throw new ValidationError(`Data type ${colDef.dataType} cannot be used as a primary key`, '42804');
        }
        pkColIndices.push(colIdx);
        pkColDefs.push(colDef);
    }

    if (!skipValidation) {
        const existingPk = table.getPrimaryKeyColumns();
        if (existingPk.length > 0) {
            throw new ValidationError(`Multiple primary keys for table "${table.name}" are not allowed`, '42P16');
        }
    }

    const readTs = txManager.lastCommittedTs;
    const { startKey, endKey } = buildRowScanRange(table.name, schemaName);

    // Pre-flight validation scans live committed rows BEFORE recording BEGIN_ALTER_PK
    // so any NULL or duplicate key error leaves catalog and storage completely untouched.
    let iterCount = 0;
    checkCancellation(session);
    if (!skipValidation) {
        const seenEncodedPks = new Set();
        for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
            if ((++iterCount & 0xff) === 0) {
                await checkCancellationAndYield(session, iterCount);
            }
            const row = fromStorageRow(entry.value);
            const pkValues = [];
            for (let i = 0; i < pkColIndices.length; i++) {
                const val = row[pkColIndices[i]];
                if (val === null || val === undefined) {
                    throw new ValidationError(
                        `column "${pkColumns[i]}" of relation "${table.name}" contains null values`,
                        '23502'
                    );
                }
                pkValues.push(val);
            }
            const encodedPk = encodeCompositePrimaryKey(pkValues, pkColDefs);
            if (seenEncodedPks.has(encodedPk)) {
                throw new ValidationError(
                    `could not create unique index "${constraintName || `${table.name}_pkey`}" — duplicate key value`,
                    '23505'
                );
            }
            seenEncodedPks.add(encodedPk);
        }

        if (!deferCatalogCommit) {
            await catalog.markAlterPkPending(schemaName, table.name, pkColumns, constraintName);
        }
    }

    // Allocate commitTs strictly above readTs so newly migrated keys written in chunk K
    // remain invisible to subsequent cursor scans at readTs during chunk K+1.
    const commitTs = allocatedCommitTs ?? await txManager.allocateCommitTs();
    let cursorKey = startKey;
    let wroteAnyBatch = false;

    while (cursorKey < endKey) {
        const chunkToMigrate = [];
        let lastVisitedKey = null;
        let reachedEnd = true;

        // Complete each bounded cursor scan before writing via multiLSMBatch so no
        // active memtable iterator stays open across memtable mutations.
        // eslint-disable-next-line no-await-in-loop
        for await (const entry of lsm.scanVersioned(cursorKey, endKey, readTs)) {
            if ((++iterCount & 0xff) === 0) {
                await checkCancellationAndYield(session, iterCount);
            }
            lastVisitedKey = entry.key;
            const runtimeRow = fromStorageRow(entry.value);
            const pkValues = pkColIndices.map(idx => runtimeRow[idx]);
            if (pkValues.some(v => v === null || v === undefined)) {
                throw new ValidationError(
                    `column "${pkColumns[0]}" of relation "${table.name}" contains null values`,
                    '23502'
                );
            }
            const newEncodedPk = encodeCompositePrimaryKey(pkValues, pkColDefs);
            const newLogicalKey = buildRowKey(table.name, newEncodedPk, schemaName);

            if (entry.key !== newLogicalKey) {
                const oldEncodedPk = entry.key.split(':').slice(2).join(':');
                chunkToMigrate.push({
                    oldLogicalKey: entry.key,
                    newLogicalKey,
                    oldEncodedPk,
                    newEncodedPk,
                    runtimeRow
                });
            }

            if (chunkToMigrate.length >= MIGRATION_CHUNK_SIZE) {
                reachedEnd = false;
                break;
            }
        }

        if (chunkToMigrate.length > 0) {
            const primaryBatch = [];
            const indexBatches = new Map();
            const tableIndexes = indexManager ? indexManager.getIndexesForTable(table.name, schemaName) : [];

            for (const item of chunkToMigrate) {
                primaryBatch.push({
                    type: 'put',
                    key: encodeVersionedKey(item.oldLogicalKey, commitTs),
                    value: MVCC_TOMBSTONE
                });
                primaryBatch.push({
                    type: 'put',
                    key: encodeVersionedKey(item.newLogicalKey, commitTs),
                    value: toStorageRow(item.runtimeRow)
                });

                for (const idx of tableIndexes) {
                    const entries = idx.buildUpdateEntries(
                        item.runtimeRow,
                        item.runtimeRow,
                        item.oldEncodedPk,
                        item.newEncodedPk,
                        table,
                        commitTs
                    );
                    if (entries.length === 0) continue;
                    const idxSchema = idx.indexDef.schema ?? schemaName;
                    const idxName = `idx:${idxSchema}.${idx.indexDef.name}`;
                    if (!indexBatches.has(idxName)) {
                        indexBatches.set(idxName, []);
                    }
                    indexBatches.get(idxName).push(...entries);
                }
            }

            const lsmBatches = new Map([['primary', primaryBatch], ...indexBatches.entries()]);
            // eslint-disable-next-line no-await-in-loop
            await unifiedWal.multiLSMBatch(lsmBatches);
            wroteAnyBatch = true;
        }

        if (reachedEnd || !lastVisitedKey) {
            break;
        }
        cursorKey = `${lastVisitedKey}${MVCC_RANGE_END_SUFFIX}`;
    }

    const constraintUpdate = {
        primaryKey: pkColumns.length === 1 ? pkColumns[0] : null,
        primaryKeyColumns: [...pkColumns],
        primaryKeyConstraintName: constraintName || `${table.name}_pkey`
    };

    if (deferCatalogCommit) {
        return {
            commitTs,
            wroteAnyBatch,
            constraintEdit: {
                type: 'UPDATE_TABLE_CONSTRAINTS',
                schema: schemaName,
                name: table.name,
                ...constraintUpdate
            }
        };
    }

    await catalog.updateTableConstraints(schemaName, table.name, constraintUpdate);

    if (wroteAnyBatch) {
        txManager.publishCommitTs(commitTs);
    }
    return { commitTs, wroteAnyBatch, constraintEdit: null };
}

/**
 * Validates that every existing committed row in `childTable` satisfies a newly added
 * `FOREIGN KEY` constraint before persisting the constraint to the catalog.
 *
 * @param {Object} params
 * @param {import('../catalog/Catalog.js').Catalog} params.catalog
 * @param {import('../storage/lsm/LSMTree.js').LSMTree} params.lsm
 * @param {import('../storage/lsm/IndexManager.js').IndexManager} params.indexManager
 * @param {string} params.childSchema
 * @param {import('../catalog/TableDescriptor.js').TableDescriptor} params.childTable
 * @param {Object} params.fk - Resolved foreign key descriptor
 * @param {number} [params.readTs=Infinity] - Snapshot timestamp to validate against
 */
export async function validateExistingForeignKeyRows({
    catalog,
    lsm,
    indexManager,
    childSchema,
    childTable,
    fk,
    readTs = Infinity,
    session = null
}) {
    const parentSchema = fk.refSchema ?? childSchema;
    const parentTable = catalog.resolveTable(parentSchema, fk.refTable);
    if (!parentTable) {
        throw new ValidationError(`Referenced table "${fk.refTable}" does not exist`, '42P01');
    }

    const fkColIndices = fk.columns.map(colName => childTable.columns.findIndex(c => c.name === colName));
    const verifiedKeys = new Set();
    const { startKey, endKey } = buildRowScanRange(childTable.name, childSchema);
    let iterCount = 0;
    checkCancellation(session);

    for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
        if ((++iterCount & 0xff) === 0) {
            await checkCancellationAndYield(session, iterCount);
        }
        const row = fromStorageRow(entry.value);
        const fkValues = fkColIndices.map(idx => row[idx]);
        if (fkValues.some(v => v === null || v === undefined)) {
            continue;
        }

        const cacheKey = serializeKeyValue(fkValues);
        if (verifiedKeys.has(cacheKey)) {
            continue;
        }

        const exists = await ForeignKeyManager._parentKeyExists({
            parentTable,
            parentSchema,
            refColumns: fk.refColumns,
            targetValues: fkValues,
            lsm,
            indexManager,
            readTs,
            overlay: null
        });
        if (!exists) {
            throw new ValidationError(
                `insert or update on table "${childTable.name}" violates foreign key constraint "${fk.name}": key (${fk.columns.join(', ')})=(${fkValues.join(', ')}) is not present in table "${parentTable.name}"`,
                '23503'
            );
        }

        if (verifiedKeys.size < FK_VERIFIED_CACHE_LIMIT) {
            verifiedKeys.add(cacheKey);
        }
    }
}

/**
 * Checks whether a SQL data type is permitted in a primary key column.
 * @param {string} dataType - Column SQL data type
 * @returns {boolean}
 */
export function isSupportedPkType(dataType) {
    if (!TypeSystem.isBuiltinType(dataType) && !TypeSystem.isArrayType(dataType)) {
        return true;
    }
    return SUPPORTED_PK_TYPES.has((dataType || 'TEXT').toUpperCase());
}

/**
 * Check whether two column-name lists contain the exact same set of distinct columns.
 * @param {string[]} colsA
 * @param {string[]} colsB
 * @returns {boolean}
 */
function columnsMatchAsSet(colsA, colsB) {
    if (!Array.isArray(colsA) || !Array.isArray(colsB) || colsA.length === 0 || colsA.length !== colsB.length) {
        return false;
    }
    const setA = new Set(colsA);
    if (setA.size !== colsA.length) {
        return false;
    }
    return colsB.every(c => setA.has(c));
}

/**
 * Recursively detects whether a bound expression tree contains a subquery.
 * @param {Object|null|undefined} node - Bound expression AST node
 * @returns {boolean}
 */
function containsBoundSubquery(node) {
    if (!node || typeof node !== 'object') return false;
    if (
        node.type === 'BoundScalarSubquery' ||
        node.type === 'BoundSubqueryExists' ||
        node.type === 'BoundSubqueryIn' ||
        node.type === 'BoundSubqueryAny' ||
        node.type === 'BoundSubqueryAll'
    ) {
        return true;
    }
    for (const val of Object.values(node)) {
        if (Array.isArray(val)) {
            if (val.some(item => containsBoundSubquery(item))) return true;
        } else if (val && typeof val === 'object') {
            if (containsBoundSubquery(val)) return true;
        }
    }
    return false;
}

/**
 * Recursively inspects a parsed query AST to detect whether it references `tableName`
 * and whether it contains any wildcard (`*`) projection.
 * @param {Object|null|undefined} node - Parsed SQL AST node
 * @param {string} tableName - Target table name
 * @returns {{ referencesTable: boolean, hasWildcard: boolean }}
 */
function inspectViewAstForTable(node, tableName) {
    let referencesTable = false;
    let hasWildcard = false;

    const walk = (n) => {
        if (!n || typeof n !== 'object') return;
        if (Array.isArray(n)) {
            for (const item of n) walk(item);
            return;
        }
        if (
            (n.type === 'TABLE_IDENTIFIER' || n.type === 'FROM_CLAUSE_TABLE') &&
            n.name === tableName
        ) {
            referencesTable = true;
        }
        if (n.table === tableName && (n.type === 'SCOPED_IDENTIFIER' || n.type === 'QUALIFIED_ASTERISK' || n.type === 'FROM_ITEM')) {
            referencesTable = true;
        }
        if (n.tableName === tableName) {
            referencesTable = true;
        }
        if (n.type === 'ASTERISK' || n.type === 'QUALIFIED_ASTERISK' || (n.type === 'SCOPED_IDENTIFIER' && n.attribute === '*')) {
            hasWildcard = true;
        }
        for (const val of Object.values(n)) {
            if (val && typeof val === 'object') {
                walk(val);
            }
        }
    };

    walk(node);
    return { referencesTable, hasWildcard };
}

/**
 * Finds all views across non-virtual schemas that depend on `(schemaName, tableName, columnName)`.
 * Uses a temporary catalog facade with `columnName` removed to test whether each referencing view
 * still binds cleanly.
 * @param {Object} catalog - Active catalog or transactional catalog view
 * @param {string} schemaName - Table schema name
 * @param {string} tableName - Table name
 * @param {string} columnName - Column name being dropped
 * @returns {Array<{ schemaName: string, viewName: string, view: Object }>}
 */
export function findDependentViewsForColumn(catalog, schemaName, tableName, columnName) {
    const dependents = [];
    const targetTable = catalog.resolveTable(schemaName, tableName);
    if (!targetTable) return dependents;

    const reducedTable = cloneTableDescriptor(targetTable);
    reducedTable.columns = reducedTable.columns.filter(c => c.name !== columnName);

    const catalogWithoutCol = Object.create(catalog);
    catalogWithoutCol.resolveTable = (s, t) => {
        if (s === schemaName && t === tableName) {
            return reducedTable;
        }
        return catalog.resolveTable(s, t);
    };
    catalogWithoutCol.resolveTableBySearchPath = (t, sp) => {
        const res = catalog.resolveTableBySearchPath(t, sp);
        if (res && res.schema === schemaName && res.table.name === tableName) {
            return { schema: res.schema, table: reducedTable };
        }
        return res;
    };
    catalogWithoutCol.getTable = (name) => {
        const res = catalog.getTable(name);
        if (res && (res.schema ?? 'public') === schemaName && res.name === tableName) {
            return reducedTable;
        }
        return res;
    };

    for (const [vSchemaName, schemaDesc] of catalog.schemas.entries()) {
        if (schemaDesc.isVirtual || !schemaDesc.views) continue;
        for (const [viewName, view] of schemaDesc.views.entries()) {
            if (!view?.querySql) continue;
            let parsed;
            try {
                parsed = parseSql(view.querySql);
            } catch {
                continue;
            }
            const { referencesTable, hasWildcard } = inspectViewAstForTable(parsed, tableName);
            if (!referencesTable) continue;
            if (hasWildcard) {
                dependents.push({ schemaName: vSchemaName, viewName, view });
                continue;
            }
            try {
                const binder = new Binder(catalogWithoutCol, [vSchemaName, 'public']);
                binder.bind(parsed);
            } catch {
                dependents.push({ schemaName: vSchemaName, viewName, view });
            }
        }
    }

    return dependents;
}

/**
 * Collects all objects (PK, outgoing/incoming FKs, indexes, CHECK constraints, views)
 * that depend on a column of `(schemaName, table)`.
 * @param {Object} catalog - Active catalog or transactional catalog view
 * @param {string} schemaName - Table schema name
 * @param {TableDescriptor} table - Target table descriptor
 * @param {string} columnName - Column name
 * @returns {{ isPrimaryKey: boolean, outgoingFks: Array<Object>, incomingFks: Array<{ childSchema: string, childTable: TableDescriptor, fk: Object }>, indexes: Array<IndexDescriptor>, checkConstraints: Array<Object>, views: Array<{ schemaName: string, viewName: string, view: Object }> }}
 */
export function findColumnDependencies(catalog, schemaName, table, columnName) {
    const isPrimaryKey = table.getPrimaryKeyColumns().includes(columnName);
    const outgoingFks = (table.foreignKeys || []).filter(fk => fk.columns.includes(columnName));
    const incomingFks = [];
    for (const [otherSchemaName, schemaDesc] of catalog.schemas.entries()) {
        if (schemaDesc.isVirtual) continue;
        for (const otherTable of schemaDesc.tables.values()) {
            for (const fk of otherTable.foreignKeys || []) {
                if ((fk.refSchema ?? otherSchemaName) === schemaName && fk.refTable === table.name && fk.refColumns.includes(columnName)) {
                    incomingFks.push({ childSchema: otherSchemaName, childTable: otherTable, fk });
                }
            }
        }
    }
    const indexes = [...table.indexes.values()].filter(
        idx => indexReferencesColumn(idx, columnName)
    );
    const checkConstraints = (table.checkConstraints || []).filter(
        cc => collectColumnRefsInExpr(cc.expression).has(columnName)
    );
    const views = findDependentViewsForColumn(catalog, schemaName, table.name, columnName);

    return { isPrimaryKey, outgoingFks, incomingFks, indexes, checkConstraints, views };
}

/**
 * Looks up a named constraint (CHECK, FOREIGN KEY, UNIQUE, or PRIMARY KEY) on `table`.
 * @param {TableDescriptor} table - Target table descriptor
 * @param {string} constraintName - Constraint name
 * @returns {{ type: 'CHECK'|'FOREIGN_KEY'|'UNIQUE'|'PRIMARY_KEY', constraint: Object }|null}
 */
export function findConstraintByName(table, constraintName) {
    const chk = (table.checkConstraints || []).find(cc => cc.name === constraintName);
    if (chk) {
        return { type: 'CHECK', constraint: chk };
    }
    const fk = (table.foreignKeys || []).find(f => f.name === constraintName);
    if (fk) {
        return { type: 'FOREIGN_KEY', constraint: fk };
    }
    const idx = table.indexes?.get(constraintName);
    if (idx && idx.unique) {
        return { type: 'UNIQUE', constraint: idx };
    }
    const pkCols = table.getPrimaryKeyColumns();
    if (pkCols.length > 0 && (table.primaryKeyConstraintName || `${table.name}_pkey`) === constraintName) {
        return {
            type: 'PRIMARY_KEY',
            constraint: { name: constraintName, columns: pkCols }
        };
    }
    return null;
}

/**
 * Finds all foreign keys across all tables that rely on a PRIMARY KEY or UNIQUE constraint
 * being dropped and would no longer have a covering unique constraint once it is removed.
 * @param {Object} catalog - Active catalog or transactional catalog view
 * @param {string} schemaName - Table schema name
 * @param {TableDescriptor} table - Target table descriptor
 * @param {string[]} droppedColumns - Columns of the constraint being dropped
 * @param {'PRIMARY_KEY'|'UNIQUE'} droppedType - Constraint type being dropped
 * @param {string} droppedConstraintName - Constraint name being dropped
 * @returns {Array<{ childSchema: string, childTable: TableDescriptor, fk: Object }>}
 */
export function findDependentFksForUniqueOrPk(catalog, schemaName, table, droppedColumns, droppedType, droppedConstraintName) {
    const remainingUniqueSets = [];
    if (droppedType !== 'PRIMARY_KEY') {
        const pkCols = table.getPrimaryKeyColumns();
        if (pkCols.length > 0) {
            remainingUniqueSets.push(pkCols);
        }
    }
    for (const idx of table.indexes.values()) {
        if (idx.unique && !(droppedType === 'UNIQUE' && idx.name === droppedConstraintName)) {
            remainingUniqueSets.push([...idx.columns]);
        }
    }

    const dependents = [];
    for (const [otherSchemaName, schemaDesc] of catalog.schemas.entries()) {
        if (schemaDesc.isVirtual) continue;
        for (const otherTable of schemaDesc.tables.values()) {
            for (const fk of otherTable.foreignKeys || []) {
                if ((fk.refSchema ?? otherSchemaName) !== schemaName || fk.refTable !== table.name) {
                    continue;
                }
                if (!columnsMatchAsSet(fk.refColumns, droppedColumns)) {
                    continue;
                }
                const stillCovered = remainingUniqueSets.some(cols => columnsMatchAsSet(fk.refColumns, cols));
                if (!stillCovered) {
                    dependents.push({ childSchema: otherSchemaName, childTable: otherTable, fk });
                }
            }
        }
    }
    return dependents;
}

/**
 * Generates a unique default CHECK constraint name for `table`.
 * @param {TableDescriptor} table - Target table descriptor
 * @param {string|null} [colName=null] - Optional column name for inline column CHECK
 * @returns {string}
 */
export function generateCheckConstraintName(table, colName = null) {
    const base = colName ? `${table.name}_${colName}_check` : `${table.name}_check`;
    const existing = new Set([
        ...(table.checkConstraints || []).map(c => c.name),
        ...(table.foreignKeys || []).map(f => f.name),
        ...[...(table.indexes?.keys() || [])],
        ...(table.primaryKeyConstraintName ? [table.primaryKeyConstraintName] : [])
    ]);
    if (!existing.has(base)) return base;
    let n = 1;
    while (existing.has(`${base}${n}`)) {
        n += 1;
    }
    return `${base}${n}`;
}

/**
 * Ensures `constraintName` does not collide with an existing constraint on `table`.
 * @param {TableDescriptor} table - Target table descriptor
 * @param {string} constraintName - Candidate constraint name
 */
function assertConstraintNameAvailable(table, constraintName) {
    if (!constraintName) return;
    if (findConstraintByName(table, constraintName)) {
        throw new ValidationError(
            `constraint "${constraintName}" for relation "${table.name}" already exists`,
            '42710'
        );
    }
}

/**
 * Collects all MVCC-visible rows for `(schemaName, tableName)` merging filtered disk storage
 * with `writeOverlay`.
 * @param {Object} params
 * @param {Object} params.lsm - Base primary LSMTree
 * @param {string} params.schemaName - Schema name
 * @param {string} params.tableName - Table name
 * @param {number} params.readTs - MVCC read timestamp
 * @param {Map<string, Object>|null} params.writeOverlay - Active transaction write overlay
 * @param {Object|null} params.catalogOverlay - Active transaction catalog overlay
 * @returns {Promise<Array<{ key: string, encodedPk: string, row: Array<*>, txId: number|null, fromOverlay: boolean }>>}
 */
export async function collectVisibleRowsFromOverlayAndLsm({
    lsm,
    schemaName,
    tableName,
    readTs,
    writeOverlay,
    catalogOverlay,
    session = null
}) {
    const hiddenTables = getHiddenCommittedTables(catalogOverlay);
    const effectiveLsm = hiddenTables.size > 0 ? createOverlayFilteredLsm(lsm, hiddenTables) : lsm;

    const overlayForTable = new Map();
    if (writeOverlay && writeOverlay.size > 0) {
        for (const [storageKey, entry] of writeOverlay.entries()) {
            if (entry.schemaName === schemaName && entry.tableName === tableName) {
                overlayForTable.set(storageKey, entry);
            }
        }
    }

    const { startKey, endKey } = buildRowScanRange(tableName, schemaName);
    const rows = [];
    let iterCount = 0;
    checkCancellation(session);

    for await (const entry of effectiveLsm.scanVersioned(startKey, endKey, readTs)) {
        if ((++iterCount & 0xff) === 0) {
            await checkCancellationAndYield(session, iterCount);
        }
        if (overlayForTable.has(entry.key)) {
            continue;
        }
        rows.push({
            key: entry.key,
            encodedPk: entry.key.split(':').slice(2).join(':'),
            row: fromStorageRow(entry.value),
            txId: entry.txId,
            fromOverlay: false
        });
    }

    for (const [storageKey, entry] of overlayForTable.entries()) {
        if (entry.type === 'put') {
            rows.push({
                key: storageKey,
                encodedPk: entry.encodedPk,
                row: [...entry.row],
                txId: entry.baseTxId ?? null,
                fromOverlay: true
            });
        }
    }

    return rows;
}

/**
 * Re-keys all staged rows for `(schemaName, tableName)` in `writeOverlay` after a PK addition
 * or PK column type change.
 * @param {Map<string, Object>} writeOverlay - Active transaction write overlay
 * @param {string} schemaName - Schema name
 * @param {string} tableName - Table name
 * @param {number[]} pkColIndices - Column indices forming the PK
 * @param {Array<ColumnDescriptor>} pkColDefs - Column descriptors for the PK
 * @param {boolean} markAsNew - Whether re-keyed entries should be flagged `isNew: true`
 */
function rekeyWriteOverlayRows(writeOverlay, schemaName, tableName, pkColIndices, pkColDefs, markAsNew) {
    if (!writeOverlay || writeOverlay.size === 0) return;
    const toRekey = [];
    for (const [oldKey, entry] of writeOverlay.entries()) {
        if (entry.schemaName === schemaName && entry.tableName === tableName) {
            toRekey.push([oldKey, entry]);
        }
    }
    for (const [oldKey] of toRekey) {
        writeOverlay.delete(oldKey);
    }
    for (const [oldKey, entry] of toRekey) {
        const targetRow = entry.type === 'put' ? entry.row : entry.baseRow;
        if (!targetRow) {
            writeOverlay.set(oldKey, entry);
            continue;
        }
        const pkVals = pkColIndices.map(i => targetRow[i]);
        if (pkVals.some(v => v === null || v === undefined)) {
            writeOverlay.set(oldKey, entry);
            continue;
        }
        const newEncodedPk = encodeCompositePrimaryKey(pkVals, pkColDefs);
        const newKey = buildRowKey(tableName, newEncodedPk, schemaName);
        writeOverlay.set(newKey, {
            ...entry,
            encodedPk: newEncodedPk,
            isNew: markAsNew ? true : entry.isNew,
            baseKey: markAsNew ? null : (entry.baseKey ?? (entry.isNew ? null : oldKey))
        });
    }
}

/**
 * Applies a sequence of parsed `ALTER TABLE` actions atomically onto a transaction's
 * `(catalogOverlay, viewOverlay, writeOverlay)`. Used both inside explicit `BEGIN ... COMMIT`
 * transactions and inside autocommit single/multi-action `ALTER TABLE` statements.
 *
 * @param {Object} params
 * @param {Array<Object>} params.actions - Parsed ALTER TABLE action list
 * @param {string} params.schemaName - Target table schema name
 * @param {string} params.tableName - Initial target table name
 * @param {import('../catalog/Catalog.js').Catalog} params.baseCatalog - Live committed catalog
 * @param {Object} params.catalogOverlay - Mutable catalog overlay
 * @param {Map<string, Object>} params.viewOverlay - Mutable view overlay
 * @param {Map<string, Object>} params.writeOverlay - Mutable row write overlay
 * @param {import('../storage/lsm/LSMTree.js').LSMTree} params.lsm - Base primary LSMTree
 * @param {number} params.readTs - MVCC snapshot timestamp
 * @param {string[]} params.searchPath - Active session search path
 * @param {Object|null} params.session - Active client session
 * @param {string} params.currentUser - Active effective role name
 * @param {Object} params.databaseManager - DatabaseManager for role/privilege lookups
 * @param {Object} params.accessControl - Access control helper callbacks
 * @returns {Promise<{ finalTableName: string, opsAdded: number }>}
 */
export async function applyAlterTableActionsToOverlay({
    actions,
    schemaName,
    tableName,
    baseCatalog,
    catalogOverlay,
    viewOverlay,
    writeOverlay,
    lsm,
    readTs,
    searchPath,
    session,
    currentUser,
    databaseManager,
    accessControl
}) {
    const {
        assertSchemaPrivilege,
        assertRelationPrivilege,
        isSuperuser,
        isMemberOf
    } = accessControl;

    let currentTableName = tableName;
    const startOpsLen = catalogOverlay.ops.length;

    const collectVisibleRows = (params) => collectVisibleRowsFromOverlayAndLsm({ ...params, session });

    const getEffectiveCatalog = () => createTransactionalCatalogView(baseCatalog, catalogOverlay, viewOverlay);

    /**
     * Marks all currently surviving committed indexes on `(schemaName, tblName)` as `op: 'alter'`
     * in `catalogOverlay.indexes` so the optimizer skips stale committed index LSMs during the tx
     * and `COMMIT` syncs them atomically when `needsRebuild` is set.
     */
    const markTableIndexesAltered = (effCatalog, tblName, { needsRebuild = false, transform = null } = {}) => {
        const tbl = effCatalog.resolveTable(schemaName, tblName);
        if (!tbl) return;
        for (const idx of tbl.indexes.values()) {
            const idxSchema = idx.schema ?? schemaName;
            const iKey = `${idxSchema}.${idx.name}`;
            const prevIdx = catalogOverlay.indexes.get(iKey);
            const nextDef = transform ? transform(idx) : idx.toJSON();
            const nextDesc = new IndexDescriptor({ ...nextDef, isUncommitted: true });
            if (prevIdx?.op === 'create') {
                catalogOverlay.indexes.set(iKey, {
                    op: 'create',
                    schemaName: idxSchema,
                    indexName: idx.name,
                    descriptor: nextDesc
                });
            } else if (baseCatalog.resolveIndex(idxSchema, idx.name)) {
                catalogOverlay.indexes.set(iKey, {
                    op: 'alter',
                    schemaName: idxSchema,
                    indexName: idx.name,
                    descriptor: nextDesc,
                    needsRebuild: Boolean(prevIdx?.needsRebuild || needsRebuild)
                });
            }
        }
    };

    /**
     * Materializes all visible rows of `(schemaName, tblName)` into `writeOverlay` so subsequent
     * row transformations, queries, DML, and savepoint rollbacks operate on a self-contained row set.
     */
    const materializeRowsForRewrite = async (effCatalog, tblName, { rebuildIndexes = true } = {}) => {
        const qKey = `${schemaName}.${tblName}`;
        const visibleRows = await collectVisibleRows({
            lsm,
            schemaName,
            tableName: tblName,
            readTs,
            writeOverlay,
            catalogOverlay
        });
        const prevEntry = catalogOverlay.tables.get(qKey);
        const createdInTx = Boolean(prevEntry?.createdInTx);
        const isCommittedTable = Boolean(baseCatalog.resolveTable(schemaName, tblName)) && !createdInTx;

        // Clear any old writeOverlay entries for this table (including tombstones) before rewriting live rows
        for (const [k, entry] of writeOverlay.entries()) {
            if (entry.schemaName === schemaName && entry.tableName === tblName) {
                writeOverlay.delete(k);
            }
        }

        if (isCommittedTable && !catalogOverlay.droppedCommittedTables.has(qKey)) {
            catalogOverlay.rewrittenCommittedTables.add(qKey);
        }

        if (rebuildIndexes) {
            markTableIndexesAltered(effCatalog, tblName, { needsRebuild: isCommittedTable });
        }

        const materialized = [];
        for (const item of visibleRows) {
            const rowCopy = [...item.row];
            writeOverlay.set(item.key, {
                type: 'put',
                schemaName,
                tableName: tblName,
                encodedPk: item.encodedPk,
                row: rowCopy,
                baseRow: null,
                baseTxId: null,
                isNew: true,
                fromAlterRewrite: true
            });
            materialized.push({
                key: item.key,
                encodedPk: item.encodedPk,
                row: rowCopy
            });
        }
        return materialized;
    };

    /**
     * Persists a mutated `TableDescriptor` clone back into `catalogOverlay.tables`.
     */
    const storeTableInOverlay = (tblSchema, tblName, descriptor) => {
        const qKey = `${tblSchema}.${tblName}`;
        const prev = catalogOverlay.tables.get(qKey);
        catalogOverlay.tables.set(qKey, {
            op: prev?.op === 'create' ? 'create' : 'alter',
            schemaName: tblSchema,
            tableName: tblName,
            descriptor,
            createdInTx: Boolean(prev?.createdInTx)
        });
    };

    const applySingleAction = async (action) => {
        const effCatalog = getEffectiveCatalog();
        const effTables = effCatalog.getTablesView();
        const table = effCatalog.resolveTable(schemaName, currentTableName);
        if (!table) {
            throw new ValidationError(`Table ${schemaName}.${currentTableName} doesn't exist`, '42P01');
        }
        const qKey = `${schemaName}.${currentTableName}`;
        const prevEntry = catalogOverlay.tables.get(qKey);
        const createdInTx = Boolean(prevEntry?.createdInTx);

        if (action.type === 'OWNER_TO') {
            if (!databaseManager.getRole(action.owner)) {
                throw new ValidationError(`Role "${action.owner}" does not exist`, '42704');
            }
            if (!isSuperuser(databaseManager, currentUser)) {
                if (!isMemberOf(databaseManager, currentUser, action.owner)) {
                    throw new ValidationError(`must be member of role "${action.owner}"`, '42501');
                }
                const schemaDesc = effCatalog.getSchema(schemaName);
                assertSchemaPrivilege(databaseManager, schemaDesc, currentUser, 'CREATE');
            }
            const cloned = cloneTableDescriptor(table);
            cloned.owner = action.owner;
            storeTableInOverlay(schemaName, currentTableName, cloned);
            catalogOverlay.ops.push({
                type: 'ALTER_TABLE_OWNER',
                schemaName,
                tableName: currentTableName,
                owner: action.owner
            });
            return;
        }

        if (action.type === 'ADD_PRIMARY_KEY') {
            for (const colName of action.columns) {
                const colDef = table.getColumn(colName);
                if (colDef && !isSupportedPkType(colDef.dataType)) {
                    throw new ValidationError(`Data type ${colDef.dataType} cannot be used as a primary key`, '42804');
                }
            }
            const visibleRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: currentTableName,
                readTs,
                writeOverlay,
                catalogOverlay
            });
            const { pkColIndices, pkColDefs } = validatePrimaryKeyColumnsAndRows({
                table,
                pkColumns: action.columns,
                constraintName: action.constraintName,
                rows: visibleRows
            });

            const pkColSet = new Set(action.columns);
            const updatedCols = table.columns.map(c => new ColumnDescriptor({
                ...c.toJSON(),
                primaryKey: pkColSet.has(c.name) ? true : c.primaryKey,
                notNull: pkColSet.has(c.name) ? true : c.notNull
            }));
            const newTable = new TableDescriptor(
                table.name,
                updatedCols,
                action.columns.length === 1 ? action.columns[0] : null,
                schemaName,
                table.oid,
                false,
                {
                    primaryKeyColumns: [...action.columns],
                    primaryKeyConstraintName: action.constraintName || `${table.name}_pkey`,
                    foreignKeys: table.foreignKeys || [],
                    checkConstraints: table.checkConstraints || [],
                    owner: table.owner,
                    acl: table.acl,
                    grantOptions: table.grantOptions
                }
            );
            const alreadyMaterialized = createdInTx || catalogOverlay.rewrittenCommittedTables.has(qKey);
            newTable.hasUncommittedPk = !alreadyMaterialized;
            rekeyWriteOverlayRows(writeOverlay, schemaName, currentTableName, pkColIndices, pkColDefs, alreadyMaterialized);
            storeTableInOverlay(schemaName, currentTableName, newTable);
            catalogOverlay.ops.push({
                type: 'ALTER_TABLE_ADD_PK',
                schemaName,
                tableName: currentTableName,
                columns: [...action.columns],
                constraintName: action.constraintName || null,
                ...(alreadyMaterialized && { skipPkMigration: true })
            });
            return;
        }

        if (action.type === 'ADD_FOREIGN_KEY') {
            const fkDef = {
                ...action.constraint,
                name: action.constraint.name || `${currentTableName}_${action.constraint.columns.join('_')}_fkey`
            };
            assertConstraintNameAvailable(table, fkDef.name);
            const [resolvedFk] = validateAndResolveForeignKeys({
                catalog: effCatalog,
                targetSchema: schemaName,
                tableName: table.name,
                columns: table.columns,
                primaryKeyColumns: table.getPrimaryKeyColumns(),
                uniqueConstraints: effCatalog.getIndexesForTable(table.name, schemaName)
                    .filter(i => i.unique)
                    .map(i => ({ columns: i.columns })),
                foreignKeys: [fkDef],
                searchPath
            });
            const refSchemaDesc = effCatalog.getSchema(resolvedFk.refSchema);
            if (refSchemaDesc) {
                assertSchemaPrivilege(databaseManager, refSchemaDesc, currentUser, 'USAGE');
            }
            const refTableDesc = effCatalog.resolveTable(resolvedFk.refSchema, resolvedFk.refTable);
            if (refTableDesc) {
                assertRelationPrivilege(databaseManager, refTableDesc, currentUser, 'REFERENCES');
            }

            const tempTable = cloneTableDescriptor(table);
            tempTable.foreignKeys = [...(tempTable.foreignKeys || []), resolvedFk];
            const hiddenTables = getHiddenCommittedTables(catalogOverlay);
            const effectiveLsm = hiddenTables.size > 0 ? createOverlayFilteredLsm(lsm, hiddenTables) : lsm;
            const visibleChildRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: table.name,
                readTs,
                writeOverlay,
                catalogOverlay
            });
            for (const item of visibleChildRows) {
                // eslint-disable-next-line no-await-in-loop
                await ForeignKeyManager.validateChildRow({
                    childTable: tempTable,
                    childSchema: schemaName,
                    childRow: item.row,
                    catalog: effCatalog,
                    lsm: effectiveLsm,
                    indexManager: null,
                    readTs,
                    overlay: writeOverlay,
                    constraintFilter: new Set([String(resolvedFk.name || '').toLowerCase()])
                });
            }

            storeTableInOverlay(schemaName, currentTableName, tempTable);
            catalogOverlay.ops.push({
                type: 'ALTER_TABLE_ADD_FK',
                schemaName,
                tableName: currentTableName,
                constraint: fkDef,
                searchPath: [...searchPath]
            });
            return;
        }

        if (action.type === 'ADD_UNIQUE') {
            if (!Array.isArray(action.columns) || action.columns.length === 0) {
                throw new ValidationError('UNIQUE constraint must specify at least one column', '42601');
            }
            const seenCols = new Set();
            const colIndices = [];
            for (const colName of action.columns) {
                if (seenCols.has(colName)) {
                    throw new ValidationError(`column "${colName}" appears twice in unique constraint`, '42701');
                }
                seenCols.add(colName);
                const idx = table.columns.findIndex(c => c.name === colName);
                if (idx === -1) {
                    throw new ValidationError(`column "${colName}" named in key does not exist`, '42703');
                }
                colIndices.push(idx);
            }

            const constraintName = action.constraintName || `${table.name}_${action.columns.join('_')}_key`;
            assertConstraintNameAvailable(table, constraintName);
            if (effCatalog.hasIndex(constraintName, schemaName)) {
                throw new ValidationError(`relation "${constraintName}" already exists`, '42P07');
            }

            const visibleRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: table.name,
                readTs,
                writeOverlay,
                catalogOverlay
            });
            const seenKeys = new Set();
            for (const item of visibleRows) {
                const vals = colIndices.map(i => item.row[i]);
                if (vals.some(v => v === null || v === undefined)) continue;
                const serialized = serializeKeyValue(vals);
                if (seenKeys.has(serialized)) {
                    throw new ValidationError(
                        `could not create unique index "${constraintName}" — duplicate key value`,
                        '23505'
                    );
                }
                seenKeys.add(serialized);
            }

            const idxDef = {
                name: constraintName,
                tableName: table.name,
                schema: schemaName,
                columns: [...action.columns],
                includeColumns: [],
                unique: true,
                encodingVersion: 2
            };
            catalogOverlay.indexes.set(`${schemaName}.${constraintName}`, {
                op: 'create',
                schemaName,
                indexName: constraintName,
                descriptor: new IndexDescriptor({ ...idxDef, isUncommitted: true })
            });
            catalogOverlay.ops.push({
                type: 'CREATE_INDEX',
                schemaName,
                tableName: idxDef.tableName,
                indexName: idxDef.name,
                indexDef: idxDef
            });
            return;
        }

        if (action.type === 'ADD_CHECK') {
            const constraintName = action.constraintName || generateCheckConstraintName(table);
            assertConstraintNameAvailable(table, constraintName);
            const checkObj = { name: constraintName, expression: action.expression };
            validateCheckConstraints([checkObj], table.name, schemaName, table.columns, effCatalog);

            const tempTableForCheck = new TableDescriptor(
                table.name,
                table.columns,
                table.primaryKey,
                schemaName,
                table.oid,
                false,
                { checkConstraints: [checkObj] }
            );
            const visibleRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: table.name,
                readTs,
                writeOverlay,
                catalogOverlay
            });
            for (const item of visibleRows) {
                try {
                    enforceCheckConstraints(tempTableForCheck, item.row, effTables, session, effCatalog);
                } catch (err) {
                    if (err.sqlState === '23514') {
                        throw new ValidationError(
                            `check constraint "${constraintName}" of relation "${table.name}" is violated by some row`,
                            '23514'
                        );
                    }
                    throw err;
                }
            }

            const cloned = cloneTableDescriptor(table);
            cloned.checkConstraints = [...(cloned.checkConstraints || []), checkObj];
            storeTableInOverlay(schemaName, currentTableName, cloned);
            catalogOverlay.ops.push({
                type: 'ALTER_ADD_CONSTRAINT',
                schemaName,
                tableName: currentTableName,
                constraintType: 'CHECK',
                constraint: {
                    name: constraintName,
                    expression: serializeDefaultExpr(action.expression)
                }
            });
            return;
        }

        if (action.type === 'DROP_CONSTRAINT') {
            const found = findConstraintByName(table, action.constraintName);
            if (!found) {
                if (action.ifExists) {
                    return;
                }
                throw new ValidationError(
                    `constraint "${action.constraintName}" of relation "${table.name}" does not exist`,
                    '42704'
                );
            }

            if (found.type === 'PRIMARY_KEY' || found.type === 'UNIQUE') {
                const cols = found.type === 'PRIMARY_KEY'
                    ? table.getPrimaryKeyColumns()
                    : [...found.constraint.columns];
                const depFks = findDependentFksForUniqueOrPk(
                    effCatalog,
                    schemaName,
                    table,
                    cols,
                    found.type,
                    action.constraintName
                );
                if (depFks.length > 0 && !action.cascade) {
                    const depNames = [...new Set(depFks.map(d => d.fk.name))].join(', ');
                    throw new ValidationError(
                        `cannot drop constraint "${action.constraintName}" on table "${table.name}" because constraint(s) ${depNames} depend on it`,
                        '2BP01'
                    );
                }
                for (const dep of depFks) {
                    const latestChild = getEffectiveCatalog().resolveTable(dep.childSchema, dep.childTable.name);
                    if (!latestChild) continue;
                    const childClone = cloneTableDescriptor(latestChild);
                    childClone.foreignKeys = (childClone.foreignKeys || []).filter(f => f.name !== dep.fk.name);
                    storeTableInOverlay(dep.childSchema, dep.childTable.name, childClone);
                    catalogOverlay.ops.push({
                        type: 'ALTER_DROP_CONSTRAINT',
                        schemaName: dep.childSchema,
                        tableName: dep.childTable.name,
                        constraintName: dep.fk.name,
                        constraintType: 'FOREIGN_KEY'
                    });
                }
            }

            if (found.type === 'UNIQUE') {
                const iKey = `${schemaName}.${action.constraintName}`;
                if (baseCatalog.resolveIndex(schemaName, action.constraintName)) {
                    catalogOverlay.indexes.set(iKey, {
                        op: 'drop',
                        schemaName,
                        indexName: action.constraintName,
                        descriptor: null
                    });
                } else {
                    catalogOverlay.indexes.delete(iKey);
                }
                catalogOverlay.ops.push({
                    type: 'DROP_INDEX',
                    schemaName,
                    indexName: action.constraintName,
                    ifExists: false
                });
            } else {
                const latestTbl = getEffectiveCatalog().resolveTable(schemaName, currentTableName);
                const cloned = cloneTableDescriptor(latestTbl);
                if (found.type === 'CHECK') {
                    cloned.checkConstraints = (cloned.checkConstraints || []).filter(cc => cc.name !== action.constraintName);
                } else if (found.type === 'FOREIGN_KEY') {
                    cloned.foreignKeys = (cloned.foreignKeys || []).filter(fk => fk.name !== action.constraintName);
                } else if (found.type === 'PRIMARY_KEY') {
                    cloned.primaryKey = null;
                    cloned.primaryKeyColumns = [];
                    cloned.primaryKeyConstraintName = null;
                    cloned.hasUncommittedPk = false;
                    cloned.columns = cloned.columns.map(col => (
                        col.primaryKey
                            ? new ColumnDescriptor({ ...col.toJSON(), primaryKey: false })
                            : col
                    ));
                }
                storeTableInOverlay(schemaName, currentTableName, cloned);
                catalogOverlay.ops.push({
                    type: 'ALTER_DROP_CONSTRAINT',
                    schemaName,
                    tableName: currentTableName,
                    constraintName: action.constraintName,
                    constraintType: found.type
                });
            }
            return;
        }

        if (action.type === 'ADD_COLUMN') {
            const rawColInput = action.column;
            let rawCol = rawColInput;
            if (!TypeSystem.isBuiltinType(rawColInput.dataType)) {
                const isArr = TypeSystem.isArrayType(rawColInput.dataType);
                const enumRec = effCatalog.resolveEnumType?.(rawColInput.dataType, searchPath);
                if (!enumRec) {
                    throw new ValidationError(`type "${rawColInput.dataType}" does not exist`, '42704');
                }
                rawCol = {
                    ...rawColInput,
                    dataType: isArr ? `${enumRec.typeName}[]` : enumRec.typeName,
                    enumLabels: [...enumRec.labels],
                    enumOid: enumRec.oid ?? null
                };
            }
            if (table.getColumn(rawCol.name)) {
                if (action.ifNotExists) {
                    return;
                }
                throw new ValidationError(
                    `column "${rawCol.name}" of relation "${table.name}" already exists`,
                    '42701'
                );
            }

            const seqKey = rawCol.isSerial
                ? (rawCol.sequenceName || `${schemaName}.${table.name}_${rawCol.name}_seq`)
                : null;
            const newColDesc = new ColumnDescriptor(
                rawCol.isSerial
                    ? { ...rawCol, notNull: true, sequenceName: seqKey }
                    : rawCol
            );

            if (newColDesc.hasDefault) {
                validateColumnDefaults([newColDesc], effCatalog, effTables, session);
            }

            if (newColDesc.primaryKey) {
                if (table.getPrimaryKeyColumns().length > 0) {
                    throw new ValidationError(`multiple primary keys for table "${table.name}" are not allowed`, '42P16');
                }
                if (!isSupportedPkType(newColDesc.dataType)) {
                    throw new ValidationError(`Data type ${newColDesc.dataType} cannot be used as a primary key`, '42804');
                }
                if (action.primaryKeyConstraintName) {
                    assertConstraintNameAvailable(table, action.primaryKeyConstraintName);
                }
            }

            const candidateCols = [...table.columns, newColDesc];
            const inlineChecks = (action.checkConstraints || []).map(cc => ({
                name: cc.name || generateCheckConstraintName(table, newColDesc.name),
                expression: cc.expression
            }));
            for (const cc of inlineChecks) {
                assertConstraintNameAvailable(table, cc.name);
            }
            if (inlineChecks.length > 0) {
                validateCheckConstraints(inlineChecks, table.name, schemaName, candidateCols, effCatalog);
            }

            const inlineUniques = (action.uniqueConstraints || []).map(uq => ({
                name: uq.name || `${table.name}_${newColDesc.name}_key`,
                columns: [newColDesc.name]
            }));
            for (const uq of inlineUniques) {
                assertConstraintNameAvailable(table, uq.name);
                if (effCatalog.hasIndex(uq.name, schemaName)) {
                    throw new ValidationError(`relation "${uq.name}" already exists`, '42P07');
                }
            }

            const inlineFksRaw = (action.foreignKeys || []).map(fk => ({
                ...fk,
                name: fk.name || `${table.name}_${newColDesc.name}_fkey`
            }));
            for (const fk of inlineFksRaw) {
                assertConstraintNameAvailable(table, fk.name);
            }
            const resolvedInlineFks = inlineFksRaw.length > 0
                ? validateAndResolveForeignKeys({
                    catalog: effCatalog,
                    targetSchema: schemaName,
                    tableName: table.name,
                    columns: candidateCols,
                    primaryKeyColumns: newColDesc.primaryKey ? [newColDesc.name] : table.getPrimaryKeyColumns(),
                    uniqueConstraints: [
                        ...effCatalog.getIndexesForTable(table.name, schemaName).filter(i => i.unique).map(i => ({ columns: i.columns })),
                        ...inlineUniques
                    ],
                    foreignKeys: inlineFksRaw,
                    searchPath
                })
                : [];
            for (const fk of resolvedInlineFks) {
                const refSchemaDesc = effCatalog.getSchema(fk.refSchema);
                if (refSchemaDesc) {
                    assertSchemaPrivilege(databaseManager, refSchemaDesc, currentUser, 'USAGE');
                }
                const refTableDesc = effCatalog.resolveTable(fk.refSchema, fk.refTable);
                if (refTableDesc) {
                    assertRelationPrivilege(databaseManager, refTableDesc, currentUser, 'REFERENCES');
                }
            }

            const visibleRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: table.name,
                readTs,
                writeOverlay,
                catalogOverlay
            });

            if (visibleRows.length > 0 && newColDesc.notNull && !newColDesc.hasDefault && !newColDesc.isSerial) {
                throw new ValidationError(
                    `column "${newColDesc.name}" of relation "${table.name}" contains null values`,
                    '23502'
                );
            }

            // Compute backfilled values and validate inline constraints BEFORE mutating overlays
            const backfilledValues = [];
            let localSeqVal = 1n;
            let localSeqCalled = false;
            for (let i = 0; i < visibleRows.length; i++) {
                let rawVal = null;
                if (newColDesc.isSerial && !newColDesc.hasDefault) {
                    rawVal = localSeqCalled ? localSeqVal + 1n : localSeqVal;
                    localSeqVal = rawVal;
                    localSeqCalled = true;
                } else if (newColDesc.hasDefault) {
                    rawVal = evaluateColumnDefault(newColDesc, effTables, session);
                }
                const castVal = validateAndCastValue(rawVal, newColDesc, session);
                backfilledValues.push(castVal);
            }

            if (inlineUniques.length > 0 && backfilledValues.length > 0) {
                const seen = new Set();
                for (const v of backfilledValues) {
                    if (v === null || v === undefined) continue;
                    const s = serializeKeyValue([v]);
                    if (seen.has(s)) {
                        throw new ValidationError(
                            `could not create unique index "${inlineUniques[0].name}" — duplicate key value`,
                            '23505'
                        );
                    }
                    seen.add(s);
                }
            }

            if (newColDesc.primaryKey && backfilledValues.length > 0) {
                const seenPk = new Set();
                for (const v of backfilledValues) {
                    if (v === null || v === undefined) {
                        throw new ValidationError(
                            `column "${newColDesc.name}" of relation "${table.name}" contains null values`,
                            '23502'
                        );
                    }
                    const enc = encodeCompositePrimaryKey([v], [newColDesc]);
                    if (seenPk.has(enc)) {
                        throw new ValidationError(
                            `could not create unique index "${action.primaryKeyConstraintName || `${table.name}_pkey`}" — duplicate key value`,
                            '23505'
                        );
                    }
                    seenPk.add(enc);
                }
            }

            if (inlineChecks.length > 0 && visibleRows.length > 0) {
                const checkTable = new TableDescriptor(table.name, candidateCols, table.primaryKey, schemaName, table.oid, false, {
                    checkConstraints: inlineChecks
                });
                for (let i = 0; i < visibleRows.length; i++) {
                    const candidateRow = [...visibleRows[i].row, backfilledValues[i]];
                    enforceCheckConstraints(checkTable, candidateRow, effTables, session, effCatalog);
                }
            }

            if (resolvedInlineFks.length > 0 && visibleRows.length > 0) {
                const fkCheckTable = cloneTableDescriptor(table);
                fkCheckTable.columns = candidateCols;
                fkCheckTable.foreignKeys = [...(fkCheckTable.foreignKeys || []), ...resolvedInlineFks];
                const hiddenTables = getHiddenCommittedTables(catalogOverlay);
                const effectiveLsm = hiddenTables.size > 0 ? createOverlayFilteredLsm(lsm, hiddenTables) : lsm;
                const fkFilter = new Set(resolvedInlineFks.map(f => String(f.name || '').toLowerCase()));
                for (let i = 0; i < visibleRows.length; i++) {
                    const candidateRow = [...visibleRows[i].row, backfilledValues[i]];
                    // eslint-disable-next-line no-await-in-loop
                    await ForeignKeyManager.validateChildRow({
                        childTable: fkCheckTable,
                        childSchema: schemaName,
                        childRow: candidateRow,
                        catalog: effCatalog,
                        lsm: effectiveLsm,
                        indexManager: null,
                        readTs,
                        overlay: writeOverlay,
                        constraintFilter: fkFilter
                    });
                }
            }

            // Apply mutations: sequence, row backfill, table descriptor, and inline constraints/indexes
            if (newColDesc.isSerial && seqKey) {
                catalogOverlay.sequences.set(seqKey, { value: localSeqVal, isCalled: localSeqCalled });
            }

            if (visibleRows.length > 0) {
                const materialized = await materializeRowsForRewrite(effCatalog, currentTableName, {
                    rebuildIndexes: Boolean(newColDesc.primaryKey)
                });
                for (let i = 0; i < materialized.length; i++) {
                    materialized[i].row.push(backfilledValues[i]);
                }
                if (newColDesc.primaryKey) {
                    rekeyWriteOverlayRows(
                        writeOverlay,
                        schemaName,
                        currentTableName,
                        [candidateCols.length - 1],
                        [newColDesc],
                        true
                    );
                }
            }

            const cloned = cloneTableDescriptor(table);
            cloned.columns = candidateCols;
            if (newColDesc.primaryKey) {
                cloned.primaryKey = newColDesc.name;
                cloned.primaryKeyColumns = [newColDesc.name];
                cloned.primaryKeyConstraintName = action.primaryKeyConstraintName || `${table.name}_pkey`;
            }
            if (inlineChecks.length > 0) {
                cloned.checkConstraints = [...(cloned.checkConstraints || []), ...inlineChecks];
            }
            if (resolvedInlineFks.length > 0) {
                cloned.foreignKeys = [...(cloned.foreignKeys || []), ...resolvedInlineFks];
            }
            storeTableInOverlay(schemaName, currentTableName, cloned);

            // Persist column without primaryKey flag first if PK is added as separate constraint edit
            const addColJson = newColDesc.primaryKey
                ? new ColumnDescriptor({ ...newColDesc.toJSON(), primaryKey: false }).toJSON()
                : newColDesc.toJSON();
            catalogOverlay.ops.push({
                type: 'ALTER_ADD_COLUMN',
                schemaName,
                tableName: currentTableName,
                column: addColJson
            });

            if (newColDesc.primaryKey) {
                catalogOverlay.ops.push({
                    type: 'ALTER_TABLE_ADD_PK',
                    schemaName,
                    tableName: currentTableName,
                    columns: [newColDesc.name],
                    constraintName: action.primaryKeyConstraintName || null,
                    skipPkMigration: true
                });
            }

            for (const uq of inlineUniques) {
                const idxDef = {
                    name: uq.name,
                    tableName: table.name,
                    schema: schemaName,
                    columns: [...uq.columns],
                    includeColumns: [],
                    unique: true,
                    encodingVersion: 2
                };
                catalogOverlay.indexes.set(`${schemaName}.${uq.name}`, {
                    op: 'create',
                    schemaName,
                    indexName: uq.name,
                    descriptor: new IndexDescriptor({ ...idxDef, isUncommitted: true })
                });
                catalogOverlay.ops.push({
                    type: 'CREATE_INDEX',
                    schemaName,
                    tableName: idxDef.tableName,
                    indexName: idxDef.name,
                    indexDef: idxDef
                });
            }

            for (const cc of inlineChecks) {
                catalogOverlay.ops.push({
                    type: 'ALTER_ADD_CONSTRAINT',
                    schemaName,
                    tableName: currentTableName,
                    constraintType: 'CHECK',
                    constraint: {
                        name: cc.name,
                        expression: serializeDefaultExpr(cc.expression)
                    }
                });
            }

            for (const fkRaw of inlineFksRaw) {
                catalogOverlay.ops.push({
                    type: 'ALTER_TABLE_ADD_FK',
                    schemaName,
                    tableName: currentTableName,
                    constraint: fkRaw,
                    searchPath: [...searchPath]
                });
            }
            return;
        }

        if (action.type === 'DROP_COLUMN') {
            const colIdx = table.columns.findIndex(c => c.name === action.columnName);
            if (colIdx === -1) {
                if (action.ifExists) {
                    return;
                }
                throw new ValidationError(
                    `column "${action.columnName}" of relation "${table.name}" does not exist`,
                    '42703'
                );
            }

            const deps = findColumnDependencies(effCatalog, schemaName, table, action.columnName);
            const hasDeps =
                deps.isPrimaryKey ||
                deps.outgoingFks.length > 0 ||
                deps.incomingFks.length > 0 ||
                deps.indexes.length > 0 ||
                deps.checkConstraints.length > 0 ||
                deps.views.length > 0;

            if (hasDeps && !action.cascade) {
                const reasons = [];
                if (deps.isPrimaryKey) reasons.push('primary key constraint');
                if (deps.outgoingFks.length > 0 || deps.incomingFks.length > 0) reasons.push('foreign key constraint');
                if (deps.indexes.length > 0) reasons.push(`index "${deps.indexes[0].name}"`);
                if (deps.checkConstraints.length > 0) reasons.push(`check constraint "${deps.checkConstraints[0].name}"`);
                if (deps.views.length > 0) reasons.push(`view "${deps.views[0].viewName}"`);
                throw new ValidationError(
                    `cannot drop column "${action.columnName}" of table "${table.name}" because ${reasons.join(', ')} depend(s) on it`,
                    '2BP01'
                );
            }

            if (action.cascade) {
                for (const v of deps.views) {
                    viewOverlay.set(`${v.schemaName}.${v.viewName}`, {
                        op: 'drop',
                        schemaName: v.schemaName,
                        viewName: v.viewName,
                        ifExists: true
                    });
                }
                for (const idx of deps.indexes) {
                    const idxSchema = idx.schema ?? schemaName;
                    const iKey = `${idxSchema}.${idx.name}`;
                    if (baseCatalog.resolveIndex(idxSchema, idx.name)) {
                        catalogOverlay.indexes.set(iKey, {
                            op: 'drop',
                            schemaName: idxSchema,
                            indexName: idx.name,
                            descriptor: null
                        });
                    } else {
                        catalogOverlay.indexes.delete(iKey);
                    }
                    catalogOverlay.ops.push({
                        type: 'DROP_INDEX',
                        schemaName: idxSchema,
                        indexName: idx.name,
                        ifExists: true
                    });
                }
                for (const dep of deps.incomingFks) {
                    if (dep.childSchema === schemaName && dep.childTable.name === currentTableName) continue;
                    const latestChild = getEffectiveCatalog().resolveTable(dep.childSchema, dep.childTable.name);
                    if (!latestChild) continue;
                    const childClone = cloneTableDescriptor(latestChild);
                    childClone.foreignKeys = (childClone.foreignKeys || []).filter(f => f.name !== dep.fk.name);
                    storeTableInOverlay(dep.childSchema, dep.childTable.name, childClone);
                    catalogOverlay.ops.push({
                        type: 'ALTER_DROP_CONSTRAINT',
                        schemaName: dep.childSchema,
                        tableName: dep.childTable.name,
                        constraintName: dep.fk.name,
                        constraintType: 'FOREIGN_KEY'
                    });
                }
                const droppedSelfFks = new Set([
                    ...deps.outgoingFks.map(f => f.name),
                    ...deps.incomingFks
                        .filter(d => d.childSchema === schemaName && d.childTable.name === currentTableName)
                        .map(d => d.fk.name)
                ]);
                for (const fkName of droppedSelfFks) {
                    catalogOverlay.ops.push({
                        type: 'ALTER_DROP_CONSTRAINT',
                        schemaName,
                        tableName: currentTableName,
                        constraintName: fkName,
                        constraintType: 'FOREIGN_KEY'
                    });
                }
                for (const cc of deps.checkConstraints) {
                    catalogOverlay.ops.push({
                        type: 'ALTER_DROP_CONSTRAINT',
                        schemaName,
                        tableName: currentTableName,
                        constraintName: cc.name,
                        constraintType: 'CHECK'
                    });
                }
                if (deps.isPrimaryKey) {
                    const pkName = table.primaryKeyConstraintName || `${table.name}_pkey`;
                    catalogOverlay.ops.push({
                        type: 'ALTER_DROP_CONSTRAINT',
                        schemaName,
                        tableName: currentTableName,
                        constraintName: pkName,
                        constraintType: 'PRIMARY_KEY'
                    });
                }
            }

            const visibleRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: currentTableName,
                readTs,
                writeOverlay,
                catalogOverlay
            });
            if (visibleRows.length > 0) {
                const materialized = await materializeRowsForRewrite(getEffectiveCatalog(), currentTableName, {
                    rebuildIndexes: false
                });
                for (const item of materialized) {
                    item.row.splice(colIdx, 1);
                }
            }

            const droppedCol = table.columns[colIdx];
            if (droppedCol.isSerial) {
                catalogOverlay.sequences.delete(droppedCol.sequenceName || `${schemaName}.${table.name}_${droppedCol.name}_seq`);
            }

            const latestTbl = getEffectiveCatalog().resolveTable(schemaName, currentTableName);
            const cloned = cloneTableDescriptor(latestTbl);
            cloned.columns = cloned.columns.filter(c => c.name !== action.columnName);
            if (action.cascade) {
                const droppedFkNames = new Set([
                    ...deps.outgoingFks.map(f => f.name),
                    ...deps.incomingFks
                        .filter(d => d.childSchema === schemaName && d.childTable.name === currentTableName)
                        .map(d => d.fk.name)
                ]);
                cloned.foreignKeys = (cloned.foreignKeys || []).filter(f => !droppedFkNames.has(f.name));
                const droppedCheckNames = new Set(deps.checkConstraints.map(c => c.name));
                cloned.checkConstraints = (cloned.checkConstraints || [])
                    .filter(c => !droppedCheckNames.has(c.name))
                    .map(c => ({ name: c.name, expression: c.expression }));
                if (deps.isPrimaryKey) {
                    cloned.primaryKey = null;
                    cloned.primaryKeyColumns = [];
                    cloned.primaryKeyConstraintName = null;
                    cloned.hasUncommittedPk = false;
                    cloned.columns = cloned.columns.map(col => (
                        col.primaryKey ? new ColumnDescriptor({ ...col.toJSON(), primaryKey: false }) : col
                    ));
                }
            } else {
                cloned.checkConstraints = (cloned.checkConstraints || []).map(c => ({
                    name: c.name,
                    expression: c.expression
                }));
            }
            storeTableInOverlay(schemaName, currentTableName, cloned);
            catalogOverlay.ops.push({
                type: 'ALTER_DROP_COLUMN',
                schemaName,
                tableName: currentTableName,
                columnName: action.columnName
            });
            return;
        }

        if (action.type === 'ALTER_COLUMN_TYPE') {
            const colIdx = table.columns.findIndex(c => c.name === action.columnName);
            if (colIdx === -1) {
                throw new ValidationError(
                    `column "${action.columnName}" of relation "${table.name}" does not exist`,
                    '42703'
                );
            }
            const oldCol = table.columns[colIdx];
            const isPkCol = table.getPrimaryKeyColumns().includes(action.columnName);
            let targetType = action.targetType;
            if (!TypeSystem.isBuiltinType(targetType.dataType)) {
                const isArr = TypeSystem.isArrayType(targetType.dataType);
                const enumRec = effCatalog.resolveEnumType?.(targetType.dataType, searchPath);
                if (!enumRec) {
                    throw new ValidationError(`type "${targetType.dataType}" does not exist`, '42704');
                }
                targetType = {
                    ...targetType,
                    dataType: isArr ? `${enumRec.typeName}[]` : enumRec.typeName,
                    enumLabels: [...enumRec.labels],
                    enumOid: enumRec.oid ?? null
                };
            }

            if (isPkCol && !isSupportedPkType(targetType.dataType)) {
                throw new ValidationError(
                    `Data type ${targetType.dataType} cannot be used as a primary key`,
                    '42804'
                );
            }

            // Verify outgoing and incoming FK type compatibility with the new column type
            for (const fk of table.foreignKeys || []) {
                const pos = fk.columns.indexOf(action.columnName);
                if (pos === -1) continue;
                const refSchema = fk.refSchema ?? schemaName;
                const parentTable = effCatalog.resolveTable(refSchema, fk.refTable);
                const parentCol = parentTable?.getColumn(fk.refColumns[pos]);
                if (parentCol && !areForeignKeyTypesCompatible(targetType.dataType, parentCol.dataType)) {
                    throw new ValidationError(
                        `foreign key constraint "${fk.name}" cannot be implemented: key columns "${action.columnName}" and "${parentCol.name}" are of incompatible types: ${targetType.dataType} and ${parentCol.dataType}`,
                        '42804'
                    );
                }
            }
            for (const [otherSchemaName, schemaDesc] of effCatalog.schemas.entries()) {
                if (schemaDesc.isVirtual) continue;
                for (const otherTable of schemaDesc.tables.values()) {
                    for (const fk of otherTable.foreignKeys || []) {
                        if ((fk.refSchema ?? otherSchemaName) !== schemaName || fk.refTable !== table.name) continue;
                        const pos = fk.refColumns.indexOf(action.columnName);
                        if (pos === -1) continue;
                        const childCol = otherTable.getColumn(fk.columns[pos]);
                        if (childCol && !areForeignKeyTypesCompatible(childCol.dataType, targetType.dataType)) {
                            throw new ValidationError(
                                `foreign key constraint "${fk.name}" cannot be implemented: key columns "${childCol.name}" and "${action.columnName}" are of incompatible types: ${childCol.dataType} and ${targetType.dataType}`,
                                '42804'
                            );
                        }
                    }
                }
            }

            const oldJson = oldCol.toJSON();
            delete oldJson.maxLength;
            delete oldJson.precision;
            delete oldJson.scale;
            delete oldJson.enumLabels;
            delete oldJson.enumOid;
            const newColDesc = new ColumnDescriptor({
                ...oldJson,
                dataType: targetType.dataType,
                ...(targetType.maxLength !== null && targetType.maxLength !== undefined && { maxLength: targetType.maxLength }),
                ...(targetType.precision !== null && targetType.precision !== undefined && { precision: targetType.precision }),
                ...(targetType.scale !== null && targetType.scale !== undefined && { scale: targetType.scale }),
                ...(Array.isArray(targetType.enumLabels) && { enumLabels: targetType.enumLabels }),
                ...(targetType.enumOid != null && { enumOid: targetType.enumOid })
            });

            if (newColDesc.hasDefault) {
                validateColumnDefaults([newColDesc], effCatalog, effTables, session);
            }

            let boundUsingExpr = null;
            let oldEvalColumns = null;
            if (action.usingExpr) {
                const binder = new Binder(effCatalog, [schemaName, ...searchPath]);
                const bindCtx = new BindingContext(effCatalog);
                bindCtx.registerTable(table.name, table, schemaName);
                boundUsingExpr = binder.expressionBinder.bindExpression(action.usingExpr, bindCtx, null, targetType.dataType);
                if (containsBoundSubquery(boundUsingExpr)) {
                    throw new ValidationError('cannot use subquery in ALTER COLUMN USING expression', '0A000');
                }
                if (binder.expressionBinder.hasAggregates(boundUsingExpr)) {
                    throw new ValidationError('cannot use aggregate function in ALTER COLUMN USING expression', '42803');
                }
                if (binder.expressionBinder.hasWindowFunctions(boundUsingExpr)) {
                    throw new ValidationError('cannot use window function in ALTER COLUMN USING expression', '42803');
                }
                oldEvalColumns = table.columns.map(c => ({
                    ...c,
                    schemaName,
                    tableName: table.name,
                    tableAlias: table.name
                }));
            }

            const candidateCols = table.columns.map((c, idx) => (idx === colIdx ? newColDesc : c));
            const newTableCandidate = cloneTableDescriptor(table);
            newTableCandidate.columns = candidateCols;
            newTableCandidate.checkConstraints = (newTableCandidate.checkConstraints || []).map(cc => ({
                name: cc.name,
                expression: cc.expression
            }));

            // Ensure existing CHECK constraints still bind cleanly against the new column type
            if (newTableCandidate.checkConstraints.length > 0) {
                validateCheckConstraints(newTableCandidate.checkConstraints, table.name, schemaName, candidateCols, effCatalog);
            }

            const visibleRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: table.name,
                readTs,
                writeOverlay,
                catalogOverlay
            });

            // Transform and validate every existing row before touching overlays
            const convertedRows = [];
            const targetTypeUpper = String(newColDesc.dataType || '').toUpperCase();
            const isTargetInt = targetTypeUpper === 'SMALLINT' || targetTypeUpper === 'INTEGER' || targetTypeUpper === 'INT' || targetTypeUpper === 'BIGINT';
            for (const item of visibleRows) {
                let rawVal = item.row[colIdx];
                if (boundUsingExpr) {
                    rawVal = evaluateExpression(
                        effTables,
                        boundUsingExpr,
                        item.row,
                        oldEvalColumns,
                        [],
                        null,
                        false,
                        session,
                        null
                    );
                }
                // Match PostgreSQL assignment cast from NUMERIC/REAL/DOUBLE to integer types via half-away-from-zero rounding
                if (isTargetInt && rawVal !== null && rawVal !== undefined) {
                    if (isDecimal(rawVal)) {
                        if (!rawVal.isFinite()) {
                            throw new ValidationError(`Value is out of range for ${newColDesc.dataType}`, '22003');
                        }
                        rawVal = BigInt(rawVal.toDecimalPlaces(0, Decimal.ROUND_HALF_UP).toFixed(0));
                    } else if (typeof rawVal === 'number' && !Number.isInteger(rawVal)) {
                        if (!Number.isFinite(rawVal)) {
                            throw new ValidationError(`Value is out of range for ${newColDesc.dataType}`, '22003');
                        }
                        rawVal = BigInt(Math.round(rawVal));
                    }
                }
                const castVal = validateAndCastValue(rawVal, newColDesc, session);
                const nextRow = [...item.row];
                nextRow[colIdx] = castVal;
                convertedRows.push({ item, nextRow });
            }

            // Re-validate CHECK constraints, PK uniqueness, UNIQUE indexes, and child FKs on converted rows
            for (const { nextRow } of convertedRows) {
                enforceCheckConstraints(newTableCandidate, nextRow, effTables, session, effCatalog);
            }

            if (isPkCol && convertedRows.length > 0) {
                const pkCols = newTableCandidate.getPrimaryKeyColumns();
                const pkIndices = pkCols.map(cName => newTableCandidate.columns.findIndex(c => c.name === cName));
                const pkDefs = pkIndices.map(i => newTableCandidate.columns[i]);
                const seenPks = new Set();
                for (const { nextRow } of convertedRows) {
                    const pkVals = pkIndices.map(i => nextRow[i]);
                    const enc = encodeCompositePrimaryKey(pkVals, pkDefs);
                    if (seenPks.has(enc)) {
                        throw new ValidationError(
                            `could not create unique index "${newTableCandidate.primaryKeyConstraintName || `${table.name}_pkey`}" — duplicate key value`,
                            '23505'
                        );
                    }
                    seenPks.add(enc);
                }
            }

            for (const idxDesc of table.indexes.values()) {
                if (!idxDesc.unique || !indexReferencesColumn(idxDesc, action.columnName)) continue;
                const evalCols = newTableCandidate.columns.map((c, idx) => ({
                    ...c,
                    schemaName,
                    tableName: table.name,
                    tableAlias: table.name,
                    relativeIndex: idx
                }));
                const seen = new Set();
                for (const { nextRow } of convertedRows) {
                    if (idxDesc.whereClause?.bound && evaluateExpression(null, idxDesc.whereClause.bound, nextRow, evalCols) !== true) {
                        continue;
                    }
                    const vals = (idxDesc.columns || []).map((cName, i) => {
                        if (cName !== null && cName !== undefined) {
                            const cIdx = newTableCandidate.columns.findIndex(c => c.name === cName);
                            return cIdx >= 0 ? nextRow[cIdx] : null;
                        }
                        const eb = idxDesc.expressions?.[i]?.bound;
                        return eb ? evaluateExpression(null, eb, nextRow, evalCols) : null;
                    });
                    if (vals.some(v => v === null || v === undefined)) continue;
                    const s = serializeKeyValue(vals);
                    if (seen.has(s)) {
                        throw new ValidationError(
                            `could not create unique index "${idxDesc.name}" — duplicate key value`,
                            '23505'
                        );
                    }
                    seen.add(s);
                }
            }

            const affectedChildFks = (newTableCandidate.foreignKeys || []).filter(fk => fk.columns.includes(action.columnName));
            if (affectedChildFks.length > 0 && convertedRows.length > 0) {
                const hiddenTables = getHiddenCommittedTables(catalogOverlay);
                const effectiveLsm = hiddenTables.size > 0 ? createOverlayFilteredLsm(lsm, hiddenTables) : lsm;
                const fkFilter = new Set(affectedChildFks.map(f => String(f.name || '').toLowerCase()));
                for (const { nextRow } of convertedRows) {
                    // eslint-disable-next-line no-await-in-loop
                    await ForeignKeyManager.validateChildRow({
                        childTable: newTableCandidate,
                        childSchema: schemaName,
                        childRow: nextRow,
                        catalog: effCatalog,
                        lsm: effectiveLsm,
                        indexManager: null,
                        readTs,
                        overlay: writeOverlay,
                        constraintFilter: fkFilter
                    });
                }
            }

            // Apply storage & index updates
            const affectsAnyIndex = isPkCol || [...table.indexes.values()].some(
                idx => indexReferencesColumn(idx, action.columnName)
            );
            if (convertedRows.length > 0) {
                const materialized = await materializeRowsForRewrite(effCatalog, currentTableName, {
                    rebuildIndexes: affectsAnyIndex
                });
                for (let i = 0; i < materialized.length; i++) {
                    materialized[i].row[colIdx] = convertedRows[i].nextRow[colIdx];
                }
                if (isPkCol) {
                    const pkCols = newTableCandidate.getPrimaryKeyColumns();
                    const pkIndices = pkCols.map(cName => newTableCandidate.columns.findIndex(c => c.name === cName));
                    const pkDefs = pkIndices.map(i => newTableCandidate.columns[i]);
                    rekeyWriteOverlayRows(writeOverlay, schemaName, currentTableName, pkIndices, pkDefs, true);
                }
            } else if (affectsAnyIndex) {
                markTableIndexesAltered(effCatalog, currentTableName, { needsRebuild: false });
            }

            storeTableInOverlay(schemaName, currentTableName, newTableCandidate);
            catalogOverlay.ops.push({
                type: 'ALTER_COLUMN_TYPE',
                schemaName,
                tableName: currentTableName,
                columnName: action.columnName,
                column: newColDesc.toJSON()
            });
            return;
        }

        if (action.type === 'ALTER_COLUMN_SET_DEFAULT') {
            const colIdx = table.columns.findIndex(c => c.name === action.columnName);
            if (colIdx === -1) {
                throw new ValidationError(
                    `column "${action.columnName}" of relation "${table.name}" does not exist`,
                    '42703'
                );
            }
            const prevJson = table.columns[colIdx].toJSON();
            delete prevJson.hasDefault;
            delete prevJson.defaultExpr;
            delete prevJson.default;
            const updatedCol = new ColumnDescriptor({
                ...prevJson,
                hasDefault: true,
                defaultExpr: serializeDefaultExpr(action.defaultExpr)
            });
            validateColumnDefaults([updatedCol], effCatalog, effTables, session);

            const cloned = cloneTableDescriptor(table);
            cloned.columns[colIdx] = updatedCol;
            storeTableInOverlay(schemaName, currentTableName, cloned);
            catalogOverlay.ops.push({
                type: 'ALTER_COLUMN_DEFAULT',
                schemaName,
                tableName: currentTableName,
                columnName: action.columnName,
                hasDefault: true,
                defaultExpr: serializeDefaultExpr(action.defaultExpr)
            });
            return;
        }

        if (action.type === 'ALTER_COLUMN_DROP_DEFAULT') {
            const colIdx = table.columns.findIndex(c => c.name === action.columnName);
            if (colIdx === -1) {
                throw new ValidationError(
                    `column "${action.columnName}" of relation "${table.name}" does not exist`,
                    '42703'
                );
            }
            const prevJson = table.columns[colIdx].toJSON();
            delete prevJson.hasDefault;
            delete prevJson.defaultExpr;
            delete prevJson.default;
            delete prevJson.isSerial;
            delete prevJson.sequenceName;
            const updatedCol = new ColumnDescriptor(prevJson);

            const cloned = cloneTableDescriptor(table);
            cloned.columns[colIdx] = updatedCol;
            storeTableInOverlay(schemaName, currentTableName, cloned);
            catalogOverlay.ops.push({
                type: 'ALTER_COLUMN_DEFAULT',
                schemaName,
                tableName: currentTableName,
                columnName: action.columnName,
                hasDefault: false,
                defaultExpr: null
            });
            return;
        }

        if (action.type === 'ALTER_COLUMN_SET_NOT_NULL') {
            const colIdx = table.columns.findIndex(c => c.name === action.columnName);
            if (colIdx === -1) {
                throw new ValidationError(
                    `column "${action.columnName}" of relation "${table.name}" does not exist`,
                    '42703'
                );
            }
            const visibleRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: table.name,
                readTs,
                writeOverlay,
                catalogOverlay
            });
            for (const item of visibleRows) {
                const val = item.row[colIdx];
                if (val === null || val === undefined) {
                    throw new ValidationError(
                        `column "${action.columnName}" of relation "${table.name}" contains null values`,
                        '23502'
                    );
                }
            }
            const cloned = cloneTableDescriptor(table);
            cloned.columns[colIdx] = new ColumnDescriptor({
                ...cloned.columns[colIdx].toJSON(),
                notNull: true
            });
            storeTableInOverlay(schemaName, currentTableName, cloned);
            catalogOverlay.ops.push({
                type: 'ALTER_COLUMN_NOT_NULL',
                schemaName,
                tableName: currentTableName,
                columnName: action.columnName,
                notNull: true
            });
            return;
        }

        if (action.type === 'ALTER_COLUMN_DROP_NOT_NULL') {
            const colIdx = table.columns.findIndex(c => c.name === action.columnName);
            if (colIdx === -1) {
                throw new ValidationError(
                    `column "${action.columnName}" of relation "${table.name}" does not exist`,
                    '42703'
                );
            }
            if (table.getPrimaryKeyColumns().includes(action.columnName) || table.columns[colIdx].primaryKey) {
                throw new ValidationError(
                    `column "${action.columnName}" is in a primary key`,
                    '42P16'
                );
            }
            const cloned = cloneTableDescriptor(table);
            cloned.columns[colIdx] = new ColumnDescriptor({
                ...cloned.columns[colIdx].toJSON(),
                notNull: false
            });
            storeTableInOverlay(schemaName, currentTableName, cloned);
            catalogOverlay.ops.push({
                type: 'ALTER_COLUMN_NOT_NULL',
                schemaName,
                tableName: currentTableName,
                columnName: action.columnName,
                notNull: false
            });
            return;
        }

        if (action.type === 'RENAME_COLUMN') {
            const { oldColumnName, newColumnName } = action;
            const colIdx = table.columns.findIndex(c => c.name === oldColumnName);
            if (colIdx === -1) {
                throw new ValidationError(
                    `column "${oldColumnName}" of relation "${table.name}" does not exist`,
                    '42703'
                );
            }
            if (oldColumnName === newColumnName) {
                return;
            }
            if (table.getColumn(newColumnName)) {
                throw new ValidationError(
                    `column "${newColumnName}" of relation "${table.name}" already exists`,
                    '42701'
                );
            }

            const cloned = cloneTableDescriptor(table);
            cloned.columns = cloned.columns.map(c => (
                c.name === oldColumnName
                    ? new ColumnDescriptor({ ...c.toJSON(), name: newColumnName })
                    : c
            ));
            if (cloned.primaryKey === oldColumnName) {
                cloned.primaryKey = newColumnName;
            }
            if (Array.isArray(cloned.primaryKeyColumns)) {
                cloned.primaryKeyColumns = cloned.primaryKeyColumns.map(c => (c === oldColumnName ? newColumnName : c));
            }
            cloned.foreignKeys = (cloned.foreignKeys || []).map(fk => ({
                ...fk,
                columns: fk.columns.map(c => (c === oldColumnName ? newColumnName : c)),
                refColumns: ((fk.refSchema ?? schemaName) === schemaName && fk.refTable === table.name)
                    ? fk.refColumns.map(c => (c === oldColumnName ? newColumnName : c))
                    : [...fk.refColumns]
            }));
            cloned.checkConstraints = (cloned.checkConstraints || []).map(cc => ({
                name: cc.name,
                expression: renameColumnInExpr(cc.expression, oldColumnName, newColumnName)
            }));
            storeTableInOverlay(schemaName, currentTableName, cloned);

            // Update incoming FKs on other tables referencing this column
            for (const [otherSchemaName, schemaDesc] of effCatalog.schemas.entries()) {
                if (schemaDesc.isVirtual) continue;
                for (const otherTable of schemaDesc.tables.values()) {
                    if (otherSchemaName === schemaName && otherTable.name === currentTableName) continue;
                    let changed = false;
                    const nextFks = (otherTable.foreignKeys || []).map(fk => {
                        if ((fk.refSchema ?? otherSchemaName) === schemaName && fk.refTable === table.name && fk.refColumns.includes(oldColumnName)) {
                            changed = true;
                            return {
                                ...fk,
                                refColumns: fk.refColumns.map(c => (c === oldColumnName ? newColumnName : c))
                            };
                        }
                        return fk;
                    });
                    if (changed) {
                        const otherClone = cloneTableDescriptor(otherTable);
                        otherClone.foreignKeys = nextFks;
                        storeTableInOverlay(otherSchemaName, otherTable.name, otherClone);
                    }
                }
            }

            // Update indexes referencing the renamed column; covering INCLUDE payloads need rewrite on COMMIT
            const hasCoveringRename = [...table.indexes.values()].some(
                idx => (idx.includeColumns || []).includes(oldColumnName)
            );
            for (const idx of table.indexes.values()) {
                const touchesKey = indexReferencesColumn(idx, oldColumnName);
                const touchesInclude = (idx.includeColumns || []).includes(oldColumnName);
                if (!touchesKey && !touchesInclude) continue;
                const idxSchema = idx.schema ?? schemaName;
                const iKey = `${idxSchema}.${idx.name}`;
                const prevIdx = catalogOverlay.indexes.get(iKey);
                const nextDesc = new IndexDescriptor({
                    ...renameColumnInIndexDef(idx.toJSON(), oldColumnName, newColumnName),
                    isUncommitted: true
                });
                if (prevIdx?.op === 'create') {
                    catalogOverlay.indexes.set(iKey, {
                        op: 'create',
                        schemaName: idxSchema,
                        indexName: idx.name,
                        descriptor: nextDesc
                    });
                } else if (baseCatalog.resolveIndex(idxSchema, idx.name)) {
                    catalogOverlay.indexes.set(iKey, {
                        op: 'alter',
                        schemaName: idxSchema,
                        indexName: idx.name,
                        descriptor: nextDesc,
                        needsRebuild: Boolean(prevIdx?.needsRebuild || touchesInclude)
                    });
                }
            }

            if (hasCoveringRename) {
                await materializeRowsForRewrite(getEffectiveCatalog(), currentTableName, { rebuildIndexes: false });
            }

            catalogOverlay.ops.push({
                type: 'ALTER_RENAME_COLUMN',
                schemaName,
                tableName: currentTableName,
                oldColumnName,
                newColumnName
            });
            return;
        }

        if (action.type === 'RENAME_TABLE') {
            const oldName = currentTableName;
            const newName = action.newTableName;
            if (oldName === newName) {
                return;
            }
            if (effCatalog.resolveTable(schemaName, newName) || effCatalog.resolveView(schemaName, newName)) {
                throw new ValidationError(`relation "${newName}" already exists`, '42P07');
            }

            // Collect all visible rows of oldName and move them under newName keys in writeOverlay
            const visibleRows = await collectVisibleRows({
                lsm,
                schemaName,
                tableName: oldName,
                readTs,
                writeOverlay,
                catalogOverlay
            });

            const oldQKey = `${schemaName}.${oldName}`;
            const newQKey = `${schemaName}.${newName}`;
            const oldWasCommitted = Boolean(baseCatalog.resolveTable(schemaName, oldName)) && !createdInTx;

            for (const [k, entry] of writeOverlay.entries()) {
                if (entry.schemaName === schemaName && entry.tableName === oldName) {
                    writeOverlay.delete(k);
                }
            }
            if (oldWasCommitted && !catalogOverlay.droppedCommittedTables.has(oldQKey)) {
                catalogOverlay.rewrittenCommittedTables.add(oldQKey);
            }

            for (const item of visibleRows) {
                const newRowKey = buildRowKey(newName, item.encodedPk, schemaName);
                writeOverlay.set(newRowKey, {
                    type: 'put',
                    schemaName,
                    tableName: newName,
                    encodedPk: item.encodedPk,
                    row: [...item.row],
                    baseRow: null,
                    baseTxId: null,
                    isNew: true,
                    fromAlterRewrite: true
                });
            }

            const renamedTable = cloneTableDescriptor(table);
            renamedTable.name = newName;
            renamedTable.foreignKeys = (renamedTable.foreignKeys || []).map(fk => ({
                ...fk,
                refTable: ((fk.refSchema ?? schemaName) === schemaName && fk.refTable === oldName) ? newName : fk.refTable
            }));
            renamedTable.checkConstraints = (renamedTable.checkConstraints || []).map(cc => ({
                name: cc.name,
                expression: renameTableInExpr(cc.expression, oldName, newName)
            }));

            // Remove oldName from overlay (marking 'drop' if committed so transactional view hides it)
            if (baseCatalog.resolveTable(schemaName, oldName)) {
                catalogOverlay.tables.set(oldQKey, {
                    op: 'drop',
                    schemaName,
                    tableName: oldName,
                    descriptor: null,
                    createdInTx: false
                });
            } else {
                catalogOverlay.tables.delete(oldQKey);
            }
            catalogOverlay.tables.set(newQKey, {
                op: createdInTx ? 'create' : 'alter',
                schemaName,
                tableName: newName,
                descriptor: renamedTable,
                createdInTx
            });

            // Update all indexes of this table to reference newName
            for (const idx of table.indexes.values()) {
                const idxSchema = idx.schema ?? schemaName;
                const iKey = `${idxSchema}.${idx.name}`;
                const prevIdx = catalogOverlay.indexes.get(iKey);
                const nextDesc = new IndexDescriptor({
                    ...renameTableInIndexDef(idx.toJSON(), oldName, newName),
                    isUncommitted: true
                });
                if (prevIdx?.op === 'create') {
                    catalogOverlay.indexes.set(iKey, {
                        op: 'create',
                        schemaName: idxSchema,
                        indexName: idx.name,
                        descriptor: nextDesc
                    });
                } else if (baseCatalog.resolveIndex(idxSchema, idx.name)) {
                    catalogOverlay.indexes.set(iKey, {
                        op: 'alter',
                        schemaName: idxSchema,
                        indexName: idx.name,
                        descriptor: nextDesc,
                        needsRebuild: Boolean(prevIdx?.needsRebuild)
                    });
                }
            }

            // Update incoming FKs on all other tables referencing oldName
            for (const [otherSchemaName, schemaDesc] of effCatalog.schemas.entries()) {
                if (schemaDesc.isVirtual) continue;
                for (const otherTable of schemaDesc.tables.values()) {
                    if (otherSchemaName === schemaName && otherTable.name === oldName) continue;
                    let changed = false;
                    const nextFks = (otherTable.foreignKeys || []).map(fk => {
                        if ((fk.refSchema ?? otherSchemaName) === schemaName && fk.refTable === oldName) {
                            changed = true;
                            return { ...fk, refTable: newName };
                        }
                        return fk;
                    });
                    if (changed) {
                        const otherClone = cloneTableDescriptor(otherTable);
                        otherClone.foreignKeys = nextFks;
                        storeTableInOverlay(otherSchemaName, otherTable.name, otherClone);
                    }
                }
            }

            catalogOverlay.ops.push({
                type: 'ALTER_RENAME_TABLE',
                schemaName,
                oldName,
                newName
            });
            currentTableName = newName;
            return;
        }

        throw new ValidationError(`Unsupported ALTER TABLE action: ${action.type}`, '0A000');
    };

    for (const action of actions) {
        checkCancellation(session);
        // Sequential execution required because later subcommands observe earlier column/table mutations
        // eslint-disable-next-line no-await-in-loop
        await applySingleAction(action);
    }

    const opsAdded = catalogOverlay.ops.length - startOpsLen;
    if (opsAdded > 0) {
        catalogOverlay.version = (catalogOverlay.version ?? 0) + 1;
    }

    return {
        finalTableName: currentTableName,
        opsAdded
    };
}
