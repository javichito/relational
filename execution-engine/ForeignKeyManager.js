import ValidationError from './errors/ValidationError.js';
import {
    checkCancellation,
    checkCancellationAndYield,
    createUserCancelError
} from './QueryCancellation.js';
import {
    COMPOSITE_PK_SEP,
    COMPOSITE_PK_SEP_NEXT,
    compareValues,
    encodeCompositePrimaryKey,
    encodeCompositePrimaryKeyPrefix,
    fromStorageRow,
    isDecimal,
    toStorageRow,
    validateAndCastValue
} from './ValueUtils.js';
import * as TypeSystem from '../query-processor/binder/TypeSystem.js';
import { buildRowKey, buildRowScanRange } from '../storage/lsm/keyUtils.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../storage/lsm/mvccUtils.js';
import { evaluateColumnDefault } from './DefaultUtils.js';

/**
 * Cooperatively checks either session cancellation/timeout or a standalone AbortSignal,
 * yielding periodically to the event loop on long FK scans.
 * @param {Object|null|undefined} session
 * @param {AbortSignal|null|undefined} signal
 * @param {number} [counter]
 */
async function checkFkCancellation(session, signal, counter) {
    if (session) {
        await checkCancellationAndYield(session, counter);
        return;
    }
    if (signal?.aborted) {
        throw signal.reason || createUserCancelError();
    }
}

/**
 * Check whether two column-name lists contain the exact same set of distinct columns
 * (allowing column permutations, e.g. `FOREIGN KEY (a, b) REFERENCES p (p2, p1)` matching `PK(p1, p2)`).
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
 * Retrieve a table descriptor's ordered primary key column names with legacy fallback.
 * @param {Object|null|undefined} table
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
 * Coerce a runtime key value into the exact storage representation of `targetColDef`
 * so encoded PK and secondary-index lookups match cross-width numeric FKs (e.g. BIGINT <-> INTEGER).
 * Signals `impossible: true` when no value in `targetColDef` can equal `val` (out-of-range / fractional).
 * @param {*} val - Source key value
 * @param {Object} targetColDef - Target column descriptor
 * @returns {{ impossible: boolean, value?: * }}
 */
function coerceTargetKeyValue(val, targetColDef) {
    const colType = (targetColDef?.dataType || 'TEXT').toUpperCase();
    if (colType === 'SMALLINT' || colType === 'INTEGER' || colType === 'INT') {
        const min = colType === 'SMALLINT' ? -32768n : -2147483648n;
        const max = colType === 'SMALLINT' ? 32767n : 2147483647n;
        let bigVal = null;
        if (typeof val === 'bigint') {
            bigVal = val;
        } else if (typeof val === 'number') {
            if (!Number.isInteger(val)) return { impossible: true };
            bigVal = BigInt(val);
        } else if (isDecimal(val)) {
            if (!val.isInteger()) return { impossible: true };
            bigVal = BigInt(val.toFixed(0));
        }
        if (bigVal !== null) {
            if (bigVal < min || bigVal > max) return { impossible: true };
            return { impossible: false, value: Number(bigVal) };
        }
    } else if (colType === 'BIGINT') {
        if (typeof val === 'bigint') {
            return { impossible: false, value: val };
        }
        if (typeof val === 'number') {
            if (!Number.isInteger(val)) return { impossible: true };
            return { impossible: false, value: BigInt(val) };
        }
        if (isDecimal(val)) {
            if (!val.isInteger()) return { impossible: true };
            const bigVal = BigInt(val.toFixed(0));
            if (bigVal < -9223372036854775808n || bigVal > 9223372036854775807n) return { impossible: true };
            return { impossible: false, value: bigVal };
        }
    }

    try {
        return { impossible: false, value: validateAndCastValue(val, { ...targetColDef, notNull: false }) };
    } catch {
        return { impossible: true };
    }
}

/**
 * Checks whether two SQL data types are compatible as child and parent columns in a FOREIGN KEY.
 * Requires matching type category (integer/float/numeric, string, boolean, or identical temporal type).
 * @param {string} childType - Child column data type
 * @param {string} parentType - Referenced parent column data type
 * @returns {boolean}
 */
export function areForeignKeyTypesCompatible(childType, parentType) {
    if (!childType || !parentType) return false;
    const c = childType.toUpperCase();
    const p = parentType.toUpperCase();
    if (c === p) return true;
    if (TypeSystem.isNumeric(c) && TypeSystem.isNumeric(p)) return true;
    if (TypeSystem.isText(c) && TypeSystem.isText(p)) return true;
    if (TypeSystem.isBoolean(c) && TypeSystem.isBoolean(p)) return true;
    if (TypeSystem.isTemporal(c) && TypeSystem.isTemporal(p)) return c === p;
    return false;
}

/**
 * Validates and normalizes all FOREIGN KEY constraint definitions on a `CREATE TABLE` statement
 * before the table is persisted to the Catalog.
 * Supports references to existing parent tables as well as self-referential foreign keys.
 *
 * @param {Object} params
 * @param {import('../catalog/Catalog.js').Catalog} params.catalog
 * @param {string} params.targetSchema
 * @param {string} params.tableName
 * @param {Array<Object>} params.columns - Child column definitions from CREATE TABLE
 * @param {string[]|null} [params.primaryKeyColumns=null] - Ordered child PRIMARY KEY column names
 * @param {Array<{name: string, columns: string[]}>} [params.uniqueConstraints=[]] - Child table UNIQUE constraints
 * @param {Array<Object>} [params.foreignKeys=[]] - Raw FK AST nodes
 * @param {string[]} [params.searchPath=['public']] - Active session search path
 * @returns {Array<{name: string, columns: string[], refSchema: string, refTable: string, refColumns: string[], onDelete: string, onUpdate: string}>}
 */
export function validateAndResolveForeignKeys({
    catalog,
    targetSchema,
    tableName,
    columns,
    primaryKeyColumns = null,
    uniqueConstraints = [],
    foreignKeys = [],
    searchPath = ['public']
}) {
    if (!Array.isArray(foreignKeys) || foreignKeys.length === 0) {
        return [];
    }

    const childPkCols = Array.isArray(primaryKeyColumns) && primaryKeyColumns.length > 0
        ? [...primaryKeyColumns]
        : columns.filter(c => c.primaryKey).map(c => c.name);
    const resolvedFks = [];

    for (const fk of foreignKeys) {
        for (const colName of fk.columns) {
            const childCol = columns.find(c => c.name === colName);
            if (!childCol) {
                throw new ValidationError(
                    `Column "${colName}" referenced in foreign key constraint does not exist`,
                    '42703'
                );
            }
        }

        const isSelfRef = fk.refTable === tableName && (!fk.refSchema || fk.refSchema === targetSchema);
        let refSchema;
        let parentColumns;
        let parentPkCols;
        let parentUniqueColSets;

        if (isSelfRef) {
            refSchema = targetSchema;
            parentColumns = columns;
            parentPkCols = childPkCols;
            parentUniqueColSets = uniqueConstraints.map(u => u.columns);
        } else {
            let parentTable = null;
            if (fk.refSchema) {
                refSchema = fk.refSchema;
                parentTable = catalog.resolveTable(refSchema, fk.refTable);
            } else {
                parentTable = catalog.resolveTable(targetSchema, fk.refTable);
                if (parentTable) {
                    refSchema = targetSchema;
                } else {
                    const found = catalog.resolveTableBySearchPath(fk.refTable, searchPath);
                    if (found) {
                        refSchema = found.schema;
                        parentTable = found.table;
                    }
                }
            }

            if (!parentTable) {
                const displayRef = fk.refSchema ? `${fk.refSchema}.${fk.refTable}` : fk.refTable;
                throw new ValidationError(`Referenced table "${displayRef}" does not exist`, '42P01');
            }

            parentColumns = parentTable.columns;
            parentPkCols = getTablePkColumns(parentTable);
            parentUniqueColSets = [...parentTable.indexes.values()]
                .filter(idx => idx.unique)
                .map(idx => idx.columns);
        }

        let refColumns = fk.refColumns ? [...fk.refColumns] : null;
        if (!refColumns || refColumns.length === 0) {
            if (parentPkCols.length === 0) {
                throw new ValidationError(
                    `there is no primary key for referenced table "${fk.refTable}"`,
                    '42830'
                );
            }
            refColumns = [...parentPkCols];
        }

        if (fk.columns.length !== refColumns.length) {
            throw new ValidationError(
                `number of referencing and referenced columns for foreign key "${fk.name}" disagree`,
                '42830'
            );
        }

        for (let i = 0; i < refColumns.length; i++) {
            const refColName = refColumns[i];
            const parentCol = parentColumns.find(c => c.name === refColName);
            if (!parentCol) {
                throw new ValidationError(
                    `Column "${refColName}" referenced in foreign key constraint does not exist in table "${fk.refTable}"`,
                    '42703'
                );
            }

            const childCol = columns.find(c => c.name === fk.columns[i]);
            if (!areForeignKeyTypesCompatible(childCol.dataType, parentCol.dataType)) {
                throw new ValidationError(
                    `foreign key constraint "${fk.name}" cannot be implemented: key columns "${childCol.name}" and "${parentCol.name}" are of incompatible types: ${childCol.dataType} and ${parentCol.dataType}`,
                    '42804'
                );
            }
        }

        // Verify referenced parent columns match the parent's PRIMARY KEY or a UNIQUE constraint/index (exact or permuted order)
        const matchesPk = columnsMatchAsSet(refColumns, parentPkCols);
        const matchesUnique = parentUniqueColSets.some(uCols => columnsMatchAsSet(refColumns, uCols));
        if (!matchesPk && !matchesUnique) {
            throw new ValidationError(
                `there is no unique constraint matching given keys for referenced table "${fk.refTable}"`,
                '42830'
            );
        }

        resolvedFks.push({
            name: fk.name,
            columns: [...fk.columns],
            refSchema,
            refTable: fk.refTable,
            refColumns,
            onDelete: fk.onDelete ?? 'NO ACTION',
            onUpdate: fk.onUpdate ?? 'NO ACTION',
            ...(fk.deferrable ? { deferrable: true } : {}),
            ...(fk.initiallyDeferred ? { initiallyDeferred: true } : {})
        });
    }

    return resolvedFks;
}

/**
 * ForeignKeyManager - Enforces runtime referential integrity across INSERT, UPDATE, DELETE,
 * COMMIT, and DROP TABLE operations.
 *
 * Uses O(1) primary-key lookups (`buildRowKey` + `lsm.getVersionedWithMeta`) whenever the
 * referenced or referencing column is the table's PRIMARY KEY (as in BenchBase SmallBank's
 * `accounts(custid)`, `savings(custid)`, and `checking(custid)`), falling back to secondary
 * index lookups or versioned range scans only for non-PK columns.
 */
export class ForeignKeyManager {
    /**
     * Determine whether foreign key `fk` is currently deferred within transaction `tx`.
     * Only constraints declared `DEFERRABLE` can be deferred; non-deferrable constraints
     * always evaluate immediately.
     * @param {Object} fk - Foreign key descriptor
     * @param {Object|null|undefined} tx - Active transaction state
     * @returns {boolean}
     */
    static isConstraintDeferred(fk, tx) {
        if (!tx || !fk || !fk.deferrable) {
            return false;
        }
        const key = String(fk.name || '').toLowerCase();
        if (tx.deferredConstraints && tx.deferredConstraints.has(key)) {
            return Boolean(tx.deferredConstraints.get(key));
        }
        if (tx.deferredAll !== null && tx.deferredAll !== undefined) {
            return Boolean(tx.deferredAll);
        }
        return Boolean(fk.initiallyDeferred);
    }

    /**
     * Find all foreign keys across all live tables in the catalog that reference `(parentSchema, parentTable)`.
     * @param {import('../catalog/Catalog.js').Catalog} catalog
     * @param {string} parentSchema
     * @param {string} parentTable
     * @param {Object} [options={}]
     * @param {boolean} [options.excludeSelf=false] - Exclude self-referential FKs (used by DROP TABLE)
     * @returns {Array<{ childSchema: string, childTable: import('../catalog/TableDescriptor.js').TableDescriptor, fk: Object }>}
     */
    static findReferencingForeignKeys(catalog, parentSchema, parentTable, { excludeSelf = false } = {}) {
        const results = [];
        for (const schema of catalog.schemas.values()) {
            if (schema.isVirtual) continue;
            for (const table of schema.tables.values()) {
                if (table.isVirtual || !Array.isArray(table.foreignKeys) || table.foreignKeys.length === 0) {
                    continue;
                }
                if (excludeSelf && schema.name === parentSchema && table.name === parentTable) {
                    continue;
                }
                for (const fk of table.foreignKeys) {
                    const refSchema = fk.refSchema ?? schema.name;
                    if (refSchema === parentSchema && fk.refTable === parentTable) {
                        results.push({
                            childSchema: schema.name,
                            childTable: table,
                            fk
                        });
                    }
                }
            }
        }
        return results;
    }

    /**
     * Verify that every foreign key constraint on `childTable` has a matching parent row
     * for `childRow` at the given MVCC `readTs` and transaction `overlay`.
     * Per SQL standard `MATCH SIMPLE`, if any FK column value in `childRow` is `NULL`, the check succeeds.
     *
     * @param {Object} params
     * @param {import('../catalog/TableDescriptor.js').TableDescriptor} params.childTable
     * @param {string} params.childSchema
     * @param {Array} params.childRow
     * @param {import('../catalog/Catalog.js').Catalog} params.catalog
     * @param {import('../storage/lsm/LSMTree.js').LSMTree} params.lsm
     * @param {import('../storage/lsm/IndexManager.js').IndexManager} params.indexManager
     * @param {number} [params.readTs=Infinity]
     * @param {Map<string, Object>|null} [params.overlay=null]
     * @param {import('./SsiManager.js').SsiManager|null} [params.ssiManager=null]
     * @param {number|null} [params.ssiTxId=null]
     */
    static async validateChildRow({
        childTable,
        childSchema,
        childRow,
        catalog,
        lsm,
        indexManager,
        readTs = Infinity,
        overlay = null,
        ssiManager = null,
        ssiTxId = null,
        tx = null,
        constraintFilter = null,
        session = null,
        signal = null
    }) {
        if (!Array.isArray(childTable.foreignKeys) || childTable.foreignKeys.length === 0) {
            return;
        }
        if (session) checkCancellation(session);
        else if (signal?.aborted) throw signal.reason || createUserCancelError();

        for (const fk of childTable.foreignKeys) {
            if (constraintFilter) {
                if (!constraintFilter.has(String(fk.name || '').toLowerCase())) {
                    continue;
                }
            } else if (this.isConstraintDeferred(fk, tx)) {
                continue;
            }
            const childColIndices = fk.columns.map(colName =>
                childTable.columns.findIndex(c => c.name === colName)
            );
            const fkValues = childColIndices.map(idx => (idx >= 0 ? childRow[idx] : null));

            // MATCH SIMPLE: if any referencing column is NULL, no parent lookup is required
            if (fkValues.some(v => v === null || v === undefined)) {
                continue;
            }

            const parentSchema = fk.refSchema ?? childSchema;
            const parentTable = catalog.resolveTable(parentSchema, fk.refTable);
            if (!parentTable) {
                throw new ValidationError(
                    `insert or update on table "${childTable.name}" violates foreign key constraint "${fk.name}"`,
                    '23503',
                    { schemaName: childSchema, tableName: childTable.name, constraintName: fk.name }
                );
            }

            // eslint-disable-next-line no-await-in-loop
            const exists = await this._parentKeyExists({
                parentTable,
                parentSchema,
                refColumns: fk.refColumns,
                targetValues: fkValues,
                lsm,
                indexManager,
                readTs,
                overlay,
                ssiManager,
                ssiTxId,
                session,
                signal
            });

            if (!exists) {
                throw new ValidationError(
                    `insert or update on table "${childTable.name}" violates foreign key constraint "${fk.name}": key (${fk.columns.join(', ')})=(${fkValues.join(', ')}) is not present in table "${parentTable.name}"`,
                    '23503',
                    {
                        schemaName: childSchema,
                        tableName: childTable.name,
                        constraintName: fk.name,
                        detail: `Key (${fk.columns.join(', ')})=(${fkValues.join(', ')}) is not present in table "${parentTable.name}".`
                    }
                );
            }
        }
    }

    /**
     * Checks whether a parent row with `refColumns = targetValues` exists in `parentTable`.
     * Uses O(1) primary-key lookup when `refColumns` is the parent's `PRIMARY KEY`.
     * @private
     */
    static async _parentKeyExists({
        parentTable,
        parentSchema,
        refColumns,
        targetValues,
        lsm,
        indexManager,
        readTs,
        overlay,
        ssiManager,
        ssiTxId,
        session = null,
        signal = null
    }) {
        const parentColIndices = refColumns.map(colName =>
            parentTable.columns.findIndex(c => c.name === colName)
        );
        const parentColDefs = parentColIndices.map(idx => parentTable.columns[idx]);

        // Coerce target values to the parent column types so PK / index encoding matches parent storage
        const coercedTargets = [];
        for (let i = 0; i < targetValues.length; i++) {
            const coerced = coerceTargetKeyValue(targetValues[i], parentColDefs[i]);
            if (coerced.impossible) {
                return false;
            }
            coercedTargets.push(coerced.value);
        }

        // Fast path 1: O(1) primary key point lookup when refColumns matches parent's full single or composite PK
        const parentPkCols = getTablePkColumns(parentTable);
        if (!parentTable.hasUncommittedPk && columnsMatchAsSet(refColumns, parentPkCols)) {
            const pkColDefs = parentPkCols.map(name => parentTable.columns.find(c => c.name === name));
            const orderedPkValues = parentPkCols.map(pkName => coercedTargets[refColumns.indexOf(pkName)]);
            let encodedPk;
            try {
                encodedPk = encodeCompositePrimaryKey(orderedPkValues, pkColDefs);
            } catch {
                return false;
            }
            const parentRowKey = buildRowKey(parentTable.name, encodedPk, parentSchema);

            if (ssiManager && ssiTxId !== null) {
                ssiManager.recordReadKey(ssiTxId, parentRowKey);
            }

            if (overlay && overlay.has(parentRowKey)) {
                const ov = overlay.get(parentRowKey);
                return ov.type === 'put';
            }

            const meta = await lsm.getVersionedWithMeta(parentRowKey, readTs);
            return meta !== null;
        }

        // Check overlay puts first for non-PK parent columns
        const touchedParentKeys = new Set();
        if (overlay && overlay.size > 0) {
            for (const [key, entry] of overlay.entries()) {
                if (entry.schemaName === parentSchema && entry.tableName === parentTable.name) {
                    touchedParentKeys.add(key);
                    if (entry.type === 'put') {
                        const matches = parentColIndices.every((colIdx, i) =>
                            compareValues(entry.row[colIdx], coercedTargets[i]) === 0
                        );
                        if (matches) {
                            if (ssiManager && ssiTxId !== null) {
                                ssiManager.recordReadKey(ssiTxId, key);
                            }
                            return true;
                        }
                    }
                }
            }
        }

        // Fast path 2: Secondary index lookup when an index on parentTable covers refColumns (exact or permuted leading columns)
        let iterCount = 0;
        const matchingIndex = this._findMatchingIndex(indexManager, parentTable.name, parentSchema, refColumns);
        if (matchingIndex) {
            const idxPrefixCols = matchingIndex.indexDef.columns.slice(0, refColumns.length);
            const orderedIdxTargets = idxPrefixCols.map(c => coercedTargets[refColumns.indexOf(c)]);
            const orderedIdxColDefs = idxPrefixCols.map(c => parentTable.columns.find(col => col.name === c));
            for await (const entry of matchingIndex.scanVersioned(orderedIdxTargets, orderedIdxTargets, orderedIdxColDefs, { readTs })) {
                if ((++iterCount & 0xff) === 0) {
                    await checkFkCancellation(session, signal, iterCount);
                }
                const encodedPk = matchingIndex.extractPKFromKey(entry.key);
                const parentRowKey = buildRowKey(parentTable.name, encodedPk, parentSchema);
                if (touchedParentKeys.has(parentRowKey)) {
                    continue;
                }
                const rowMeta = await lsm.getVersionedWithMeta(parentRowKey, readTs);
                if (rowMeta !== null) {
                    if (ssiManager && ssiTxId !== null) {
                        ssiManager.recordReadKey(ssiTxId, parentRowKey);
                    }
                    return true;
                }
            }
            return false;
        }

        // Fallback: versioned table scan
        const { startKey, endKey } = buildRowScanRange(parentTable.name, parentSchema);
        for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
            if ((++iterCount & 0xff) === 0) {
                await checkFkCancellation(session, signal, iterCount);
            }
            if (touchedParentKeys.has(entry.key)) {
                continue;
            }
            const row = fromStorageRow(entry.value);
            const matches = parentColIndices.every((colIdx, i) =>
                compareValues(row[colIdx], coercedTargets[i]) === 0
            );
            if (matches) {
                if (ssiManager && ssiTxId !== null) {
                    ssiManager.recordReadKey(ssiTxId, entry.key);
                }
                return true;
            }
        }

        return false;
    }

    /**
     * Find a secondary index on `(schemaName, tableName)` whose leading columns match `colNames`
     * (either in exact order or as a column permutation).
     * @private
     */
    static _findMatchingIndex(indexManager, tableName, schemaName, colNames) {
        if (!indexManager) return null;
        const indexes = indexManager.getIndexesForTable(tableName, schemaName) || [];
        for (const idx of indexes) {
            const idxCols = idx.indexDef.columns;
            if (idxCols.length >= colNames.length && colNames.every((c, i) => idxCols[i] === c)) {
                return idx;
            }
        }
        for (const idx of indexes) {
            const idxCols = idx.indexDef.columns;
            if (idxCols.length >= colNames.length && columnsMatchAsSet(colNames, idxCols.slice(0, colNames.length))) {
                return idx;
            }
        }
        return null;
    }

    /**
     * Find all live child rows in `childTable` whose `fk.columns` equal `parentKeyValues`,
     * merging `overlay` with committed storage at `readTs`.
     * Uses O(1) primary-key lookup when `fk.columns` matches the child table's full `PRIMARY KEY`,
     * and O(K) composite PK prefix scan when `fk.columns` matches a leading prefix of the child's
     * composite `PRIMARY KEY` (e.g. TATP `access_info(s_id, ai_type)` or TPC-C `order_line`).
     *
     * @param {Object} params
     * @param {import('../catalog/TableDescriptor.js').TableDescriptor} params.childTable
     * @param {string} params.childSchema
     * @param {Object} params.fk
     * @param {Array} params.parentKeyValues
     * @param {import('../storage/lsm/LSMTree.js').LSMTree} params.lsm
     * @param {import('../storage/lsm/IndexManager.js').IndexManager} params.indexManager
     * @param {number} params.readTs
     * @param {Map<string, Object>} params.overlay
     * @returns {Promise<Array<{ key: string, encodedPk: string, row: Array, baseRow: Array|null, baseTxId: number|null, isNew: boolean }>>}
     */
    static async findReferencingChildRows({
        childTable,
        childSchema,
        fk,
        parentKeyValues,
        lsm,
        indexManager,
        readTs,
        overlay,
        session = null,
        signal = null
    }) {
        if (session) checkCancellation(session);
        else if (signal?.aborted) throw signal.reason || createUserCancelError();
        let iterCount = 0;
        const childColIndices = fk.columns.map(colName =>
            childTable.columns.findIndex(c => c.name === colName)
        );
        const childColDefs = childColIndices.map(idx => childTable.columns[idx]);

        const coercedTargets = [];
        for (let i = 0; i < parentKeyValues.length; i++) {
            const coerced = coerceTargetKeyValue(parentKeyValues[i], childColDefs[i]);
            if (coerced.impossible) {
                return [];
            }
            coercedTargets.push(coerced.value);
        }

        const childPkCols = getTablePkColumns(childTable);

        // Fast path 1A: O(1) primary key point lookup when fk.columns matches the child's full single or composite PK
        if (columnsMatchAsSet(fk.columns, childPkCols)) {
            const pkColDefs = childPkCols.map(name => childTable.columns.find(c => c.name === name));
            const orderedPkValues = childPkCols.map(pkName => coercedTargets[fk.columns.indexOf(pkName)]);
            let encodedPk;
            try {
                encodedPk = encodeCompositePrimaryKey(orderedPkValues, pkColDefs);
            } catch {
                return [];
            }
            const childRowKey = buildRowKey(childTable.name, encodedPk, childSchema);

            if (overlay && overlay.has(childRowKey)) {
                const ov = overlay.get(childRowKey);
                if (ov.type === 'put') {
                    return [{
                        key: childRowKey,
                        encodedPk,
                        row: [...ov.row],
                        baseRow: ov.baseRow,
                        baseTxId: ov.baseTxId,
                        isNew: ov.isNew
                    }];
                }
                return [];
            }

            const meta = await lsm.getVersionedWithMeta(childRowKey, readTs);
            if (meta === null) {
                return [];
            }
            const row = fromStorageRow(meta.value);
            return [{
                key: childRowKey,
                encodedPk,
                row,
                baseRow: row,
                baseTxId: meta.txId,
                isNew: false
            }];
        }

        // Fast path 1B: O(K) composite PK prefix scan when fk.columns matches a leading prefix of child's composite PK
        const prefixLen = fk.columns.length;
        if (prefixLen > 0 && prefixLen < childPkCols.length) {
            const pkPrefixCols = childPkCols.slice(0, prefixLen);
            if (columnsMatchAsSet(fk.columns, pkPrefixCols)) {
                const pkPrefixColDefs = pkPrefixCols.map(name => childTable.columns.find(c => c.name === name));
                const orderedPrefixValues = pkPrefixCols.map(pkName => coercedTargets[fk.columns.indexOf(pkName)]);
                let encodedPrefix;
                try {
                    encodedPrefix = encodeCompositePrimaryKeyPrefix(
                        orderedPrefixValues,
                        pkPrefixColDefs,
                        childPkCols.length
                    );
                } catch {
                    return [];
                }
                const startKey = buildRowKey(childTable.name, `${encodedPrefix}${COMPOSITE_PK_SEP}`, childSchema);
                const endKey = buildRowKey(childTable.name, `${encodedPrefix}${COMPOSITE_PK_SEP_NEXT}`, childSchema);

                const matched = [];
                const touchedChildKeys = new Set();
                if (overlay && overlay.size > 0) {
                    for (const [key, entry] of overlay.entries()) {
                        if (entry.schemaName === childSchema && entry.tableName === childTable.name && key >= startKey && key < endKey) {
                            touchedChildKeys.add(key);
                            if (entry.type === 'put') {
                                matched.push({
                                    key,
                                    encodedPk: entry.encodedPk,
                                    row: [...entry.row],
                                    baseRow: entry.baseRow,
                                    baseTxId: entry.baseTxId,
                                    isNew: entry.isNew
                                });
                            }
                        }
                    }
                }

                for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkFkCancellation(session, signal, iterCount);
                    }
                    if (touchedChildKeys.has(entry.key)) {
                        continue;
                    }
                    const row = fromStorageRow(entry.value);
                    const encodedPk = entry.key.split(':').slice(2).join(':');
                    matched.push({
                        key: entry.key,
                        encodedPk,
                        row,
                        baseRow: row,
                        baseTxId: entry.txId,
                        isNew: false
                    });
                }
                return matched;
            }
        }

        const matched = [];
        const touchedChildKeys = new Set();

        if (overlay && overlay.size > 0) {
            for (const [key, entry] of overlay.entries()) {
                if (entry.schemaName === childSchema && entry.tableName === childTable.name) {
                    touchedChildKeys.add(key);
                    if (entry.type === 'put') {
                        const isMatch = childColIndices.every((colIdx, i) =>
                            compareValues(entry.row[colIdx], coercedTargets[i]) === 0
                        );
                        if (isMatch) {
                            matched.push({
                                key,
                                encodedPk: entry.encodedPk,
                                row: [...entry.row],
                                baseRow: entry.baseRow,
                                baseTxId: entry.baseTxId,
                                isNew: entry.isNew
                            });
                        }
                    }
                }
            }
        }

        // Fast path 2: Secondary index lookup on childTable if fk.columns matches an index prefix
        const matchingIndex = this._findMatchingIndex(indexManager, childTable.name, childSchema, fk.columns);
        if (matchingIndex && matchingIndex.indexDef.columns.length >= fk.columns.length) {
            const idxPrefixCols = matchingIndex.indexDef.columns.slice(0, fk.columns.length);
            const orderedIdxTargets = idxPrefixCols.map(c => coercedTargets[fk.columns.indexOf(c)]);
            const orderedIdxColDefs = idxPrefixCols.map(c => childTable.columns.find(col => col.name === c));
            for await (const entry of matchingIndex.scanVersioned(orderedIdxTargets, orderedIdxTargets, orderedIdxColDefs, { readTs })) {
                if ((++iterCount & 0xff) === 0) {
                    await checkFkCancellation(session, signal, iterCount);
                }
                const encodedPk = matchingIndex.extractPKFromKey(entry.key);
                const childRowKey = buildRowKey(childTable.name, encodedPk, childSchema);
                if (touchedChildKeys.has(childRowKey)) {
                    continue;
                }
                const meta = await lsm.getVersionedWithMeta(childRowKey, readTs);
                if (meta !== null) {
                    const row = fromStorageRow(meta.value);
                    matched.push({
                        key: childRowKey,
                        encodedPk,
                        row,
                        baseRow: row,
                        baseTxId: meta.txId,
                        isNew: false
                    });
                }
            }
            return matched;
        }

        // Fallback: versioned range scan of child table
        const { startKey, endKey } = buildRowScanRange(childTable.name, childSchema);
        for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
            if ((++iterCount & 0xff) === 0) {
                await checkFkCancellation(session, signal, iterCount);
            }
            if (touchedChildKeys.has(entry.key)) {
                continue;
            }
            const row = fromStorageRow(entry.value);
            const isMatch = childColIndices.every((colIdx, i) =>
                compareValues(row[colIdx], coercedTargets[i]) === 0
            );
            if (isMatch) {
                const encodedPk = entry.key.split(':').slice(2).join(':');
                matched.push({
                    key: entry.key,
                    encodedPk,
                    row,
                    baseRow: row,
                    baseTxId: entry.txId,
                    isNew: false
                });
            }
        }

        return matched;
    }

    /**
     * Enforces `ON DELETE` referential actions (`NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL`, `SET DEFAULT`)
     * on all referencing child tables when parent rows are deleted.
     * Mutates `stagedOverlay` in place with any cascaded child deletes or updates and acquires row locks
     * on affected child rows when `lockManager` and `lockTxId` are provided.
     *
     * @param {Object} params
     * @param {import('../catalog/TableDescriptor.js').TableDescriptor} params.parentTable
     * @param {string} params.parentSchema
     * @param {Array<{ key: string, row: Array }>} params.deletedParentRows
     * @param {Map<string, Object>} params.stagedOverlay - Working overlay containing the parent deletes
     * @param {import('../catalog/Catalog.js').Catalog} params.catalog
     * @param {import('../storage/lsm/LSMTree.js').LSMTree} params.lsm
     * @param {import('../storage/lsm/IndexManager.js').IndexManager} params.indexManager
     * @param {import('./LockManager.js').LockManager|null} [params.lockManager=null]
     * @param {number|null} [params.lockTxId=null]
     * @param {number} [params.timeoutMs=0]
     * @param {number} [params.readTs=Infinity]
     * @param {AbortSignal|null} [params.signal=null]
     */
    static async applyParentDeletes({
        parentTable,
        parentSchema,
        deletedParentRows,
        stagedOverlay,
        catalog,
        lsm,
        indexManager,
        lockManager = null,
        lockTxId = null,
        timeoutMs = 0,
        readTs = Infinity,
        tx = null,
        signal = null,
        session = null
    }) {
        const referencing = this.findReferencingForeignKeys(catalog, parentSchema, parentTable.name);
        if (referencing.length === 0 || deletedParentRows.length === 0) {
            return;
        }
        let iterCount = 0;

        for (const { childSchema, childTable, fk } of referencing) {
            const action = (fk.onDelete || 'NO ACTION').toUpperCase();
            // Only NO ACTION is deferrable per PostgreSQL semantics; RESTRICT always checks immediately
            if (action === 'NO ACTION' && this.isConstraintDeferred(fk, tx)) {
                continue;
            }
            const parentColIndices = fk.refColumns.map(colName =>
                parentTable.columns.findIndex(c => c.name === colName)
            );

            for (const parentDel of deletedParentRows) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkFkCancellation(session, signal, iterCount);
                }
                const parentKeyValues = parentColIndices.map(idx => parentDel.row[idx]);
                if (parentKeyValues.some(v => v === null || v === undefined)) {
                    continue;
                }

                // If another row with the exact same referenced key remains live (e.g. non-PK unique edge case), skip
                // eslint-disable-next-line no-await-in-loop
                const stillPresent = await this._parentKeyExists({
                    parentTable,
                    parentSchema,
                    refColumns: fk.refColumns,
                    targetValues: parentKeyValues,
                    lsm,
                    indexManager,
                    readTs,
                    overlay: stagedOverlay,
                    session,
                    signal
                });
                if (stillPresent) {
                    continue;
                }

                // eslint-disable-next-line no-await-in-loop
                const childRows = await this.findReferencingChildRows({
                    childTable,
                    childSchema,
                    fk,
                    parentKeyValues,
                    lsm,
                    indexManager,
                    readTs,
                    overlay: stagedOverlay,
                    session,
                    signal
                });

                if (childRows.length === 0) {
                    continue;
                }

                const action = (fk.onDelete || 'NO ACTION').toUpperCase();
                if (action === 'NO ACTION' || action === 'RESTRICT') {
                    throw new ValidationError(
                        `update or delete on table "${parentTable.name}" violates foreign key constraint "${fk.name}" on table "${childTable.name}"`,
                        '23503',
                        { schemaName: childSchema, tableName: childTable.name, constraintName: fk.name }
                    );
                }

                if (action === 'CASCADE') {
                    const cascadedChildDeletes = [];
                    for (const child of childRows) {
                        if (lockManager && lockTxId !== null) {
                            // eslint-disable-next-line no-await-in-loop
                            await lockManager.acquire(lockTxId, child.key, 'EXCLUSIVE', { timeoutMs, signal });
                        }
                        if (child.isNew) {
                            stagedOverlay.delete(child.key);
                        } else {
                            stagedOverlay.set(child.key, {
                                type: 'del',
                                schemaName: childSchema,
                                tableName: childTable.name,
                                encodedPk: child.encodedPk,
                                row: null,
                                baseRow: child.baseRow,
                                baseTxId: child.baseTxId,
                                isNew: false
                            });
                        }
                        cascadedChildDeletes.push({ key: child.key, row: child.row });
                    }

                    // Recursively cascade if childTable is itself a referenced parent table
                    // eslint-disable-next-line no-await-in-loop
                    await this.applyParentDeletes({
                        parentTable: childTable,
                        parentSchema: childSchema,
                        deletedParentRows: cascadedChildDeletes,
                        stagedOverlay,
                        catalog,
                        lsm,
                        indexManager,
                        lockManager,
                        lockTxId,
                        timeoutMs,
                        readTs,
                        tx,
                        signal,
                        session
                    });
                } else if (action === 'SET NULL' || action === 'SET DEFAULT') {
                    const newChildValues = fk.columns.map(colName => {
                        if (action === 'SET DEFAULT') {
                            const colDef = childTable.columns.find(c => c.name === colName);
                            return evaluateColumnDefault(colDef, catalog.tables);
                        }
                        return null;
                    });
                    // eslint-disable-next-line no-await-in-loop
                    await this._updateReferencingChildRows({
                        childTable,
                        childSchema,
                        fk,
                        childRows,
                        newChildValues,
                        stagedOverlay,
                        catalog,
                        lsm,
                        indexManager,
                        lockManager,
                        lockTxId,
                        timeoutMs,
                        readTs,
                        tx,
                        signal,
                        session
                    });
                }
            }
        }
    }

    /**
     * Enforces `ON UPDATE` referential actions (`NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL`, `SET DEFAULT`)
     * on all referencing child tables when parent key columns are modified.
     *
     * @param {Object} params
     * @param {import('../catalog/TableDescriptor.js').TableDescriptor} params.parentTable
     * @param {string} params.parentSchema
     * @param {Array<{ key: string, newKey: string, row: Array, newRow: Array }>} params.updatedParentRows
     * @param {Map<string, Object>} params.stagedOverlay - Working overlay containing the parent updates
     * @param {import('../catalog/Catalog.js').Catalog} params.catalog
     * @param {import('../storage/lsm/LSMTree.js').LSMTree} params.lsm
     * @param {import('../storage/lsm/IndexManager.js').IndexManager} params.indexManager
     * @param {import('./LockManager.js').LockManager|null} [params.lockManager=null]
     * @param {number|null} [params.lockTxId=null]
     * @param {number} [params.timeoutMs=0]
     * @param {number} [params.readTs=Infinity]
     * @param {AbortSignal|null} [params.signal=null]
     */
    static async applyParentUpdates({
        parentTable,
        parentSchema,
        updatedParentRows,
        stagedOverlay,
        catalog,
        lsm,
        indexManager,
        lockManager = null,
        lockTxId = null,
        timeoutMs = 0,
        readTs = Infinity,
        tx = null,
        signal = null,
        session = null
    }) {
        const referencing = this.findReferencingForeignKeys(catalog, parentSchema, parentTable.name);
        if (referencing.length === 0 || updatedParentRows.length === 0) {
            return;
        }
        let iterCount = 0;

        for (const { childSchema, childTable, fk } of referencing) {
            const action = (fk.onUpdate || 'NO ACTION').toUpperCase();
            if (action === 'NO ACTION' && this.isConstraintDeferred(fk, tx)) {
                continue;
            }
            const parentColIndices = fk.refColumns.map(colName =>
                parentTable.columns.findIndex(c => c.name === colName)
            );

            for (const parentUpd of updatedParentRows) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkFkCancellation(session, signal, iterCount);
                }
                const oldValues = parentColIndices.map(idx => parentUpd.row[idx]);
                const newValues = parentColIndices.map(idx => parentUpd.newRow[idx]);

                // If the referenced parent column(s) did not change on this row, no FK action is triggered
                const changed = oldValues.some((oldVal, i) => compareValues(oldVal, newValues[i]) !== 0);
                if (!changed || oldValues.some(v => v === null || v === undefined)) {
                    continue;
                }

                // eslint-disable-next-line no-await-in-loop
                const childRows = await this.findReferencingChildRows({
                    childTable,
                    childSchema,
                    fk,
                    parentKeyValues: oldValues,
                    lsm,
                    indexManager,
                    readTs,
                    overlay: stagedOverlay,
                    session,
                    signal
                });

                if (childRows.length === 0) {
                    continue;
                }

                const action = (fk.onUpdate || 'NO ACTION').toUpperCase();
                if (action === 'NO ACTION' || action === 'RESTRICT') {
                    // Check if the old key value is still satisfied by another parent row (e.g. key swap in same statement)
                    // eslint-disable-next-line no-await-in-loop
                    const oldStillExists = await this._parentKeyExists({
                        parentTable,
                        parentSchema,
                        refColumns: fk.refColumns,
                        targetValues: oldValues,
                        lsm,
                        indexManager,
                        readTs,
                        overlay: stagedOverlay,
                        session,
                        signal
                    });
                    if (!oldStillExists) {
                        throw new ValidationError(
                            `update or delete on table "${parentTable.name}" violates foreign key constraint "${fk.name}" on table "${childTable.name}"`,
                            '23503',
                            { schemaName: childSchema, tableName: childTable.name, constraintName: fk.name }
                        );
                    }
                    continue;
                }

                if (action === 'CASCADE') {
                    // eslint-disable-next-line no-await-in-loop
                    await this._updateReferencingChildRows({
                        childTable,
                        childSchema,
                        fk,
                        childRows,
                        newChildValues: newValues,
                        stagedOverlay,
                        catalog,
                        lsm,
                        indexManager,
                        lockManager,
                        lockTxId,
                        timeoutMs,
                        readTs,
                        tx,
                        signal,
                        session
                    });
                } else if (action === 'SET NULL' || action === 'SET DEFAULT') {
                    const nullValues = fk.columns.map(colName => {
                        if (action === 'SET DEFAULT') {
                            const colDef = childTable.columns.find(c => c.name === colName);
                            return evaluateColumnDefault(colDef, catalog.tables);
                        }
                        return null;
                    });
                    // eslint-disable-next-line no-await-in-loop
                    await this._updateReferencingChildRows({
                        childTable,
                        childSchema,
                        fk,
                        childRows,
                        newChildValues: nullValues,
                        stagedOverlay,
                        catalog,
                        lsm,
                        indexManager,
                        lockManager,
                        lockTxId,
                        timeoutMs,
                        readTs,
                        tx,
                        signal,
                        session
                    });
                }
            }
        }
    }

    /**
     * Applies a cascaded column update (`ON UPDATE CASCADE` or `ON DELETE/UPDATE SET NULL`)
     * to a list of referencing child rows in `stagedOverlay`, handling child PK moves, NOT NULL
     * and UNIQUE checks, and recursive child-to-grandchild cascades.
     * @private
     */
    static async _updateReferencingChildRows({
        childTable,
        childSchema,
        fk,
        childRows,
        newChildValues,
        stagedOverlay,
        catalog,
        lsm,
        indexManager,
        lockManager,
        lockTxId,
        timeoutMs,
        readTs,
        tx = null,
        signal = null,
        session = null
    }) {
        const childColIndices = fk.columns.map(colName =>
            childTable.columns.findIndex(c => c.name === colName)
        );
        const pkColNames = getTablePkColumns(childTable);
        const pkColIndices = pkColNames.map(name => childTable.columns.findIndex(c => c.name === name));
        const pkColDefs = pkColIndices.map(idx => childTable.columns[idx]);
        const pkColIndexSet = new Set(pkColIndices.filter(idx => idx >= 0));
        const hasPk = pkColIndices.length > 0 && pkColIndices.every(idx => idx >= 0);
        const pkLabel = pkColNames.join(', ');

        const cascadedUpdates = [];

        for (const child of childRows) {
            if (lockManager && lockTxId !== null) {
                // eslint-disable-next-line no-await-in-loop
                await lockManager.acquire(lockTxId, child.key, 'EXCLUSIVE', { timeoutMs, signal });
            }

            const newRow = [...child.row];
            let pkWasUpdated = false;

            for (let i = 0; i < childColIndices.length; i++) {
                const colIdx = childColIndices[i];
                const colDef = childTable.columns[colIdx];
                const rawVal = newChildValues[i];
                if ((rawVal === null || rawVal === undefined) && (colDef.notNull || colDef.primaryKey)) {
                    throw new ValidationError(
                        `null value in column "${colDef.name}" of relation "${childTable.name}" violates not-null constraint`,
                        '23502',
                        { schemaName: childSchema, tableName: childTable.name, columnName: colDef.name }
                    );
                }
                const casted = validateAndCastValue(rawVal, colDef, null, { schemaName: childSchema, tableName: childTable.name });
                if (pkColIndexSet.has(colIdx) && compareValues(newRow[colIdx], casted) !== 0) {
                    pkWasUpdated = true;
                }
                newRow[colIdx] = casted;
            }

            let newEncodedPk = child.encodedPk;
            let newKey = child.key;
            if (pkWasUpdated && hasPk) {
                const pkValues = pkColIndices.map(idx => newRow[idx]);
                newEncodedPk = encodeCompositePrimaryKey(pkValues, pkColDefs);
                newKey = buildRowKey(childTable.name, newEncodedPk, childSchema);
                if (lockManager && lockTxId !== null && newKey !== child.key) {
                    // eslint-disable-next-line no-await-in-loop
                    await lockManager.acquire(lockTxId, newKey, 'EXCLUSIVE', { timeoutMs, signal });
                }
            }

            if (newKey === child.key) {
                stagedOverlay.set(child.key, {
                    type: 'put',
                    schemaName: childSchema,
                    tableName: childTable.name,
                    encodedPk: child.encodedPk,
                    row: newRow,
                    baseRow: child.baseRow,
                    baseTxId: child.baseTxId,
                    isNew: child.isNew
                });
            } else {
                // Vacate old child PK
                if (child.isNew) {
                    stagedOverlay.delete(child.key);
                } else {
                    stagedOverlay.set(child.key, {
                        type: 'del',
                        schemaName: childSchema,
                        tableName: childTable.name,
                        encodedPk: child.encodedPk,
                        row: null,
                        baseRow: child.baseRow,
                        baseTxId: child.baseTxId,
                        isNew: false
                    });
                }

                // Place updated child row at newKey
                const targetOv = stagedOverlay.get(newKey);
                const pkConstraintName = childTable.primaryKeyConstraintName || `${childTable.name}_pkey`;
                if (targetOv && targetOv.type === 'put') {
                    throw new ValidationError(
                        `Duplicate key value violates unique constraint on ${pkLabel}`,
                        '23505',
                        { schemaName: childSchema, tableName: childTable.name, constraintName: pkConstraintName }
                    );
                }
                if (targetOv && targetOv.type === 'del') {
                    stagedOverlay.set(newKey, {
                        type: 'put',
                        schemaName: childSchema,
                        tableName: childTable.name,
                        encodedPk: newEncodedPk,
                        row: newRow,
                        baseRow: targetOv.baseRow,
                        baseTxId: targetOv.baseTxId,
                        isNew: false
                    });
                } else {
                    // eslint-disable-next-line no-await-in-loop
                    const existing = await lsm.getVersionedWithMeta(newKey, readTs);
                    if (existing !== null) {
                        throw new ValidationError(
                            `Duplicate key value violates unique constraint on ${pkLabel}`,
                            '23505',
                            { schemaName: childSchema, tableName: childTable.name, constraintName: pkConstraintName }
                        );
                    }
                    stagedOverlay.set(newKey, {
                        type: 'put',
                        schemaName: childSchema,
                        tableName: childTable.name,
                        encodedPk: newEncodedPk,
                        row: newRow,
                        baseRow: null,
                        baseTxId: null,
                        isNew: true
                    });
                }
            }

            // Validate any other foreign keys on childTable
            // eslint-disable-next-line no-await-in-loop
            await this.validateChildRow({
                childTable,
                childSchema,
                childRow: newRow,
                catalog,
                lsm,
                indexManager,
                readTs,
                overlay: stagedOverlay,
                tx,
                session,
                signal
            });

            cascadedUpdates.push({
                key: child.key,
                newKey,
                row: child.row,
                newRow
            });
        }

        // Validate secondary UNIQUE constraints on childTable after applying cascaded updates
        if (indexManager) {
            const overlayExcludedPKs = new Set();
            const overlayLiveRows = [];
            for (const entry of stagedOverlay.values()) {
                if (entry.schemaName === childSchema && entry.tableName === childTable.name) {
                    if (!entry.isNew) {
                        overlayExcludedPKs.add(entry.encodedPk);
                    }
                    if (entry.type === 'put') {
                        overlayLiveRows.push({ encodedPk: entry.encodedPk, row: entry.row });
                    }
                }
            }
            for (const live of overlayLiveRows) {
                const otherLive = overlayLiveRows.filter(r => r.encodedPk !== live.encodedPk);
                // eslint-disable-next-line no-await-in-loop
                const uniqueViolation = await indexManager.checkUniqueConstraints(
                    live.row,
                    childTable,
                    childTable.name,
                    live.encodedPk,
                    childSchema,
                    { readTs, overlayExcludedPKs, overlayAddedRows: otherLive }
                );
                if (uniqueViolation.violated) {
                    throw new ValidationError(
                        `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                        '23505',
                        { schemaName: childSchema, tableName: childTable.name, constraintName: uniqueViolation.indexName }
                    );
                }
            }
        }

        // Recursively cascade if childTable's own referenced key columns were updated
        await this.applyParentUpdates({
            parentTable: childTable,
            parentSchema: childSchema,
            updatedParentRows: cascadedUpdates,
            stagedOverlay,
            catalog,
            lsm,
            indexManager,
            lockManager,
            lockTxId,
            timeoutMs,
            readTs,
            tx,
            signal,
            session
        });
    }

    /**
     * Re-validates foreign key constraints affected by `overlay` against storage at `readTs`
     * plus `overlay`. Used both at `COMMIT` time (with `validateAll: true`, `readTs: Infinity`
     * under `commitMutex`) and mid-transaction when `SET CONSTRAINTS ... IMMEDIATE` runs.
     *
     * @param {Object} params
     * @param {Map<string, Object>} params.overlay
     * @param {import('../catalog/Catalog.js').Catalog} params.catalog
     * @param {import('../storage/lsm/LSMTree.js').LSMTree} params.lsm
     * @param {import('../storage/lsm/IndexManager.js').IndexManager} params.indexManager
     * @param {Object|null} [params.tx=null]
     * @param {Set<string>|null} [params.constraintFilter=null] - Optional lowercase FK names to validate
     * @param {boolean} [params.validateAll=true] - When true, validates even currently deferred FKs
     * @param {number} [params.readTs=Infinity]
     */
    static async validateCommitOverlay({
        overlay,
        catalog,
        lsm,
        indexManager,
        tx = null,
        constraintFilter = null,
        validateAll = true,
        readTs = Infinity
    }) {
        if (!overlay || overlay.size === 0) {
            return;
        }

        const shouldCheckFk = (fk) => {
            if (constraintFilter) {
                return constraintFilter.has(String(fk.name || '').toLowerCase());
            }
            if (validateAll) {
                return true;
            }
            return !this.isConstraintDeferred(fk, tx);
        };

        for (const entry of overlay.values()) {
            const table = catalog.resolveTable(entry.schemaName, entry.tableName);
            if (!table) continue;

            if (entry.type === 'put') {
                // 1. Validate child row's foreign keys against storage + overlay
                if (Array.isArray(table.foreignKeys) && table.foreignKeys.length > 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await this.validateChildRow({
                        childTable: table,
                        childSchema: entry.schemaName,
                        childRow: entry.row,
                        catalog,
                        lsm,
                        indexManager,
                        readTs,
                        overlay,
                        tx: validateAll ? null : tx,
                        constraintFilter
                    });
                }

                // 2. If this put modified a referenced parent key in-place, verify no child row still points to old key
                if (!entry.isNew && entry.baseRow) {
                    const referencing = this.findReferencingForeignKeys(catalog, entry.schemaName, entry.tableName);
                    for (const { childSchema, childTable, fk } of referencing) {
                        if (!shouldCheckFk(fk)) {
                            continue;
                        }
                        const parentColIndices = fk.refColumns.map(colName =>
                            table.columns.findIndex(c => c.name === colName)
                        );
                        const oldValues = parentColIndices.map(idx => entry.baseRow[idx]);
                        const newValues = parentColIndices.map(idx => entry.row[idx]);
                        const changed = oldValues.some((v, i) => compareValues(v, newValues[i]) !== 0);
                        if (!changed || oldValues.some(v => v === null || v === undefined)) {
                            continue;
                        }
                        // eslint-disable-next-line no-await-in-loop
                        const oldStillExists = await this._parentKeyExists({
                            parentTable: table,
                            parentSchema: entry.schemaName,
                            refColumns: fk.refColumns,
                            targetValues: oldValues,
                            lsm,
                            indexManager,
                            readTs,
                            overlay
                        });
                        if (oldStillExists) {
                            continue;
                        }
                        // eslint-disable-next-line no-await-in-loop
                        const referencingChildren = await this.findReferencingChildRows({
                            childTable,
                            childSchema,
                            fk,
                            parentKeyValues: oldValues,
                            lsm,
                            indexManager,
                            readTs,
                            overlay
                        });
                        if (referencingChildren.length > 0) {
                            throw new ValidationError(
                                `update or delete on table "${table.name}" violates foreign key constraint "${fk.name}" on table "${childTable.name}"`,
                                '23503',
                                { schemaName: childSchema, tableName: childTable.name, constraintName: fk.name }
                            );
                        }
                    }
                }
            } else if (entry.type === 'del' && entry.baseRow) {
                // 3. Verify no live child row still references a deleted parent row
                const referencing = this.findReferencingForeignKeys(catalog, entry.schemaName, entry.tableName);
                for (const { childSchema, childTable, fk } of referencing) {
                    if (!shouldCheckFk(fk)) {
                        continue;
                    }
                    const parentColIndices = fk.refColumns.map(colName =>
                        table.columns.findIndex(c => c.name === colName)
                    );
                    const oldValues = parentColIndices.map(idx => entry.baseRow[idx]);
                    if (oldValues.some(v => v === null || v === undefined)) {
                        continue;
                    }
                    // eslint-disable-next-line no-await-in-loop
                    const oldStillExists = await this._parentKeyExists({
                        parentTable: table,
                        parentSchema: entry.schemaName,
                        refColumns: fk.refColumns,
                        targetValues: oldValues,
                        lsm,
                        indexManager,
                        readTs,
                        overlay
                    });
                    if (oldStillExists) {
                        continue;
                    }
                    // eslint-disable-next-line no-await-in-loop
                    const referencingChildren = await this.findReferencingChildRows({
                        childTable,
                        childSchema,
                        fk,
                        parentKeyValues: oldValues,
                        lsm,
                        indexManager,
                        readTs,
                        overlay
                    });
                    if (referencingChildren.length > 0) {
                        throw new ValidationError(
                            `update or delete on table "${table.name}" violates foreign key constraint "${fk.name}" on table "${childTable.name}"`,
                            '23503',
                            { schemaName: childSchema, tableName: childTable.name, constraintName: fk.name }
                        );
                    }
                }
            }
        }
    }

    /**
     * Flushes a staged overlay (including any cascaded foreign key child deletes or updates)
     * atomically via `unifiedWal`. When `deferDurability` is true and `stageMultiLSMBatch`
     * is available, stages the batch under `commitMutex` without awaiting `fsync()` and returns
     * `{ deferred: true, durabilityPromise, commitTs, statDeltas }` so the caller finishes
     * durability wait and `publishCommitTs` outside `commitMutex`.
     *
     * @param {Object} params
     * @param {Map<string, Object>} params.overlay
     * @param {import('../catalog/Catalog.js').Catalog} params.catalog
     * @param {import('../storage/lsm/IndexManager.js').IndexManager} params.indexManager
     * @param {import('../storage/lsm/UnifiedWal.js').UnifiedWal} params.unifiedWal
     * @param {import('./TransactionManager.js').TransactionManager|null} params.txManager
     * @param {string|null} [params.syncCommitMode=null] - Per-statement `synchronous_commit` override
     * @param {boolean} [params.skipBackpressureWait=false] - Skip LSM backpressure wait if caller waited outside `commitMutex`
     * @param {boolean} [params.deferDurability=false] - Return `{ deferred: true, durabilityPromise, commitTs, statDeltas }` without awaiting fsync
     * @returns {Promise<{ deferred: boolean, durabilityPromise?: Promise<void>, commitTs?: number|null, statDeltas?: Map<string, number> }>}
     */
    static async commitAutocommitOverlay({
        overlay,
        catalog,
        indexManager,
        unifiedWal,
        txManager,
        syncCommitMode = null,
        skipBackpressureWait = false,
        deferDurability = false
    }) {
        if (!overlay || overlay.size === 0) {
            return { deferred: false };
        }

        const commitTs = txManager ? await txManager.allocateCommitTs() : null;
        const primaryDeletes = [];
        const primaryPuts = [];
        const indexDeletes = new Map();
        const indexPuts = new Map();
        const statDeltas = new Map();

        const pushGrouped = (groupedMap) => {
            for (const [indexName, entries] of groupedMap) {
                for (const idxEntry of entries) {
                    const isDel = idxEntry.type === 'del' || idxEntry.value?._mvccDel === true;
                    const bucket = isDel ? indexDeletes : indexPuts;
                    if (!bucket.has(indexName)) bucket.set(indexName, []);
                    bucket.get(indexName).push(idxEntry);
                }
            }
        };

        for (const [key, entry] of overlay.entries()) {
            const qualifiedTable = `${entry.schemaName}.${entry.tableName}`;
            const table = catalog.resolveTable(entry.schemaName, entry.tableName);
            const versionedKey = commitTs !== null ? encodeVersionedKey(key, commitTs) : key;

            if (entry.type === 'put') {
                primaryPuts.push({ type: 'put', key: versionedKey, value: toStorageRow(entry.row) });
                if (entry.isNew) {
                    statDeltas.set(qualifiedTable, (statDeltas.get(qualifiedTable) ?? 0) + 1);
                    if (table && indexManager) {
                        pushGrouped(indexManager.buildInsertEntriesGrouped(
                            entry.row, entry.encodedPk, table, entry.tableName, entry.schemaName, commitTs
                        ));
                    }
                } else if (table && indexManager) {
                    pushGrouped(indexManager.buildUpdateEntriesGrouped(
                        entry.baseRow, entry.row, entry.encodedPk, entry.encodedPk,
                        table, entry.tableName, entry.schemaName, commitTs
                    ));
                }
            } else {
                if (commitTs !== null) {
                    primaryDeletes.push({ type: 'put', key: versionedKey, value: MVCC_TOMBSTONE });
                } else {
                    primaryDeletes.push({ type: 'del', key });
                }
                statDeltas.set(qualifiedTable, (statDeltas.get(qualifiedTable) ?? 0) - 1);
                if (table && indexManager) {
                    pushGrouped(indexManager.buildDeleteEntriesGrouped(
                        entry.baseRow, entry.encodedPk, table, entry.tableName, entry.schemaName, commitTs
                    ));
                }
            }
        }

        const lsmBatches = new Map();
        const primaryEntries = [...primaryDeletes, ...primaryPuts];
        if (primaryEntries.length > 0) {
            lsmBatches.set('primary', primaryEntries);
        }
        const allIndexNames = new Set([...indexDeletes.keys(), ...indexPuts.keys()]);
        for (const indexName of allIndexNames) {
            const merged = [
                ...(indexDeletes.get(indexName) || []),
                ...(indexPuts.get(indexName) || [])
            ];
            if (merged.length > 0) {
                lsmBatches.set(indexName, merged);
            }
        }

        if (lsmBatches.size > 0) {
            if (deferDurability && txManager && commitTs !== null && typeof unifiedWal.stageMultiLSMBatch === 'function') {
                txManager.registerPendingCommit(commitTs);
                try {
                    const { durabilityPromise } = await unifiedWal.stageMultiLSMBatch(lsmBatches, {
                        syncCommitMode,
                        skipBackpressureWait
                    });
                    return { deferred: true, durabilityPromise, commitTs, statDeltas };
                } catch (err) {
                    txManager.abortPendingCommit(commitTs);
                    await txManager.persistAbortedCommits().catch(() => {});
                    throw err;
                }
            }

            if (txManager && commitTs !== null) {
                txManager.registerPendingCommit(commitTs);
            }
            try {
                await unifiedWal.multiLSMBatch(lsmBatches, {
                    syncCommitMode,
                    skipBackpressureWait
                });
            } catch (err) {
                if (txManager && commitTs !== null) {
                    txManager.abortPendingCommit(commitTs);
                    await txManager.persistAbortedCommits().catch(() => {});
                }
                throw err;
            }
        }
        if (txManager && commitTs !== null) {
            txManager.publishCommitTs(commitTs);
        }
        for (const [qualifiedName, delta] of statDeltas) {
            if (delta !== 0) {
                catalog.updateStats(qualifiedName, delta);
            }
        }
        return { deferred: false };
    }
}
