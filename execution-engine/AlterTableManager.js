import ValidationError from './errors/ValidationError.js';
import { ForeignKeyManager } from './ForeignKeyManager.js';
import {
    encodeCompositePrimaryKey,
    fromStorageRow,
    serializeKeyValue,
    toStorageRow
} from './ValueUtils.js';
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
    allocatedCommitTs = null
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
    if (!skipValidation) {
        const seenEncodedPks = new Set();
        for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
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
    readTs = Infinity
}) {
    const parentSchema = fk.refSchema ?? childSchema;
    const parentTable = catalog.resolveTable(parentSchema, fk.refTable);
    if (!parentTable) {
        throw new ValidationError(`Referenced table "${fk.refTable}" does not exist`, '42P01');
    }

    const fkColIndices = fk.columns.map(colName => childTable.columns.findIndex(c => c.name === colName));
    const verifiedKeys = new Set();
    const { startKey, endKey } = buildRowScanRange(childTable.name, childSchema);

    for await (const entry of lsm.scanVersioned(startKey, endKey, readTs)) {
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
