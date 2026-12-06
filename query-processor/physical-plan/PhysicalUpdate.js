import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { GucRegistry } from '../../execution-engine/GucRegistry.js';
import {
    checkOverlayUniqueConstraints,
    getSupersededIndexNames,
    hasCatalogOverlay
} from '../../execution-engine/TransactionCatalogOverlay.js';
import { compareValues, encodeCompositePrimaryKey, fromStorageRow, toStorageRow, validateAndCastValue } from '../../execution-engine/ValueUtils.js';
import { parseLockTimeoutMs } from '../../execution-engine/LockManager.js';
import { ForeignKeyManager } from '../../execution-engine/ForeignKeyManager.js';
import { evaluateColumnDefault } from '../../execution-engine/DefaultUtils.js';
import { enforceCheckConstraints } from '../../execution-engine/CheckConstraintUtils.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { buildRowKey } from '../../storage/lsm/keyUtils.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../../storage/lsm/mvccUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

/**
 * Transitions an active transaction to failed state ('E') when trackFailedTransaction
 * is enabled (PgWire), or rolls it back immediately for legacy TCP JSON clients,
 * releasing any pinned MVCC snapshot, held row locks, and active SSI state.
 * @param {Object|null} session - Active session object
 */
function handleUpdateTransactionError(session) {
    if (!session?.transaction) return;
    const tx = session.transaction;
    const hasSavepoints = Array.isArray(tx.savepoints) && tx.savepoints.length > 0;
    if (session.trackFailedTransaction || hasSavepoints) {
        if (!hasSavepoints) {
            if (tx.snapshot && tx.txManager) {
                tx.txManager.releaseSnapshot(tx.snapshot);
                tx.snapshot = null;
            }
            if (tx.lockManager) {
                tx.lockManager.releaseAll(tx.txId);
            }
            if (!tx.committed && tx.ssiRegistered && tx.ssiManager) {
                tx.ssiManager.abortTransaction(tx.txId);
                tx.ssiRegistered = false;
            }
        }
        tx.failed = true;
        return;
    }
    if (tx.snapshot && tx.txManager) {
        tx.txManager.releaseSnapshot(tx.snapshot);
        tx.snapshot = null;
    }
    if (tx.lockManager) {
        tx.lockManager.releaseAll(tx.txId);
    }
    if (!tx.committed && tx.ssiRegistered && tx.ssiManager) {
        tx.ssiManager.abortTransaction(tx.txId);
        tx.ssiRegistered = false;
    }
    if (tx.preTxGucs) {
        const gucs = GucRegistry.ensureSession(session);
        gucs.restore(tx.preTxGucs);
        session.searchPath = gucs.getSearchPathArray();
    }
    session.transaction = null;
}

/**
 * Replaces the target table's row within a single-table or joined `rowData` container.
 * @param {Array|Object} rowData - Original row container
 * @param {Array} replacementRow - Refreshed or updated target row
 * @param {string} qualifiedKey - `{schema}.{table}` key
 * @param {string} tableName - Unqualified table name
 * @param {string|null|undefined} targetAlias - Optional target table alias
 * @returns {Array|Object}
 */
function replaceTargetRow(rowData, replacementRow, qualifiedKey, tableName, targetAlias) {
    if (!Array.isArray(rowData) && typeof rowData === 'object' && rowData !== null) {
        const cloned = { ...rowData };
        if (Object.hasOwn(rowData, qualifiedKey)) cloned[qualifiedKey] = replacementRow;
        if (Object.hasOwn(rowData, tableName)) cloned[tableName] = replacementRow;
        if (targetAlias && Object.hasOwn(rowData, targetAlias)) cloned[targetAlias] = replacementRow;
        return cloned;
    }
    return replacementRow;
}

export class PhysicalUpdate extends PhysicalNode {
    /**
     * @param {PhysicalNode} input - Child operator supplying candidate rows
     * @param {string} tableName - Target table name
     * @param {Array<Object>} updates - Bound SET assignments
     * @param {Array<Object>|null} returning - Optional RETURNING list
     * @param {string} [schema='public'] - Target schema name
     * @param {Object|null} [filterPredicate=null] - Original bound WHERE expression for EvalPlanQual
     */
    constructor(input, tableName, updates, returning, schema = 'public', filterPredicate = null) {
        super('PhysicalUpdate', [input]);
        this.tableName = tableName;
        this.updates = updates;
        this.returning = returning;
        this.schema = schema ?? 'public';
        this.filterPredicate = filterPredicate;
    }

    /**
     * Re-evaluates the original WHERE predicate against an EvalPlanQual-refreshed row.
     * @param {Array|Object} evalRow - Refreshed row data
     * @param {Object} ctx - Execution context
     * @returns {Promise<boolean>}
     * @private
     */
    async _matchesWhere(evalRow, ctx) {
        if (!this.filterPredicate) {
            return true;
        }
        const matched = ctx.subqueryExecutor
            ? await evaluateExpressionAsync(
                ctx.tables, this.filterPredicate, evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
            )
            : evaluateExpression(
                ctx.tables, this.filterPredicate, evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, false, ctx.session, ctx.params
            );
        return Boolean(matched);
    }

    async *execute(ctx) {
        const table = ctx.tables.get(`${this.schema}.${this.tableName}`);
        const pkColNames = table
            ? (typeof table.getPrimaryKeyColumns === 'function'
                ? table.getPrimaryKeyColumns()
                : (table.primaryKey ? [table.primaryKey] : []))
            : [];
        const pkColIndices = pkColNames.map(name => table.columns.findIndex(c => c.name === name));
        const pkColDefs = pkColIndices.map(idx => table.columns[idx]);
        const pkColIndexSet = new Set(pkColIndices.filter(idx => idx >= 0));
        const hasPk = pkColIndices.length > 0 && pkColIndices.every(idx => idx >= 0);
        const pkLabel = pkColNames.join(', ');
        const qualifiedKey = `${this.schema}.${this.tableName}`;
        const targetAlias = ctx.fromClause?.left?.alias;

        // Materialize candidate rows before acquiring write locks or mutating storage to
        // prevent the Halloween problem and sort keys deterministically to avoid bulk-update deadlocks.
        const candidates = [];
        const seenSourceKeys = new Set();
        let iterCount = 0;
        checkCancellation(ctx.session);

        for await (const rowData of this.children[0].execute(ctx)) {
            if ((++iterCount & 0xff) === 0) {
                await checkCancellationAndYield(ctx.session, iterCount);
            }
            const row = rowData[qualifiedKey] || rowData[this.tableName] || (targetAlias ? rowData[targetAlias] : null) || rowData;
            const key = row._meta.key;
            if (seenSourceKeys.has(key)) {
                continue;
            }
            seenSourceKeys.add(key);

            candidates.push({
                rowData,
                row,
                key,
                scannedTxId: row._meta.txId ?? null
            });
        }

        if (candidates.length === 0) {
            return;
        }

        candidates.sort((a, b) => (a.key < b.key ? -1 : (a.key > b.key ? 1 : 0)));

        const tx = ctx.session?.transaction || null;
        const isAutocommit = !tx;
        const ownsEphemeralLock = isAutocommit && !ctx.session?._ephemeralTxId;
        const lockTxId = tx
            ? tx.txId
            : (ctx.session?._ephemeralTxId ?? (ctx.lockManager && ctx.txManager ? ctx.txManager.allocateEphemeralTxId() : null));
        const isolationLevel = tx ? (tx.isolationLevel || 'read committed') : 'read committed';
        const isSnapshotIsolation = isolationLevel === 'repeatable read' || isolationLevel === 'serializable';
        const timeoutMs = parseLockTimeoutMs(ctx.gucs?.getOrNull('lock_timeout'));
        const signal = ctx.session?.activeQueryController?.signal ?? null;
        const readTs = ctx.readTs ?? Infinity;
        const plannedUpdates = [];

        try {
            for (const candidate of candidates) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                const { rowData, row, key, scannedTxId } = candidate;
                const alreadyHeld = (ctx.lockManager && lockTxId !== null)
                    ? ctx.lockManager.hasLock(lockTxId, key)
                    : false;

                if (ctx.lockManager && lockTxId !== null) {
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.lockManager.acquire(lockTxId, key, 'EXCLUSIVE', { timeoutMs, signal });
                }

                let effectiveRow = row;
                let effectiveRowData = rowData;
                let effectiveBaseTxId = scannedTxId;

                if (!tx?.writeOverlay?.has(key)) {
                    // eslint-disable-next-line no-await-in-loop
                    const latest = await ctx.lsm.getVersionedWithMeta(key, Infinity);
                    const concurrentlyModified =
                        latest === null ||
                        latest.txId > readTs ||
                        latest.txId !== scannedTxId;

                    if (concurrentlyModified) {
                        if (isSnapshotIsolation) {
                            handleUpdateTransactionError(ctx.session);
                            throw new ValidationError(
                                'could not serialize access due to concurrent update',
                                '40001'
                            );
                        }
                        if (latest === null) {
                            if (!alreadyHeld && ctx.lockManager && lockTxId !== null) {
                                ctx.lockManager.releaseKey(lockTxId, key);
                            }
                            continue;
                        }

                        effectiveRow = fromStorageRow(latest.value);
                        effectiveRow._meta = { key, txId: latest.txId };
                        effectiveBaseTxId = latest.txId;
                        effectiveRowData = replaceTargetRow(rowData, effectiveRow, qualifiedKey, this.tableName, targetAlias);

                        // eslint-disable-next-line no-await-in-loop
                        if (!(await this._matchesWhere(effectiveRowData, ctx))) {
                            if (!alreadyHeld && ctx.lockManager && lockTxId !== null) {
                                ctx.lockManager.releaseKey(lockTxId, key);
                            }
                            continue;
                        }
                    }
                }

                // Evaluate SET expressions against the locked (and possibly EPQ-refreshed) row
                const newRow = [...effectiveRow];
                let pkWasUpdated = false;

                for (const update of this.updates) {
                    const colIndex = table.columns.findIndex(c => c.name === update.column);
                    if (colIndex === -1) {
                        handleUpdateTransactionError(ctx.session);
                        throw new ValidationError(`Column ${update.column} does not exist in table ${table.name}`, '42703');
                    }

                    let newValue;
                    if (update.value.type === 'DEFAULT' || update.value.type === 'BoundDefault') {
                        try {
                            newValue = evaluateColumnDefault(table.columns[colIndex], ctx.tables, ctx.session);
                        } catch (err) {
                            handleUpdateTransactionError(ctx.session);
                            throw err;
                        }
                    } else if (update.value.type === 'NULL') {
                        newValue = null;
                    } else {
                        try {
                            if (ctx.subqueryExecutor) {
                                // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                                newValue = await evaluateExpressionAsync(
                                    ctx.tables, update.value, effectiveRowData, ctx.columns,
                                    ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                                );
                            } else {
                                newValue = evaluateExpression(
                                    ctx.tables, update.value, effectiveRowData, ctx.columns,
                                    ctx.selectExpressions, ctx.fromClause, false, ctx.session, ctx.params
                                );
                            }
                        } catch (err) {
                            handleUpdateTransactionError(ctx.session);
                            throw err;
                        }
                    }

                    try {
                        newRow[colIndex] = validateAndCastValue(newValue, table.columns[colIndex], ctx.session, {
                            schemaName: this.schema,
                            tableName: this.tableName
                        });
                    } catch (err) {
                        handleUpdateTransactionError(ctx.session);
                        throw new ValidationError(err.message, err.sqlState, err);
                    }

                    if (pkColIndexSet.has(colIndex) && compareValues(effectiveRow[colIndex], newRow[colIndex]) !== 0) {
                        pkWasUpdated = true;
                    }
                }

                for (let i = 0; i < table.columns.length; i++) {
                    const colDef = table.columns[i];
                    if ((colDef.notNull || colDef.primaryKey) && (newRow[i] === null || newRow[i] === undefined)) {
                        handleUpdateTransactionError(ctx.session);
                        throw new ValidationError(
                            `NULL value not allowed for column ${colDef.name}`,
                            '23502',
                            { schemaName: this.schema, tableName: this.tableName, columnName: colDef.name }
                        );
                    }
                }

                try {
                    enforceCheckConstraints(table, newRow, ctx.tables, ctx.session, ctx.catalog);
                } catch (err) {
                    handleUpdateTransactionError(ctx.session);
                    throw err;
                }

                const encodedPk = key.split(':').slice(2).join(':');
                let newEncodedPk = encodedPk;
                let newKey = key;

                if (pkWasUpdated && hasPk) {
                    const pkValues = [];
                    for (let i = 0; i < pkColIndices.length; i++) {
                        const pkValue = newRow[pkColIndices[i]];
                        if (pkValue === null || pkValue === undefined) {
                            handleUpdateTransactionError(ctx.session);
                            throw new ValidationError(
                                `NULL value not allowed for primary key column ${pkColNames[i]}`,
                                '23502',
                                { schemaName: this.schema, tableName: this.tableName, columnName: pkColNames[i] }
                            );
                        }
                        pkValues.push(pkValue);
                    }

                    newEncodedPk = encodeCompositePrimaryKey(pkValues, pkColDefs);
                    newKey = buildRowKey(this.tableName, newEncodedPk, this.schema);
                }

                const yieldedRow = replaceTargetRow(effectiveRowData, newRow, qualifiedKey, this.tableName, targetAlias);

                plannedUpdates.push({
                    key,
                    newKey,
                    row: effectiveRow,
                    newRow,
                    encodedPk,
                    newEncodedPk,
                    pkWasUpdated,
                    pkColName: pkLabel,
                    baseTxId: effectiveBaseTxId,
                    yieldedRow
                });
            }

            if (plannedUpdates.length === 0) {
                return;
            }

            // Acquire EXCLUSIVE locks on moved primary keys in sorted order OUTSIDE commitMutex
            if (ctx.lockManager && lockTxId !== null) {
                const movedNewKeys = [...new Set(
                    plannedUpdates.filter(u => u.newKey !== u.key).map(u => u.newKey)
                )].sort();
                for (const destKey of movedNewKeys) {
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.lockManager.acquire(lockTxId, destKey, 'EXCLUSIVE', { timeoutMs, signal });
                }
            }

            if (tx) {
                const stagedOverlay = new Map(tx.writeOverlay);
                const constraintReadTs = isSnapshotIsolation ? readTs : Infinity;

                try {
                    // Phase 1: vacate moved primary keys first so in-statement PK swaps succeed cleanly
                    for (const u of plannedUpdates) {
                        if (u.newKey === u.key) continue;

                        const prev = stagedOverlay.get(u.key);
                        if (prev && prev.isNew) {
                            stagedOverlay.delete(u.key);
                        } else if (prev) {
                            stagedOverlay.set(u.key, {
                                type: 'del',
                                schemaName: this.schema,
                                tableName: this.tableName,
                                encodedPk: u.encodedPk,
                                row: null,
                                baseRow: prev.baseRow,
                                baseTxId: prev.baseTxId,
                                isNew: false
                            });
                        } else {
                            stagedOverlay.set(u.key, {
                                type: 'del',
                                schemaName: this.schema,
                                tableName: this.tableName,
                                encodedPk: u.encodedPk,
                                row: null,
                                baseRow: u.row,
                                baseTxId: u.baseTxId,
                                isNew: false
                            });
                        }
                    }

                    // Phase 2: place updated rows at their target primary keys
                    for (const u of plannedUpdates) {
                        if (u.newKey === u.key) {
                            const prev = stagedOverlay.get(u.key);
                            if (prev) {
                                stagedOverlay.set(u.key, { ...prev, type: 'put', row: u.newRow });
                            } else {
                                stagedOverlay.set(u.key, {
                                    type: 'put',
                                    schemaName: this.schema,
                                    tableName: this.tableName,
                                    encodedPk: u.encodedPk,
                                    row: u.newRow,
                                    baseRow: u.row,
                                    baseTxId: u.baseTxId,
                                    isNew: false
                                });
                            }
                        } else {
                            const target = stagedOverlay.get(u.newKey);
                            const pkConstraintName = table.primaryKeyConstraintName || `${this.tableName}_pkey`;
                            if (target && target.type === 'put') {
                                throw new ValidationError(
                                    `Duplicate key value violates unique constraint on ${u.pkColName}`,
                                    '23505',
                                    { schemaName: this.schema, tableName: this.tableName, constraintName: pkConstraintName }
                                );
                            }
                            if (target && target.type === 'del') {
                                // Reusing a key deleted earlier in this transaction preserves the original
                                // committed baseRow/baseTxId for commit-time OCC and index updates.
                                stagedOverlay.set(u.newKey, {
                                    type: 'put',
                                    schemaName: this.schema,
                                    tableName: this.tableName,
                                    encodedPk: u.newEncodedPk,
                                    row: u.newRow,
                                    baseRow: target.baseRow,
                                    baseTxId: target.baseTxId,
                                    isNew: false
                                });
                            } else {
                                // eslint-disable-next-line no-await-in-loop
                                const existing = await ctx.lsm.getVersionedWithMeta(u.newKey, constraintReadTs);
                                if (existing !== null) {
                                    throw new ValidationError(
                                        `Duplicate key value violates unique constraint on ${u.pkColName}`,
                                        '23505',
                                        { schemaName: this.schema, tableName: this.tableName, constraintName: pkConstraintName }
                                    );
                                }
                                stagedOverlay.set(u.newKey, {
                                    type: 'put',
                                    schemaName: this.schema,
                                    tableName: this.tableName,
                                    encodedPk: u.newEncodedPk,
                                    row: u.newRow,
                                    baseRow: null,
                                    baseTxId: null,
                                    isNew: true
                                });
                            }
                        }
                    }

                    // Phase 3: validate secondary UNIQUE constraints against committed state + staged overlay
                    const overlayExcludedPKs = new Set();
                    const overlayLiveRows = [];
                    for (const entry of stagedOverlay.values()) {
                        if (entry.schemaName === this.schema && entry.tableName === this.tableName) {
                            if (!entry.isNew) {
                                overlayExcludedPKs.add(entry.encodedPk);
                            }
                            if (entry.type === 'put') {
                                overlayLiveRows.push({ encodedPk: entry.encodedPk, row: entry.row });
                            }
                        }
                    }

                    const excludedIndexNames = getSupersededIndexNames(tx.catalogOverlay);
                    for (const u of plannedUpdates) {
                        const otherLiveRows = overlayLiveRows.filter(r => r.encodedPk !== u.newEncodedPk);
                        // eslint-disable-next-line no-await-in-loop
                        const uniqueViolation = await ctx.indexManager.checkUniqueConstraints(
                            u.newRow,
                            table,
                            this.tableName,
                            u.newEncodedPk,
                            this.schema,
                            { readTs: constraintReadTs, overlayExcludedPKs, overlayAddedRows: otherLiveRows, excludedIndexNames }
                        );
                        if (uniqueViolation.violated) {
                            throw new ValidationError(
                                `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                                '23505',
                                { schemaName: this.schema, tableName: this.tableName, constraintName: uniqueViolation.indexName }
                            );
                        }
                        if (hasCatalogOverlay(tx)) {
                            // eslint-disable-next-line no-await-in-loop
                            await checkOverlayUniqueConstraints({
                                row: u.newRow,
                                table,
                                schemaName: this.schema,
                                tableName: this.tableName,
                                excludeEncodedPk: u.newEncodedPk,
                                catalogOverlay: tx.catalogOverlay,
                                lsm: ctx.lsm,
                                readTs: constraintReadTs,
                                txWriteOverlay: stagedOverlay,
                                additionalRows: otherLiveRows
                            });
                        }
                    }

                    // Phase 4: Validate child foreign key constraints (parent existence)
                    if (Array.isArray(table.foreignKeys) && table.foreignKeys.length > 0) {
                        const ssiTxId = (tx.isolationLevel === 'serializable' && tx.ssiRegistered && ctx.ssiManager)
                            ? tx.txId
                            : null;
                        for (const u of plannedUpdates) {
                            // eslint-disable-next-line no-await-in-loop
                            await ForeignKeyManager.validateChildRow({
                                childTable: table,
                                childSchema: this.schema,
                                childRow: u.newRow,
                                catalog: ctx.catalog,
                                lsm: ctx.lsm,
                                indexManager: ctx.indexManager,
                                readTs: constraintReadTs,
                                overlay: stagedOverlay,
                                ssiManager: ctx.ssiManager,
                                ssiTxId,
                                tx,
                                session: ctx.session,
                                signal
                            });
                        }
                    }

                    // Phase 5: Enforce ON UPDATE actions across referencing child tables
                    await ForeignKeyManager.applyParentUpdates({
                        parentTable: table,
                        parentSchema: this.schema,
                        updatedParentRows: plannedUpdates,
                        stagedOverlay,
                        catalog: ctx.catalog,
                        lsm: ctx.lsm,
                        indexManager: ctx.indexManager,
                        lockManager: ctx.lockManager,
                        lockTxId,
                        timeoutMs,
                        readTs: constraintReadTs,
                        tx,
                        signal,
                        session: ctx.session
                    });

                    tx.writeOverlay = stagedOverlay;
                } catch (err) {
                    handleUpdateTransactionError(ctx.session);
                    throw err;
                }
            } else {
                const hasChildFks = Array.isArray(table.foreignKeys) && table.foreignKeys.length > 0;
                const hasParentRefs = ctx.catalog
                    ? ForeignKeyManager.findReferencingForeignKeys(ctx.catalog, this.schema, this.tableName).length > 0
                    : false;

                const buildAutocommitOverlay = () => {
                    const autoOverlay = new Map();
                    for (const u of plannedUpdates) {
                        if (u.newKey !== u.key) {
                            autoOverlay.set(u.key, {
                                type: 'del',
                                schemaName: this.schema,
                                tableName: this.tableName,
                                encodedPk: u.encodedPk,
                                row: null,
                                baseRow: u.row,
                                baseTxId: u.baseTxId,
                                isNew: false
                            });
                        }
                    }
                    for (const u of plannedUpdates) {
                        if (u.newKey === u.key) {
                            autoOverlay.set(u.key, {
                                type: 'put',
                                schemaName: this.schema,
                                tableName: this.tableName,
                                encodedPk: u.encodedPk,
                                row: u.newRow,
                                baseRow: u.row,
                                baseTxId: u.baseTxId,
                                isNew: false
                            });
                        } else {
                            const prev = autoOverlay.get(u.newKey);
                            autoOverlay.set(u.newKey, {
                                type: 'put',
                                schemaName: this.schema,
                                tableName: this.tableName,
                                encodedPk: u.newEncodedPk,
                                row: u.newRow,
                                baseRow: prev ? prev.baseRow : null,
                                baseTxId: prev ? prev.baseTxId : null,
                                isNew: !prev
                            });
                        }
                    }
                    return autoOverlay;
                };

                // Acquire FK cascade child row locks OUTSIDE commitMutex to prevent ABBA deadlocks
                // with active transactions committing while holding child row locks.
                if (hasParentRefs && ctx.lockManager && lockTxId !== null) {
                    const preLockOverlay = buildAutocommitOverlay();
                    await ForeignKeyManager.applyParentUpdates({
                        parentTable: table,
                        parentSchema: this.schema,
                        updatedParentRows: plannedUpdates,
                        stagedOverlay: preLockOverlay,
                        catalog: ctx.catalog,
                        lsm: ctx.lsm,
                        indexManager: ctx.indexManager,
                        lockManager: ctx.lockManager,
                        lockTxId,
                        timeoutMs,
                        readTs: Infinity,
                        signal,
                        session: ctx.session
                    });
                }

                // Wait for LSM backpressure OUTSIDE commitMutex so write stalls do not freeze unrelated commits/DDL.
                if (typeof ctx.unifiedWal?.waitForWriteCapacity === 'function') {
                    const targetLsmNames = hasParentRefs
                        ? null
                        : ['primary', ...(ctx.indexManager?.getIndexesForTable(this.tableName, this.schema) || [])
                            .map(idx => `idx:${idx.indexDef.schema ?? this.schema}.${idx.indexDef.name}`)];
                    await ctx.unifiedWal.waitForWriteCapacity(targetLsmNames);
                }

                const syncCommitMode = ctx.gucs?.getOrNull?.('synchronous_commit') ?? null;

                // Non-blocking lock adapter for use inside commitMutex: acquires immediately if uncontended,
                // or signals the outer loop to release commitMutex and wait safely on a newly-discovered child lock.
                const createNonBlockingLockAdapter = (onContendedKey) => (ctx.lockManager && lockTxId !== null
                    ? {
                        acquire: async (reqTxId, reqKey, reqMode, opts = {}) => {
                            if (ctx.lockManager.hasLock(reqTxId, reqKey)) {
                                return { acquired: true, skipped: false };
                            }
                            try {
                                return await ctx.lockManager.acquire(reqTxId, reqKey, reqMode, { ...opts, option: 'NOWAIT' });
                            } catch (lockErr) {
                                if (lockErr?.sqlState === '55P03') {
                                    onContendedKey(reqKey);
                                    const retryErr = new Error('FK_CASCADE_LOCK_CONTENDED');
                                    retryErr._fkNeedLockKey = reqKey;
                                    throw retryErr;
                                }
                                throw lockErr;
                            }
                        }
                    }
                    : null);

                // Autocommit mode: validate OCC + constraints, allocate commitTs, stage durably, publish commitTs outside mutex
                let commitResult = null;
                while (true) {
                    let contendedChildKey = null;
                    const nonBlockingLockManager = createNonBlockingLockAdapter((k) => {
                        contendedChildKey = k;
                    });
                    // eslint-disable-next-line no-await-in-loop
                    commitResult = await ctx.commitMutex.runExclusive(async () => {
                        const vacatedOldKeys = new Set(plannedUpdates.map(u => u.key));
                        const vacatedOldPks = new Set(plannedUpdates.map(u => u.encodedPk));
                        const usedNewKeys = new Set();

                        for (const u of plannedUpdates) {
                            // eslint-disable-next-line no-await-in-loop
                            const latest = await ctx.lsm.getVersionedWithMeta(u.key, Infinity);
                            if (
                                latest === null ||
                                latest.txId !== u.baseTxId ||
                                (u.baseTxId === 0 && JSON.stringify(latest.value) !== JSON.stringify(toStorageRow(u.row)))
                            ) {
                                throw new ValidationError(
                                    'Serialization Error: could not serialize access due to concurrent update',
                                    '40001'
                                );
                            }
                        }

                        const pkConstraintName = table.primaryKeyConstraintName || `${this.tableName}_pkey`;
                        for (const u of plannedUpdates) {
                            if (usedNewKeys.has(u.newKey)) {
                                throw new ValidationError(
                                    `Duplicate key value violates unique constraint on ${u.pkColName}`,
                                    '23505',
                                    { schemaName: this.schema, tableName: this.tableName, constraintName: pkConstraintName }
                                );
                            }
                            if (u.newKey !== u.key && !vacatedOldKeys.has(u.newKey)) {
                                // eslint-disable-next-line no-await-in-loop
                                const existing = await ctx.lsm.getVersionedWithMeta(u.newKey, Infinity);
                                if (existing !== null) {
                                    throw new ValidationError(
                                        `Duplicate key value violates unique constraint on ${u.pkColName}`,
                                        '23505',
                                        { schemaName: this.schema, tableName: this.tableName, constraintName: pkConstraintName }
                                    );
                                }
                            }
                            usedNewKeys.add(u.newKey);
                        }

                        const allNewRows = plannedUpdates.map(u => ({ encodedPk: u.newEncodedPk, row: u.newRow }));
                        for (const u of plannedUpdates) {
                            const otherNewRows = allNewRows.filter(r => r.encodedPk !== u.newEncodedPk);
                            // eslint-disable-next-line no-await-in-loop
                            const uniqueViolation = await ctx.indexManager.checkUniqueConstraints(
                                u.newRow,
                                table,
                                this.tableName,
                                u.newEncodedPk,
                                this.schema,
                                { readTs: Infinity, overlayExcludedPKs: vacatedOldPks, overlayAddedRows: otherNewRows }
                            );
                            if (uniqueViolation.violated) {
                                throw new ValidationError(
                                    `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                                    '23505',
                                    { schemaName: this.schema, tableName: this.tableName, constraintName: uniqueViolation.indexName }
                                );
                            }
                        }

                        if (hasChildFks || hasParentRefs) {
                            const autoOverlay = buildAutocommitOverlay();

                            if (hasChildFks) {
                                for (const u of plannedUpdates) {
                                    // eslint-disable-next-line no-await-in-loop
                                    await ForeignKeyManager.validateChildRow({
                                        childTable: table,
                                        childSchema: this.schema,
                                        childRow: u.newRow,
                                        catalog: ctx.catalog,
                                        lsm: ctx.lsm,
                                        indexManager: ctx.indexManager,
                                        readTs: Infinity,
                                        overlay: autoOverlay,
                                        session: ctx.session,
                                        signal
                                    });
                                }
                            }

                            if (hasParentRefs) {
                                try {
                                    await ForeignKeyManager.applyParentUpdates({
                                        parentTable: table,
                                        parentSchema: this.schema,
                                        updatedParentRows: plannedUpdates,
                                        stagedOverlay: autoOverlay,
                                        catalog: ctx.catalog,
                                        lsm: ctx.lsm,
                                        indexManager: ctx.indexManager,
                                        lockManager: nonBlockingLockManager,
                                        lockTxId,
                                        timeoutMs,
                                        readTs: Infinity,
                                        signal,
                                        session: ctx.session
                                    });
                                } catch (fkErr) {
                                    if (fkErr?._fkNeedLockKey) {
                                        return { needLockKey: fkErr._fkNeedLockKey };
                                    }
                                    throw fkErr;
                                }

                                return await ForeignKeyManager.commitAutocommitOverlay({
                                    overlay: autoOverlay,
                                    catalog: ctx.catalog,
                                    indexManager: ctx.indexManager,
                                    unifiedWal: ctx.unifiedWal,
                                    txManager: ctx.txManager,
                                    syncCommitMode,
                                    skipBackpressureWait: true,
                                    deferDurability: true
                                });
                            }
                        }

                        const commitTs = ctx.txManager ? await ctx.txManager.allocateCommitTs() : null;
                        const primaryDeletes = [];
                        const primaryPuts = [];
                        const indexDeletes = new Map();
                        const indexPuts = new Map();

                        for (const u of plannedUpdates) {
                            if (u.newKey !== u.key) {
                                if (commitTs !== null) {
                                    primaryDeletes.push({
                                        type: 'put',
                                        key: encodeVersionedKey(u.key, commitTs),
                                        value: MVCC_TOMBSTONE
                                    });
                                } else {
                                    primaryDeletes.push({ type: 'del', key: u.key });
                                }
                            }

                            primaryPuts.push({
                                type: 'put',
                                key: commitTs !== null ? encodeVersionedKey(u.newKey, commitTs) : u.newKey,
                                value: toStorageRow(u.newRow)
                            });

                            const idxEntries = ctx.indexManager.buildUpdateEntriesGrouped(
                                u.row, u.newRow, u.encodedPk, u.newEncodedPk, table, this.tableName, this.schema, commitTs
                            );
                            for (const [indexName, entries] of idxEntries) {
                                for (const entry of entries) {
                                    const isDel = entry.type === 'del' || entry.value?._mvccDel === true;
                                    const bucket = isDel ? indexDeletes : indexPuts;
                                    if (!bucket.has(indexName)) bucket.set(indexName, []);
                                    bucket.get(indexName).push(entry);
                                }
                            }
                        }

                        // Place tombstones before puts so simultaneous key swaps overwrite tombstones cleanly
                        const lsmBatches = new Map();
                        lsmBatches.set('primary', [...primaryDeletes, ...primaryPuts]);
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

                        if (ctx.txManager && commitTs !== null && typeof ctx.unifiedWal.stageMultiLSMBatch === 'function') {
                            ctx.txManager.registerPendingCommit(commitTs);
                            try {
                                const { durabilityPromise } = await ctx.unifiedWal.stageMultiLSMBatch(lsmBatches, {
                                    syncCommitMode,
                                    skipBackpressureWait: true
                                });
                                return { deferred: true, durabilityPromise, commitTs };
                            } catch (err) {
                                ctx.txManager.abortPendingCommit(commitTs);
                                await ctx.txManager.persistAbortedCommits().catch(() => {});
                                throw err;
                            }
                        }

                        if (ctx.txManager && commitTs !== null) {
                            ctx.txManager.registerPendingCommit(commitTs);
                        }
                        try {
                            await ctx.unifiedWal.multiLSMBatch(lsmBatches, {
                                syncCommitMode,
                                skipBackpressureWait: true
                            });
                        } catch (err) {
                            if (ctx.txManager && commitTs !== null) {
                                ctx.txManager.abortPendingCommit(commitTs);
                                await ctx.txManager.persistAbortedCommits().catch(() => {});
                            }
                            throw err;
                        }
                        if (ctx.txManager && commitTs !== null) {
                            ctx.txManager.publishCommitTs(commitTs);
                        }
                        return { deferred: false };
                    });

                    const lockKeyToWait = commitResult?.needLockKey || contendedChildKey;
                    if (lockKeyToWait) {
                        // eslint-disable-next-line no-await-in-loop
                        await ctx.lockManager.acquire(lockTxId, lockKeyToWait, 'EXCLUSIVE', { timeoutMs, signal });
                        continue;
                    }
                    break;
                }

                if (commitResult?.deferred) {
                    try {
                        await commitResult.durabilityPromise;
                    } catch (err) {
                        ctx.txManager.abortPendingCommit(commitResult.commitTs);
                        await ctx.txManager.persistAbortedCommits().catch(() => {});
                        throw err;
                    }
                    ctx.txManager.publishCommitTs(commitResult.commitTs);
                    if (commitResult.statDeltas) {
                        for (const [qualifiedName, delta] of commitResult.statDeltas) {
                            if (delta !== 0) {
                                ctx.catalog.updateStats(qualifiedName, delta);
                            }
                        }
                    }
                }
                if (plannedUpdates.length > 0) {
                    ctx.catalog?.recordTableMutation?.(`${this.schema}.${this.tableName}`, plannedUpdates.length);
                }
            }
        } finally {
            // Release ephemeral autocommit locks strictly AFTER commitMutex has published commitTs
            if (ownsEphemeralLock && lockTxId !== null && ctx.lockManager) {
                ctx.lockManager.releaseAll(lockTxId);
            }
        }

        for (const u of plannedUpdates) {
            yield u.yieldedRow;
        }
    }

    toString() {
        return `Update [${this.tableName}]`;
    }
}
