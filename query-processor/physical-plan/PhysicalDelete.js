import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { fromStorageRow, toStorageRow } from '../../execution-engine/ValueUtils.js';
import { parseLockTimeoutMs } from '../../execution-engine/LockManager.js';
import { ForeignKeyManager } from '../../execution-engine/ForeignKeyManager.js';
import { GucRegistry } from '../../execution-engine/GucRegistry.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../../storage/lsm/mvccUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

/**
 * Replaces the target table's row within a single-table or joined `rowData` container.
 * @param {Array|Object} rowData - Original row container
 * @param {Array} replacementRow - Refreshed target row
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

export class PhysicalDelete extends PhysicalNode {
    /**
     * @param {PhysicalNode} input - Child operator supplying candidate rows
     * @param {string} tableName - Target table name
     * @param {Array<Object>|null} returning - Optional RETURNING list
     * @param {string} [schema='public'] - Target schema name
     * @param {Object|null} [filterPredicate=null] - Original bound WHERE expression for EvalPlanQual
     */
    constructor(input, tableName, returning, schema = 'public', filterPredicate = null) {
        super('PhysicalDelete', [input]);
        this.tableName = tableName;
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
        const qualifiedKey = `${this.schema}.${this.tableName}`;
        const targetAlias = ctx.fromClause?.left?.alias;

        // Collect all matched deletes before locking or mutating storage and sort keys
        // deterministically to prevent deadlocks across concurrent multi-row deletes.
        const candidates = [];
        const seenKeys = new Set();
        let iterCount = 0;
        checkCancellation(ctx.session);

        for await (const rowData of this.children[0].execute(ctx)) {
            if ((++iterCount & 0xff) === 0) {
                await checkCancellationAndYield(ctx.session, iterCount);
            }
            const row = rowData[qualifiedKey] || rowData[this.tableName] || (targetAlias ? rowData[targetAlias] : null) || rowData;
            const key = row._meta.key;
            if (seenKeys.has(key)) {
                continue;
            }
            seenKeys.add(key);

            candidates.push({
                key,
                row,
                rowData,
                encodedPk: key.split(':').slice(2).join(':'),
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
        const plannedDeletes = [];

        try {
            for (const candidate of candidates) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                const { key, row, rowData, encodedPk, scannedTxId } = candidate;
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

                plannedDeletes.push({
                    key,
                    row: effectiveRow,
                    encodedPk,
                    baseTxId: effectiveBaseTxId,
                    yieldedRow: effectiveRowData
                });
            }

            if (plannedDeletes.length === 0) {
                return;
            }

            if (tx) {
                const stagedOverlay = new Map(tx.writeOverlay);
                const constraintReadTs = isSnapshotIsolation ? readTs : Infinity;

                try {
                    for (const del of plannedDeletes) {
                        const prev = stagedOverlay.get(del.key);
                        if (prev && prev.isNew) {
                            // Row was created in this same transaction — deleting it is a net no-op
                            stagedOverlay.delete(del.key);
                        } else if (prev) {
                            // Preserve original committed baseRow/baseTxId from earlier UPDATE in this tx
                            stagedOverlay.set(del.key, {
                                type: 'del',
                                schemaName: this.schema,
                                tableName: this.tableName,
                                encodedPk: del.encodedPk,
                                row: null,
                                baseRow: prev.baseRow,
                                baseTxId: prev.baseTxId,
                                isNew: false
                            });
                        } else {
                            stagedOverlay.set(del.key, {
                                type: 'del',
                                schemaName: this.schema,
                                tableName: this.tableName,
                                encodedPk: del.encodedPk,
                                row: null,
                                baseRow: del.row,
                                baseTxId: del.baseTxId,
                                isNew: false
                            });
                        }
                    }

                    await ForeignKeyManager.applyParentDeletes({
                        parentTable: table,
                        parentSchema: this.schema,
                        deletedParentRows: plannedDeletes,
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
                    if (ctx.session?.transaction) {
                        const hasSavepoints = Array.isArray(tx.savepoints) && tx.savepoints.length > 0;
                        if (ctx.session.trackFailedTransaction || hasSavepoints) {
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
                        } else {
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
                                const gucs = GucRegistry.ensureSession(ctx.session);
                                gucs.restore(tx.preTxGucs);
                                ctx.session.searchPath = gucs.getSearchPathArray();
                            }
                            ctx.session.transaction = null;
                        }
                    }
                    throw err;
                }
            } else {
                const hasParentRefs = ctx.catalog
                    ? ForeignKeyManager.findReferencingForeignKeys(ctx.catalog, this.schema, this.tableName).length > 0
                    : false;

                const buildAutocommitDeleteOverlay = () => {
                    const autoOverlay = new Map();
                    for (const del of plannedDeletes) {
                        autoOverlay.set(del.key, {
                            type: 'del',
                            schemaName: this.schema,
                            tableName: this.tableName,
                            encodedPk: del.encodedPk,
                            row: null,
                            baseRow: del.row,
                            baseTxId: del.baseTxId,
                            isNew: false
                        });
                    }
                    return autoOverlay;
                };

                // Pre-acquire child row locks for FK cascades OUTSIDE commitMutex so waiting on a
                // child lock held by a committing transaction can never deadlock on commitMutex.
                if (hasParentRefs && ctx.lockManager && lockTxId !== null) {
                    const preLockOverlay = buildAutocommitDeleteOverlay();
                    await ForeignKeyManager.applyParentDeletes({
                        parentTable: table,
                        parentSchema: this.schema,
                        deletedParentRows: plannedDeletes,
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

                // Autocommit mode: validate OCC, enforce ON DELETE actions, allocate commitTs, stage MVCC tombstones, publish commitTs outside mutex
                let commitResult = null;
                while (true) {
                    let contendedChildKey = null;
                    const nonBlockingLockManager = createNonBlockingLockAdapter((k) => {
                        contendedChildKey = k;
                    });
                    // eslint-disable-next-line no-await-in-loop
                    commitResult = await ctx.commitMutex.runExclusive(async () => {
                        for (const del of plannedDeletes) {
                            // eslint-disable-next-line no-await-in-loop
                            const latest = await ctx.lsm.getVersionedWithMeta(del.key, Infinity);
                            if (
                                latest === null ||
                                latest.txId !== del.baseTxId ||
                                (del.baseTxId === 0 && JSON.stringify(latest.value) !== JSON.stringify(toStorageRow(del.row)))
                            ) {
                                throw new ValidationError(
                                    'Serialization Error: could not serialize access due to concurrent update',
                                    '40001'
                                );
                            }
                        }

                        if (hasParentRefs) {
                            const autoOverlay = buildAutocommitDeleteOverlay();

                            try {
                                await ForeignKeyManager.applyParentDeletes({
                                    parentTable: table,
                                    parentSchema: this.schema,
                                    deletedParentRows: plannedDeletes,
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

                        const commitTs = ctx.txManager ? await ctx.txManager.allocateCommitTs() : null;
                        const primaryEntries = [];
                        const allIndexEntries = new Map();

                        for (const del of plannedDeletes) {
                            const indexEntries = ctx.indexManager.buildDeleteEntriesGrouped(
                                del.row, del.encodedPk, table, this.tableName, this.schema, commitTs
                            );
                            for (const [indexName, entries] of indexEntries) {
                                if (!allIndexEntries.has(indexName)) allIndexEntries.set(indexName, []);
                                allIndexEntries.get(indexName).push(...entries);
                            }

                            if (commitTs !== null) {
                                primaryEntries.push({
                                    type: 'put',
                                    key: encodeVersionedKey(del.key, commitTs),
                                    value: MVCC_TOMBSTONE
                                });
                            } else {
                                primaryEntries.push({ type: 'del', key: del.key });
                            }
                        }

                        const lsmBatches = new Map();
                        lsmBatches.set('primary', primaryEntries);
                        for (const [indexName, entries] of allIndexEntries) {
                            lsmBatches.set(indexName, entries);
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
                        ctx.catalog.updateStats(`${this.schema}.${this.tableName}`, -plannedDeletes.length);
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
                    } else {
                        ctx.catalog.updateStats(`${this.schema}.${this.tableName}`, -plannedDeletes.length);
                    }
                }
            }
        } finally {
            // Release ephemeral autocommit locks strictly AFTER commitMutex has published commitTs
            if (ownsEphemeralLock && lockTxId !== null && ctx.lockManager) {
                ctx.lockManager.releaseAll(lockTxId);
            }
        }

        for (const del of plannedDeletes) {
            yield del.yieldedRow;
        }
    }

    toString() {
        return `Delete [${this.tableName}]`;
    }
}
