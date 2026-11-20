import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { GucRegistry } from '../../execution-engine/GucRegistry.js';
import { encodePrimaryKey, toStorageRow, validateAndCastValue } from '../../execution-engine/ValueUtils.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { buildRowKey } from '../../storage/lsm/keyUtils.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../../storage/lsm/mvccUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

/**
 * Transitions an active transaction to failed state ('E') when trackFailedTransaction
 * is enabled (PgWire), or rolls it back immediately for legacy TCP JSON clients,
 * releasing any pinned MVCC snapshot in either case.
 * @param {Object|null} session - Active session object
 */
function handleUpdateTransactionError(session) {
    if (!session?.transaction) return;
    if (session.transaction.snapshot && session.transaction.txManager) {
        session.transaction.txManager.releaseSnapshot(session.transaction.snapshot);
        session.transaction.snapshot = null;
    }
    if (session.trackFailedTransaction) {
        session.transaction.failed = true;
        return;
    }
    if (session.transaction.preTxGucs) {
        const gucs = GucRegistry.ensureSession(session);
        gucs.restore(session.transaction.preTxGucs);
        session.searchPath = gucs.getSearchPathArray();
    }
    session.transaction = null;
}

export class PhysicalUpdate extends PhysicalNode {
    constructor(input, tableName, updates, returning, schema = 'public') {
        super('PhysicalUpdate', [input]);
        this.tableName = tableName;
        this.updates = updates;
        this.returning = returning;
        this.schema = schema ?? 'public';
    }

    async *execute(ctx) {
        const table = ctx.tables.get(`${this.schema}.${this.tableName}`);
        const pkColName = table?.primaryKey;
        const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;
        const qualifiedKey = `${this.schema}.${this.tableName}`;
        const targetAlias = ctx.fromClause?.left?.alias;

        // Materialize all matched updates before mutating writeOverlay or storage to avoid
        // the Halloween problem and ensure multi-row constraint validation is atomic.
        const plannedUpdates = [];
        const seenSourceKeys = new Set();

        for await (const rowData of this.children[0].execute(ctx)) {
            const row = rowData[qualifiedKey] || rowData[this.tableName] || (targetAlias ? rowData[targetAlias] : null) || rowData;
            const key = row._meta.key;
            if (seenSourceKeys.has(key)) {
                continue;
            }
            seenSourceKeys.add(key);

            const baseTxId = row._meta.txId ?? null;
            const newRow = [...row];
            let pkWasUpdated = false;

            for (const update of this.updates) {
                const colIndex = table.columns.findIndex(c => c.name === update.column);
                if (colIndex === -1) {
                    handleUpdateTransactionError(ctx.session);
                    throw new ValidationError(`Column ${update.column} does not exist in table ${table.name}`, '42703');
                }

                let newValue;
                if (update.value.type === 'DEFAULT') {
                    newValue = table.columns[colIndex].default !== undefined ? table.columns[colIndex].default : null;
                } else if (update.value.type === 'NULL') {
                    newValue = null;
                } else {
                    try {
                        if (ctx.subqueryExecutor) {
                            // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                            newValue = await evaluateExpressionAsync(
                                ctx.tables, update.value, rowData, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                            );
                        } else {
                            newValue = evaluateExpression(
                                ctx.tables, update.value, rowData, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session, ctx.params
                            );
                        }
                    } catch (err) {
                        handleUpdateTransactionError(ctx.session);
                        throw err;
                    }
                }

                if (colIndex === pkColIndex && newRow[colIndex] !== newValue) {
                    pkWasUpdated = true;
                }

                try {
                    newRow[colIndex] = validateAndCastValue(newValue, table.columns[colIndex]);
                } catch (err) {
                    handleUpdateTransactionError(ctx.session);
                    throw new ValidationError(err.message, err.sqlState);
                }
            }

            for (let i = 0; i < table.columns.length; i++) {
                const colDef = table.columns[i];
                if (colDef.notNull && (newRow[i] === null || newRow[i] === undefined)) {
                    handleUpdateTransactionError(ctx.session);
                    throw new ValidationError(`NULL value not allowed for column ${colDef.name}`, '23502');
                }
            }

            const encodedPk = key.split(':').slice(2).join(':');
            let newEncodedPk = encodedPk;
            let newKey = key;

            if (pkWasUpdated && pkColIndex >= 0) {
                const pkValue = newRow[pkColIndex];
                if (pkValue === null || pkValue === undefined) {
                    handleUpdateTransactionError(ctx.session);
                    throw new ValidationError(`NULL value not allowed for primary key column ${table.primaryKey}`, '23502');
                }

                const pkDataType = table.columns[pkColIndex].dataType;
                newEncodedPk = encodePrimaryKey(pkValue, pkDataType);
                newKey = buildRowKey(this.tableName, newEncodedPk, this.schema);
            }

            let yieldedRow;
            if (!Array.isArray(rowData) && typeof rowData === 'object') {
                yieldedRow = { ...rowData };
                if (Object.hasOwn(rowData, qualifiedKey)) yieldedRow[qualifiedKey] = newRow;
                if (Object.hasOwn(rowData, this.tableName)) yieldedRow[this.tableName] = newRow;
                if (targetAlias && Object.hasOwn(rowData, targetAlias)) yieldedRow[targetAlias] = newRow;
            } else {
                yieldedRow = newRow;
            }

            plannedUpdates.push({
                key,
                newKey,
                row,
                newRow,
                encodedPk,
                newEncodedPk,
                pkWasUpdated,
                pkColName,
                baseTxId,
                yieldedRow
            });
        }

        if (plannedUpdates.length === 0) {
            return;
        }

        if (ctx.session && ctx.session.transaction) {
            const readTs = ctx.readTs ?? Infinity;
            const stagedOverlay = new Map(ctx.session.transaction.writeOverlay);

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
                        if (target && target.type === 'put') {
                            throw new ValidationError(`Duplicate key value violates unique constraint on ${u.pkColName}`, '23505');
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
                            const existing = await ctx.lsm.getVersionedWithMeta(u.newKey, readTs);
                            if (existing !== null) {
                                throw new ValidationError(`Duplicate key value violates unique constraint on ${u.pkColName}`, '23505');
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

                // Phase 3: validate secondary UNIQUE constraints against snapshot + staged overlay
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

                for (const u of plannedUpdates) {
                    const otherLiveRows = overlayLiveRows.filter(r => r.encodedPk !== u.newEncodedPk);
                    // eslint-disable-next-line no-await-in-loop
                    const uniqueViolation = await ctx.indexManager.checkUniqueConstraints(
                        u.newRow,
                        table,
                        this.tableName,
                        u.newEncodedPk,
                        this.schema,
                        { readTs, overlayExcludedPKs, overlayAddedRows: otherLiveRows }
                    );
                    if (uniqueViolation.violated) {
                        throw new ValidationError(
                            `Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`,
                            '23505'
                        );
                    }
                }

                ctx.session.transaction.writeOverlay = stagedOverlay;
            } catch (err) {
                handleUpdateTransactionError(ctx.session);
                throw err;
            }

            for (const u of plannedUpdates) {
                yield u.yieldedRow;
            }
            return;
        }

        // Autocommit mode: validate OCC + constraints, allocate commitTs, apply durably, publish commitTs
        await ctx.commitMutex.runExclusive(async () => {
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

            for (const u of plannedUpdates) {
                if (usedNewKeys.has(u.newKey)) {
                    throw new ValidationError(`Duplicate key value violates unique constraint on ${u.pkColName}`, '23505');
                }
                if (u.newKey !== u.key && !vacatedOldKeys.has(u.newKey)) {
                    // eslint-disable-next-line no-await-in-loop
                    const existing = await ctx.lsm.getVersionedWithMeta(u.newKey, Infinity);
                    if (existing !== null) {
                        throw new ValidationError(`Duplicate key value violates unique constraint on ${u.pkColName}`, '23505');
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
                        '23505'
                    );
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

            await ctx.unifiedWal.multiLSMBatch(lsmBatches);
            if (ctx.txManager && commitTs !== null) {
                ctx.txManager.publishCommitTs(commitTs);
            }
        });

        for (const u of plannedUpdates) {
            yield u.yieldedRow;
        }
    }

    toString() {
        return `Update [${this.tableName}]`;
    }
}
