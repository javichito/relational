import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { GucRegistry } from '../../execution-engine/GucRegistry.js';
import { encodePrimaryKey, toStorageRow, validateAndCastValue } from '../../execution-engine/ValueUtils.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { buildRowKey } from '../../storage/lsm/keyUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

/**
 * Transitions an active transaction to failed state ('E') when trackFailedTransaction
 * is enabled (PgWire), or rolls it back immediately for legacy TCP JSON clients.
 * @param {Object|null} session - Active session object
 */
function handleUpdateTransactionError(session) {
    if (!session?.transaction) return;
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

        const deletes = [];
        const pendingUpdates = [];

        for await (const rowData of this.children[0].execute(ctx)) {
            const row = rowData[`${this.schema}.${this.tableName}`] || rowData[this.tableName] || rowData;
            const key = row._meta.key;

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
                                ctx.tables, update.value, rowData, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session
                            );
                        } else {
                            newValue = evaluateExpression(
                                ctx.tables, update.value, rowData, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session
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

            if (ctx.session && ctx.session.transaction) {
                deletes.push({ key: key, newKey: newKey, oldRow: row, newRow: newRow, pkWasUpdated });
            } else {
                pendingUpdates.push({ key, newKey, row, newRow, encodedPk, newEncodedPk, pkWasUpdated, pkColName });
            }

            let yieldedRow;
            if (rowData[this.tableName]) {
                yieldedRow = { ...rowData, [this.tableName]: newRow };
            } else {
                yieldedRow = newRow;
            }
            yield yieldedRow;
        }

        if (pendingUpdates.length > 0) {
            await ctx.commitMutex.runExclusive(async () => {
                const primaryEntries = [];
                const allIndexEntries = new Map();
                const usedNewKeys = new Set();

                for (const update of pendingUpdates) {
                    const { key, newKey, row, newRow, encodedPk, newEncodedPk, pkWasUpdated, pkColName } = update;

                    // eslint-disable-next-line no-await-in-loop
                    const uniqueViolation = await ctx.indexManager.checkUniqueConstraints(newRow, table, this.tableName, encodedPk, this.schema);
                    if (uniqueViolation.violated) {
                        throw new ValidationError(`Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`, '23505');
                    }

                    const indexEntries = ctx.indexManager.buildUpdateEntriesGrouped(row, newRow, encodedPk, newEncodedPk, table, this.tableName, this.schema);
                    for (const [indexName, entries] of indexEntries) {
                        if (!allIndexEntries.has(indexName)) allIndexEntries.set(indexName, []);
                        allIndexEntries.get(indexName).push(...entries);
                    }

                    if (pkWasUpdated && newKey !== key) {
                        if (usedNewKeys.has(newKey)) throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`, '23505');
                        // eslint-disable-next-line no-await-in-loop
                        const existing = await ctx.lsm.get(newKey);
                        if (existing !== null) throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`, '23505');
                        usedNewKeys.add(newKey);
                        primaryEntries.push({ type: 'del', key: key });
                        primaryEntries.push({ type: 'put', key: newKey, value: toStorageRow(newRow) });
                    } else {
                        primaryEntries.push({ type: 'put', key: key, value: toStorageRow(newRow) });
                    }
                }

                const lsmBatches = new Map();
                lsmBatches.set('primary', primaryEntries);
                for (const [indexName, entries] of allIndexEntries) {
                    lsmBatches.set(indexName, entries);
                }
                await ctx.unifiedWal.multiLSMBatch(lsmBatches);
            });
        }

        if (ctx.session && ctx.session.transaction && deletes.length > 0) {
            ctx.session.transaction.writes.push({
                type: 'UPDATE',
                schemaName: this.schema,
                tableName: this.tableName,
                updates: deletes
            });
        }
    }

    toString() {
        return `Update [${this.tableName}]`;
    }
}
