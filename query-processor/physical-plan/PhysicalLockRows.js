import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { fromStorageRow } from '../../execution-engine/ValueUtils.js';
import { parseLockTimeoutMs } from '../../execution-engine/LockManager.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { PhysicalNode } from './PhysicalNode.js';
import { PhysicalFilter } from './PhysicalFilter.js';

/**
 * PhysicalLockRows - Acquires row-level locks (`FOR UPDATE`, `FOR SHARE`,
 * `FOR NO KEY UPDATE`, `FOR KEY SHARE`) with optional `NOWAIT` / `SKIP LOCKED`
 * and performs post-lock concurrency checks (`EvalPlanQual` under READ COMMITTED,
 * first-updater-wins `40001` under REPEATABLE READ / SERIALIZABLE).
 */
export class PhysicalLockRows extends PhysicalNode {
    /**
     * @param {PhysicalNode} input - Child physical operator (above Filter/Sort, below Limit/Project)
     * @param {string} lockMode - SQL locking mode ('UPDATE', 'SHARE', 'NO KEY UPDATE', 'KEY SHARE')
     * @param {'NOWAIT'|'SKIP LOCKED'|null} [option=null] - Non-blocking modifier
     * @param {Object|null} [filterPredicate=null] - Original bound WHERE predicate for EvalPlanQual re-evaluation
     */
    constructor(input, lockMode, option = null, filterPredicate = null) {
        super('PhysicalLockRows', [input]);
        this.lockMode = lockMode;
        this.option = option;
        this.filterPredicate = filterPredicate;
    }

    toString() {
        const opt = this.option ? ` ${this.option}` : '';
        return `LockRows [FOR ${this.lockMode}${opt}]`;
    }

    /**
     * Evaluate `this.filterPredicate` against a refreshed row during EvalPlanQual.
     * @param {Array|Object} row - Refreshed row (flat array or keyed join row)
     * @param {Object} ctx - Execution context
     * @returns {Promise<boolean>}
     * @private
     */
    async _matchesFilter(row, ctx) {
        if (!this.filterPredicate) {
            return true;
        }
        const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, row, ctx);
        const result = ctx.subqueryExecutor
            ? await evaluateExpressionAsync(
                ctx.tables, this.filterPredicate, evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
            )
            : evaluateExpression(
                ctx.tables, this.filterPredicate, evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, false, ctx.session, ctx.params
            );
        return Boolean(result);
    }

    async *execute(ctx) {
        if (!ctx.lockManager) {
            yield* this.children[0].execute(ctx);
            return;
        }

        const lockType = (this.lockMode === 'SHARE' || this.lockMode === 'KEY SHARE')
            ? 'SHARE'
            : 'EXCLUSIVE';
        const tx = ctx.session?.transaction || null;
        const isAutocommit = !tx;
        const ownsEphemeralLock = isAutocommit && !ctx.session?._ephemeralTxId;
        const lockTxId = tx ? tx.txId : (ctx.session?._ephemeralTxId ?? (ctx.txManager ? ctx.txManager.allocateEphemeralTxId() : null));

        if (lockTxId === null) {
            yield* this.children[0].execute(ctx);
            return;
        }

        const isolationLevel = tx ? (tx.isolationLevel || 'read committed') : 'read committed';
        const isSnapshotIsolation = isolationLevel === 'repeatable read' || isolationLevel === 'serializable';
        const timeoutMs = parseLockTimeoutMs(ctx.gucs?.getOrNull('lock_timeout'));
        const signal = ctx.session?.activeQueryController?.signal ?? null;
        const readTs = ctx.readTs ?? Infinity;
        const writeOverlay = tx?.writeOverlay || null;

        try {
            for await (const row of this.children[0].execute(ctx)) {
                if (Array.isArray(row)) {
                    if (!row._meta?.key) {
                        yield row;
                        continue;
                    }

                    const { key, txId: scannedTxId } = row._meta;
                    const alreadyHeld = ctx.lockManager.hasLock(lockTxId, key);

                    const lockRes = await ctx.lockManager.acquire(lockTxId, key, lockType, {
                        option: this.option,
                        timeoutMs,
                        signal
                    });
                    if (lockRes.skipped) {
                        continue;
                    }

                    const ownOv = writeOverlay?.get(key);
                    if (ownOv) {
                        if (ownOv.type === 'del') {
                            continue;
                        }
                        yield row;
                        continue;
                    }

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
                            if (!alreadyHeld) {
                                ctx.lockManager.releaseKey(lockTxId, key);
                            }
                            continue;
                        }

                        const refreshedRow = fromStorageRow(latest.value);
                        refreshedRow._meta = { key, txId: latest.txId };

                        if (!(await this._matchesFilter(refreshedRow, ctx))) {
                            if (!alreadyHeld) {
                                ctx.lockManager.releaseKey(lockTxId, key);
                            }
                            continue;
                        }

                        yield refreshedRow;
                        continue;
                    }

                    yield row;
                } else if (row && typeof row === 'object') {
                    // Joined row: lock each contributing base-table tuple in deterministic key order
                    const lockTargets = [];
                    for (const [tableKey, subRow] of Object.entries(row)) {
                        if (Array.isArray(subRow) && subRow._meta?.key) {
                            lockTargets.push({ tableKey, subRow, key: subRow._meta.key, scannedTxId: subRow._meta.txId });
                        }
                    }

                    if (lockTargets.length === 0) {
                        yield row;
                        continue;
                    }

                    lockTargets.sort((a, b) => (a.key < b.key ? -1 : (a.key > b.key ? 1 : 0)));

                    const newlyAcquiredKeys = [];
                    let skipped = false;
                    let deleted = false;
                    let anyRefreshed = false;
                    const refreshedJoined = { ...row };

                    for (const target of lockTargets) {
                        const alreadyHeld = ctx.lockManager.hasLock(lockTxId, target.key);
                        // eslint-disable-next-line no-await-in-loop
                        const lockRes = await ctx.lockManager.acquire(lockTxId, target.key, lockType, {
                            option: this.option,
                            timeoutMs,
                            signal
                        });
                        if (lockRes.skipped) {
                            skipped = true;
                            break;
                        }
                        if (!alreadyHeld) {
                            newlyAcquiredKeys.push(target.key);
                        }

                        const ownOv = writeOverlay?.get(target.key);
                        if (ownOv) {
                            if (ownOv.type === 'del') {
                                deleted = true;
                                break;
                            }
                            continue;
                        }

                        // eslint-disable-next-line no-await-in-loop
                        const latest = await ctx.lsm.getVersionedWithMeta(target.key, Infinity);
                        const concurrentlyModified =
                            latest === null ||
                            latest.txId > readTs ||
                            latest.txId !== target.scannedTxId;

                        if (concurrentlyModified) {
                            if (isSnapshotIsolation) {
                                throw new ValidationError(
                                    'could not serialize access due to concurrent update',
                                    '40001'
                                );
                            }
                            if (latest === null) {
                                deleted = true;
                                break;
                            }
                            const refreshedSub = fromStorageRow(latest.value);
                            refreshedSub._meta = { key: target.key, txId: latest.txId };
                            refreshedJoined[target.tableKey] = refreshedSub;
                            anyRefreshed = true;
                        }
                    }

                    if (skipped || deleted) {
                        for (const k of newlyAcquiredKeys) {
                            ctx.lockManager.releaseKey(lockTxId, k);
                        }
                        continue;
                    }

                    if (anyRefreshed && !(await this._matchesFilter(refreshedJoined, ctx))) {
                        for (const k of newlyAcquiredKeys) {
                            ctx.lockManager.releaseKey(lockTxId, k);
                        }
                        continue;
                    }

                    yield anyRefreshed ? refreshedJoined : row;
                } else {
                    yield row;
                }
            }
        } finally {
            // Autocommit SELECT ... FOR UPDATE releases ephemeral locks on completion, early LIMIT break, or error
            if (ownsEphemeralLock) {
                ctx.lockManager.releaseAll(lockTxId);
            }
        }
    }
}
