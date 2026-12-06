import fs from 'fs';
import path from 'path';
import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { parseWorkMemBytes } from '../../execution-engine/GucRegistry.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { isAsyncScalarFunction } from '../../execution-engine/ScalarFunctions.js';
import { compareValues, toStorageValue, fromStorageValue } from '../../execution-engine/ValueUtils.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { analyzeBoundExpression } from '../optimizer/PredicatePushdown.js';
import { PhysicalNode } from './PhysicalNode.js';
import { PhysicalFilter } from './PhysicalFilter.js';
import {
    createSpillDir,
    createSpillBudget,
    estimateValueBytes,
    serializeSpillValue,
    deserializeSpillValue,
    SpillFileWriter,
    readSpillRecords
} from './SpillUtils.js';

const MAX_MERGE_FANIN = 64;
const SORT_ITEM_OVERHEAD_BYTES = 80;

/**
 * Checks recursively whether an AST/bound expression requires asynchronous evaluation
 * (either subqueries or async scalar functions like NEXTVAL/SLEEP).
 * @param {Object|null|undefined} node
 * @returns {boolean}
 */
function exprNeedsAsync(node) {
    if (!node || typeof node !== 'object') {
        return false;
    }
    if (analyzeBoundExpression(node).hasSubquery) {
        return true;
    }
    if (node.type === 'FUNCTION_CALL' || node.type === 'BoundFunction') {
        const fnName = (node.functionName || node.name || '').toUpperCase();
        if (isAsyncScalarFunction(fnName)) {
            return true;
        }
    }
    for (const v of Object.values(node)) {
        if (Array.isArray(v)) {
            if (v.some(exprNeedsAsync)) return true;
        } else if (v && typeof v === 'object' && exprNeedsAsync(v)) {
            return true;
        }
    }
    return false;
}

/**
 * Compares two pre-evaluated sort-key arrays according to `sortExpressions` (`ASC`/`DESC`
 * and `NULLS FIRST`/`NULLS LAST`, defaulting to PostgreSQL's `ASC -> LAST`, `DESC -> FIRST`).
 * @param {Array<*>} keysA
 * @param {Array<*>} keysB
 * @param {Array<Object>} sortExpressions
 * @returns {number}
 */
function compareSortKeys(keysA, keysB, sortExpressions) {
    for (let i = 0; i < sortExpressions.length; i++) {
        const valA = keysA[i];
        const valB = keysB[i];
        const aNull = valA === null || valA === undefined;
        const bNull = valB === null || valB === undefined;
        const desc = sortExpressions[i].order === 'DESC' || sortExpressions[i].direction === 'DESC';
        if (aNull || bNull) {
            if (aNull && bNull) continue;
            const nullsFirst = sortExpressions[i].nullsOrder
                ? sortExpressions[i].nullsOrder === 'FIRST'
                : desc;
            if (aNull) return nullsFirst ? -1 : 1;
            return nullsFirst ? 1 : -1;
        }
        const cmp = compareValues(valA, valB);
        if (cmp !== 0) {
            return desc ? -cmp : cmp;
        }
    }
    return 0;
}

/**
 * Array-backed binary min-heap used for K-way external merge sort.
 */
class MinHeap {
    /**
     * @param {(a: *, b: *) => number} comparator
     */
    constructor(comparator) {
        this.items = [];
        this.comparator = comparator;
    }

    get size() {
        return this.items.length;
    }

    push(item) {
        this.items.push(item);
        this._siftUp(this.items.length - 1);
    }

    pop() {
        if (this.items.length === 0) return null;
        const top = this.items[0];
        const last = this.items.pop();
        if (this.items.length > 0) {
            this.items[0] = last;
            this._siftDown(0);
        }
        return top;
    }

    _siftUp(idx) {
        while (idx > 0) {
            const parent = (idx - 1) >> 1;
            if (this.comparator(this.items[idx], this.items[parent]) >= 0) {
                break;
            }
            const tmp = this.items[idx];
            this.items[idx] = this.items[parent];
            this.items[parent] = tmp;
            idx = parent;
        }
    }

    _siftDown(idx) {
        const len = this.items.length;
        while (true) {
            let smallest = idx;
            const left = idx * 2 + 1;
            const right = idx * 2 + 2;
            if (left < len && this.comparator(this.items[left], this.items[smallest]) < 0) {
                smallest = left;
            }
            if (right < len && this.comparator(this.items[right], this.items[smallest]) < 0) {
                smallest = right;
            }
            if (smallest === idx) {
                break;
            }
            const tmp = this.items[idx];
            this.items[idx] = this.items[smallest];
            this.items[smallest] = tmp;
            idx = smallest;
        }
    }
}

/**
 * External-capable sort operator that sorts in memory when run state fits in `work_mem`
 * and transparently spills sorted runs to disk with multi-pass K-way merge otherwise.
 */
export class PhysicalSort extends PhysicalNode {
    /**
     * @param {PhysicalNode} input - Child physical operator
     * @param {Array<Object>} sortExpressions - ORDER BY specifications
     */
    constructor(input, sortExpressions) {
        super('PhysicalSort', [input]);
        this.sortExpressions = sortExpressions;
        this.lastExecutionStats = null;
    }

    /**
     * Evaluates all ORDER BY key expressions synchronously for one row.
     * @param {Object|Array} row
     * @param {Array<Object>} resolvedSortExpressions
     * @param {Object} ctx
     * @returns {Array<*>}
     * @private
     */
    _evaluateKeysSync(row, resolvedSortExpressions, ctx) {
        const sourceRow = row._sourceRow || row;
        const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, sourceRow, ctx);
        const sortKeys = new Array(resolvedSortExpressions.length);
        for (let i = 0; i < resolvedSortExpressions.length; i++) {
            const order = resolvedSortExpressions[i];
            if (typeof order.columnIndex === 'number' && Array.isArray(row._projected)) {
                sortKeys[i] = row._projected[order.columnIndex];
            } else {
                sortKeys[i] = evaluateExpression(
                    ctx.tables, order.expression, evalRow, ctx.columns, ctx.selectExpressions,
                    ctx.fromClause, false, ctx.session, ctx.params
                );
            }
        }
        return sortKeys;
    }

    /**
     * Evaluates all ORDER BY key expressions asynchronously (for subqueries / async functions).
     * @param {Object|Array} row
     * @param {Array<Object>} resolvedSortExpressions
     * @param {Object} ctx
     * @returns {Promise<Array<*>>}
     * @private
     */
    async _evaluateKeysAsync(row, resolvedSortExpressions, ctx) {
        const sourceRow = row._sourceRow || row;
        const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, sourceRow, ctx);
        const sortKeys = new Array(resolvedSortExpressions.length);
        for (let i = 0; i < resolvedSortExpressions.length; i++) {
            const order = resolvedSortExpressions[i];
            if (typeof order.columnIndex === 'number' && Array.isArray(row._projected)) {
                sortKeys[i] = row._projected[order.columnIndex];
            } else {
                // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves subquery/side-effect order
                sortKeys[i] = await evaluateExpressionAsync(
                    ctx.tables, order.expression, evalRow, ctx.columns, ctx.selectExpressions,
                    ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                );
            }
        }
        return sortKeys;
    }

    /**
     * Merges a batch of pre-sorted NDJSON run files into an async stream (optionally writing to `outputPath`).
     * Ensures all opened file iterators are deterministically closed on completion or early exit.
     * @param {Array<string>} runPaths
     * @param {Array<Object>} resolvedSortExpressions
     * @param {Object|null} session
     * @returns {AsyncGenerator<{ rowPayload: Object, sortKeys: Array<*> }>}
     * @private
     */
    async *_mergeSortedRuns(runPaths, resolvedSortExpressions, session) {
        const iterators = runPaths.map(p => readSpillRecords(p));
        let iterCount = 0;

        const heap = new MinHeap((a, b) => {
            if ((++iterCount & 0xff) === 0) {
                checkCancellation(session);
            }
            const cmp = compareSortKeys(a.sortKeys, b.sortKeys, resolvedSortExpressions);
            return cmp !== 0 ? cmp : (a.runIdx - b.runIdx);
        });

        try {
            const initialReads = await Promise.all(iterators.map(it => it.next()));
            for (let runIdx = 0; runIdx < initialReads.length; runIdx++) {
                const res = initialReads[runIdx];
                if (!res.done && res.value) {
                    heap.push({
                        runIdx,
                        rowPayload: res.value.r,
                        sortKeys: res.value.k.map(fromStorageValue)
                    });
                }
            }

            while (heap.size > 0) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(session, iterCount);
                }
                const top = heap.pop();
                yield { rowPayload: top.rowPayload, sortKeys: top.sortKeys };

                // eslint-disable-next-line no-await-in-loop -- pull next item only from the winning run
                const nextRes = await iterators[top.runIdx].next();
                if (!nextRes.done && nextRes.value) {
                    heap.push({
                        runIdx: top.runIdx,
                        rowPayload: nextRes.value.r,
                        sortKeys: nextRes.value.k.map(fromStorageValue)
                    });
                }
            }
        } finally {
            await Promise.allSettled(iterators.map(it => it.return?.()));
        }
    }

    async *execute(ctx) {
        const workMemBytes = parseWorkMemBytes(ctx.workMem ?? ctx.gucs?.getOrNull('work_mem'));
        const spillBudget = createSpillBudget(ctx);

        // Pre-resolve positional ORDER BY expressions (e.g., ORDER BY 1) before streaming input
        const resolvedSortExpressions = this.sortExpressions.map(order => {
            if (typeof order.columnIndex === 'number') {
                return order;
            }
            let expr = order.expression;
            if (!order.isResolvedExpression && (expr.type === 'LITERAL' || expr.type === 'BoundLiteral') && typeof expr.value === 'number') {
                const index = expr.value - 1;
                if (index >= 0 && index < ctx.selectExpressions.length) {
                    expr = ctx.selectExpressions[index].boundExpression || ctx.selectExpressions[index].expression;
                } else {
                    throw new ValidationError(`ORDER BY position ${expr.value} is not in select list`);
                }
            }
            return { ...order, expression: expr };
        });

        const sortHasAsync = resolvedSortExpressions.some(
            order => typeof order.columnIndex !== 'number' && exprNeedsAsync(order.expression)
        );

        let iterCount = 0;
        let inputRows = 0;
        let runBuffer = [];
        let runMemBytes = 0;
        let spillDir = null;
        let runSeq = 0;
        let activeRunPaths = [];
        const runFileBytes = new Map();
        let activeWriter = null;

        const sortInMemoryRun = (items) => {
            items.sort((a, b) => {
                if ((++iterCount & 0xff) === 0) {
                    checkCancellation(ctx.session);
                }
                return compareSortKeys(a.sortKeys, b.sortKeys, resolvedSortExpressions);
            });
        };

        const flushBufferAsRun = async () => {
            if (runBuffer.length === 0) return;
            if (!spillDir) {
                spillDir = await createSpillDir('sort');
            }
            sortInMemoryRun(runBuffer);
            const runPath = path.join(spillDir, `run-${runSeq++}.ndjson`);
            activeWriter = new SpillFileWriter(runPath, { budget: spillBudget });
            for (const item of runBuffer) {
                // eslint-disable-next-line no-await-in-loop -- sequential buffered NDJSON run write
                await activeWriter.writeRecord({
                    k: item.sortKeys.map(toStorageValue),
                    r: serializeSpillValue(item.row)
                });
            }
            const writtenBytes = activeWriter.bytesWritten;
            await activeWriter.close();
            activeWriter = null;
            runFileBytes.set(runPath, writtenBytes);
            activeRunPaths.push(runPath);
            runBuffer = [];
            runMemBytes = 0;
        };

        try {
            checkCancellation(ctx.session);

            for await (const row of this.children[0].execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                inputRows += 1;

                const sortKeys = sortHasAsync
                    ? await this._evaluateKeysAsync(row, resolvedSortExpressions, ctx)
                    : this._evaluateKeysSync(row, resolvedSortExpressions, ctx);

                const itemBytes = SORT_ITEM_OVERHEAD_BYTES + estimateValueBytes(row) + estimateValueBytes(sortKeys);
                runBuffer.push({ row, sortKeys });
                runMemBytes += itemBytes;

                if (runMemBytes > workMemBytes) {
                    await flushBufferAsRun();
                }
            }

            if (activeRunPaths.length === 0) {
                sortInMemoryRun(runBuffer);
                this.lastExecutionStats = { spilled: false, spillDir: null, runCount: 0, inputRows };
                for (const item of runBuffer) {
                    if ((++iterCount & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    yield item.row;
                }
                return;
            }

            if (runBuffer.length > 0) {
                await flushBufferAsRun();
            }

            const totalInitialRuns = activeRunPaths.length;
            this.lastExecutionStats = { spilled: true, spillDir, runCount: totalInitialRuns, inputRows };

            // Reduce run fan-in to MAX_MERGE_FANIN via intermediate merge passes if many runs spilled
            while (activeRunPaths.length > MAX_MERGE_FANIN) {
                const nextRuns = [];
                for (let i = 0; i < activeRunPaths.length; i += MAX_MERGE_FANIN) {
                    const batch = activeRunPaths.slice(i, i + MAX_MERGE_FANIN);
                    if (batch.length === 1) {
                        nextRuns.push(batch[0]);
                        continue;
                    }
                    const mergedPath = path.join(spillDir, `run-${runSeq++}.ndjson`);
                    activeWriter = new SpillFileWriter(mergedPath, { budget: spillBudget });
                    // eslint-disable-next-line no-await-in-loop -- sequential multi-pass merge reduction
                    for await (const mergedItem of this._mergeSortedRuns(batch, resolvedSortExpressions, ctx.session)) {
                        await activeWriter.writeRecord({
                            k: mergedItem.sortKeys.map(toStorageValue),
                            r: mergedItem.rowPayload
                        });
                    }
                    const mergedBytes = activeWriter.bytesWritten;
                    // eslint-disable-next-line no-await-in-loop
                    await activeWriter.close();
                    activeWriter = null;
                    runFileBytes.set(mergedPath, mergedBytes);
                    nextRuns.push(mergedPath);
                    // eslint-disable-next-line no-await-in-loop
                    await Promise.allSettled(batch.map(p => fs.promises.unlink(p)));
                    for (const oldPath of batch) {
                        spillBudget.release(runFileBytes.get(oldPath) || 0);
                        runFileBytes.delete(oldPath);
                    }
                }
                activeRunPaths = nextRuns;
            }

            for await (const item of this._mergeSortedRuns(activeRunPaths, resolvedSortExpressions, ctx.session)) {
                yield deserializeSpillValue(item.rowPayload);
            }
        } finally {
            if (activeWriter) {
                await activeWriter.close().catch(() => {});
            }
            if (spillDir) {
                await fs.promises.rm(spillDir, { recursive: true, force: true }).catch(() => {});
            }
        }
    }

    toString() {
        return 'Sort';
    }
}
