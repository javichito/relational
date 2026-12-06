import fs from 'fs';
import path from 'path';
import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { compareValues } from '../../execution-engine/ValueUtils.js';
import { parseWorkMemBytes } from '../../execution-engine/GucRegistry.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { analyzeBoundExpression } from '../optimizer/PredicatePushdown.js';
import { PhysicalNode } from './PhysicalNode.js';
import {
    createSpillDir,
    createSpillBudget,
    estimateValueBytes,
    serializeSpillValue,
    deserializeSpillValue,
    SpillFileWriter,
    readSpillRecords
} from './SpillUtils.js';

const MERGE_ROW_OVERHEAD_BYTES = 64;

/**
 * Collects row-key and column-count metadata for every leaf scan under a physical subtree.
 *
 * @param {PhysicalNode} node - Root of the left or right child subtree
 * @param {Array<{ rowKey: string, colCount: number }>} [specs=[]] - Accumulator
 * @returns {Array<{ rowKey: string, colCount: number }>}
 */
function collectSubtreeTableSpecs(node, specs = []) {
    if (!node) return specs;
    if (node.tableName && (!node.children || node.children.length === 0)) {
        const schema = node.tableDescriptor?.schema;
        const rowKey = node.alias
            ? node.alias
            : (schema ? `${schema}.${node.tableName}` : node.tableName);
        const colCount = node.tableDescriptor?.columns?.length || 0;
        specs.push({ rowKey, colCount });
        return specs;
    }
    for (const child of node.children || []) {
        collectSubtreeTableSpecs(child, specs);
    }
    return specs;
}

/**
 * Builds a NULL-padded side object for unmatched outer-join rows.
 *
 * @param {Array<{ rowKey: string, colCount: number }>} specs
 * @param {string|null} fallbackKey
 * @param {number} fallbackColCount
 * @returns {Object}
 */
function buildNullSideObject(specs, fallbackKey, fallbackColCount) {
    if (specs.length > 0) {
        const obj = {};
        for (const spec of specs) {
            const count = spec.colCount > 0 ? spec.colCount : (fallbackColCount || 0);
            obj[spec.rowKey] = new Array(count).fill(null);
        }
        return obj;
    }
    return { [fallbackKey]: new Array(fallbackColCount || 0).fill(null) };
}

/**
 * Compares two non-null join key tuples element by element using SQL comparison semantics.
 *
 * @param {Array<*>} leftTuple
 * @param {Array<*>} rightTuple
 * @returns {number}
 */
function compareKeyTuples(leftTuple, rightTuple) {
    for (let i = 0; i < leftTuple.length; i++) {
        const cmp = compareValues(leftTuple[i], rightTuple[i]);
        if (cmp !== 0) {
            return cmp;
        }
    }
    return 0;
}

/**
 * PhysicalMergeJoin - Sort-Merge equi-join operator for pre-sorted/indexed inputs
 * supporting INNER, LEFT, RIGHT, and FULL outer joins, multi-column equi-join keys,
 * residual non-equi predicates, NULL-key skipping, and `work_mem` spill-to-disk for
 * large duplicate-key runs.
 */
export class PhysicalMergeJoin extends PhysicalNode {
    /**
     * @param {PhysicalNode} left - Left child physical operator ordered by `leftKeys` ascending
     * @param {PhysicalNode} right - Right child physical operator ordered by `rightKeys` ascending
     * @param {Array<Object>|Object} leftKeys - Bound equi-join key expression(s) for left child
     * @param {Array<Object>|Object} rightKeys - Bound equi-join key expression(s) for right child
     * @param {'INNER'|'LEFT'|'RIGHT'|'FULL'} [joinType='INNER'] - SQL join type
     * @param {Object|null} [residualCondition=null] - Remaining non-equi join conjuncts
     */
    constructor(left, right, leftKeys, rightKeys, joinType = 'INNER', residualCondition = null) {
        super('PhysicalMergeJoin', [left, right]);
        this.leftKeys = Array.isArray(leftKeys) ? leftKeys : [leftKeys];
        this.rightKeys = Array.isArray(rightKeys) ? rightKeys : [rightKeys];
        const normalizedType = (!joinType || joinType === 'INNER JOIN') ? 'INNER' : joinType;
        this.joinType = normalizedType;
        this.residualCondition = residualCondition || null;
        this.lastExecutionStats = null;
    }

    /**
     * Returns the EXPLAIN label for this merge join operator.
     *
     * @returns {string}
     */
    toString() {
        return `MergeJoin (${this.joinType || 'INNER'})`;
    }

    /**
     * Executes the streaming sort-merge join over ordered left and right inputs, spilling
     * duplicate-key groups to temporary disk storage if a run exceeds `work_mem`.
     *
     * @param {Object} ctx - Execution context
     * @yields {Object} Merged table-keyed join row
     */
    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;
        const leftSpecs = collectSubtreeTableSpecs(leftChild);
        const rightSpecs = collectSubtreeTableSpecs(rightChild);
        const leftRowKey = leftSpecs.length === 1 ? leftSpecs[0].rowKey : null;
        const rightRowKey = rightSpecs.length === 1 ? rightSpecs[0].rowKey : null;

        const emitUnmatchedLeft = this.joinType === 'LEFT' || this.joinType === 'FULL';
        const emitUnmatchedRight = this.joinType === 'RIGHT' || this.joinType === 'FULL';

        const rawWorkMem = ctx.workMem ?? ctx.gucs?.getOrNull('work_mem');
        const workMemBytes = parseWorkMemBytes(rawWorkMem);
        const spillBudget = createSpillBudget(ctx);

        const leftKeysHaveSubquery = Boolean(ctx.subqueryExecutor) &&
            this.leftKeys.some(k => analyzeBoundExpression(k).hasSubquery);
        const rightKeysHaveSubquery = Boolean(ctx.subqueryExecutor) &&
            this.rightKeys.some(k => analyzeBoundExpression(k).hasSubquery);
        const residualHasSubquery = Boolean(ctx.subqueryExecutor && this.residualCondition) &&
            analyzeBoundExpression(this.residualCondition).hasSubquery;

        const wrapRow = (row, singleKey) => (
            Array.isArray(row) && singleKey !== null ? { [singleKey]: row } : row
        );

        const combineRows = (leftRow, rightRow) => ({
            ...(Array.isArray(leftRow) ? { [leftRowKey]: leftRow } : leftRow),
            ...(Array.isArray(rightRow) ? { [rightRowKey]: rightRow } : rightRow)
        });

        const buildUnmatchedLeftRow = (leftRow) => ({
            ...(Array.isArray(leftRow) ? { [leftRowKey]: leftRow } : leftRow),
            ...buildNullSideObject(rightSpecs, rightRowKey, ctx.rightColumnCount)
        });

        const buildUnmatchedRightRow = (rightRow) => ({
            ...buildNullSideObject(leftSpecs, leftRowKey, ctx.leftColumnCount),
            ...(Array.isArray(rightRow) ? { [rightRowKey]: rightRow } : rightRow)
        });

        const evalSingleExpr = (expr, evalRow, useAsync) => {
            if (useAsync) {
                return evaluateExpressionAsync(
                    ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
                    ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                );
            }
            return evaluateExpression(
                ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, false, ctx.session, ctx.params
            );
        };

        const evalKeyTuple = async (row, keys, singleKey, useAsync) => {
            const wrapped = wrapRow(row, singleKey);
            const evalRow = ctx.outerRow ? { ...ctx.outerRow, ...wrapped } : wrapped;
            const tuple = new Array(keys.length);
            let hasNull = false;
            for (let i = 0; i < keys.length; i++) {
                const val = useAsync
                    // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves subquery ordering
                    ? await evalSingleExpr(keys[i], evalRow, true)
                    : evalSingleExpr(keys[i], evalRow, false);
                if (val === null || val === undefined) {
                    hasNull = true;
                }
                tuple[i] = val ?? null;
            }
            return { row, keyTuple: tuple, hasNull };
        };

        const passesResidual = async (combinedRow) => {
            if (!this.residualCondition) return true;
            const evalRow = ctx.outerRow ? { ...ctx.outerRow, ...combinedRow } : combinedRow;
            const res = residualHasSubquery
                ? await evalSingleExpr(this.residualCondition, evalRow, true)
                : evalSingleExpr(this.residualCondition, evalRow, false);
            return Boolean(res);
        };

        const leftIter = leftChild.execute(ctx);
        const rightIter = rightChild.execute(ctx);
        let leftRowCount = 0;
        let rightRowCount = 0;
        let spilledGroups = 0;
        let iterCount = 0;
        let spillDir = null;
        let activeWriter = null;

        const pullLeft = async () => {
            if ((++iterCount & 0xff) === 0) await checkCancellationAndYield(ctx.session, iterCount);
            const res = await leftIter.next();
            if (res.done) return null;
            leftRowCount++;
            return evalKeyTuple(res.value, this.leftKeys, leftRowKey, leftKeysHaveSubquery);
        };

        const pullRight = async () => {
            if ((++iterCount & 0xff) === 0) await checkCancellationAndYield(ctx.session, iterCount);
            const res = await rightIter.next();
            if (res.done) return null;
            rightRowCount++;
            return evalKeyTuple(res.value, this.rightKeys, rightRowKey, rightKeysHaveSubquery);
        };

        this.lastExecutionStats = {
            leftRows: 0,
            rightRows: 0,
            spilledGroups: 0,
            spillDir: null
        };

        checkCancellation(ctx.session);

        try {
            let leftItem = await pullLeft();
            let rightItem = await pullRight();

            while (leftItem !== null && rightItem !== null) {
                // Skip or emit NULL keys up front so both NULLS FIRST (IndexScan) and NULLS LAST (Sort) match SQL NULL rules
                if (leftItem.hasNull) {
                    if (emitUnmatchedLeft) {
                        yield buildUnmatchedLeftRow(leftItem.row);
                    }
                    // eslint-disable-next-line no-await-in-loop -- streaming merge pull
                    leftItem = await pullLeft();
                    continue;
                }

                if (rightItem.hasNull) {
                    if (emitUnmatchedRight) {
                        yield buildUnmatchedRightRow(rightItem.row);
                    }
                    // eslint-disable-next-line no-await-in-loop -- streaming merge pull
                    rightItem = await pullRight();
                    continue;
                }

                const cmp = compareKeyTuples(leftItem.keyTuple, rightItem.keyTuple);
                if (cmp < 0) {
                    if (emitUnmatchedLeft) {
                        yield buildUnmatchedLeftRow(leftItem.row);
                    }
                    // eslint-disable-next-line no-await-in-loop -- streaming merge pull
                    leftItem = await pullLeft();
                } else if (cmp > 0) {
                    if (emitUnmatchedRight) {
                        yield buildUnmatchedRightRow(rightItem.row);
                    }
                    // eslint-disable-next-line no-await-in-loop -- streaming merge pull
                    rightItem = await pullRight();
                } else {
                    const groupKey = leftItem.keyTuple;
                    let rightGroup = [];
                    let rightGroupBytes = 0;
                    let groupSpilled = false;
                    let spillFile = null;
                    let rightCount = 0;

                    while (
                        rightItem !== null &&
                        !rightItem.hasNull &&
                        compareKeyTuples(groupKey, rightItem.keyTuple) === 0
                    ) {
                        if (!groupSpilled) {
                            rightGroupBytes += MERGE_ROW_OVERHEAD_BYTES + estimateValueBytes(rightItem.row);
                            rightGroup.push(rightItem.row);
                            rightCount++;

                            if (rightGroupBytes > workMemBytes) {
                                groupSpilled = true;
                                if (!spillDir) {
                                    // eslint-disable-next-line no-await-in-loop -- create temp dir once per spilled run
                                    spillDir = await createSpillDir('mergejoin');
                                }
                                spillFile = path.join(spillDir, `group-${spilledGroups}.ndjson`);
                                spilledGroups++;
                                activeWriter = new SpillFileWriter(spillFile, { budget: spillBudget });
                                for (const bufferedRow of rightGroup) {
                                    // eslint-disable-next-line no-await-in-loop -- sequential buffered spill
                                    await activeWriter.writeRecord(serializeSpillValue(bufferedRow));
                                }
                                rightGroup = [];
                            }
                        } else {
                            // eslint-disable-next-line no-await-in-loop -- sequential spill write
                            await activeWriter.writeRecord(serializeSpillValue(rightItem.row));
                            rightCount++;
                        }
                        // eslint-disable-next-line no-await-in-loop -- streaming right duplicate run
                        rightItem = await pullRight();
                    }

                    let spilledGroupBytes = 0;
                    if (activeWriter) {
                        spilledGroupBytes = activeWriter.bytesWritten;
                        // eslint-disable-next-line no-await-in-loop -- finalize spill file before scanning
                        await activeWriter.close();
                        activeWriter = null;
                    }

                    const rightMatched = emitUnmatchedRight ? new Uint8Array(rightCount) : null;

                    while (
                        leftItem !== null &&
                        !leftItem.hasNull &&
                        compareKeyTuples(leftItem.keyTuple, groupKey) === 0
                    ) {
                        const leftRow = leftItem.row;
                        let leftMatched = false;

                        if (!groupSpilled) {
                            for (let idx = 0; idx < rightGroup.length; idx++) {
                                if ((++iterCount & 0xff) === 0) {
                                    // eslint-disable-next-line no-await-in-loop
                                    await checkCancellationAndYield(ctx.session, iterCount);
                                }
                                const combinedRow = combineRows(leftRow, rightGroup[idx]);
                                // eslint-disable-next-line no-await-in-loop -- residual check may evaluate async subqueries
                                if (await passesResidual(combinedRow)) {
                                    yield combinedRow;
                                    leftMatched = true;
                                    if (rightMatched) rightMatched[idx] = 1;
                                }
                            }
                        } else {
                            let idx = 0;
                            // eslint-disable-next-line no-await-in-loop -- streaming spilled duplicate run
                            for await (const rec of readSpillRecords(spillFile)) {
                                if ((++iterCount & 0xff) === 0) {
                                    await checkCancellationAndYield(ctx.session, iterCount);
                                }
                                const combinedRow = combineRows(leftRow, deserializeSpillValue(rec));
                                if (await passesResidual(combinedRow)) {
                                    yield combinedRow;
                                    leftMatched = true;
                                    if (rightMatched) rightMatched[idx] = 1;
                                }
                                idx++;
                            }
                        }

                        if (!leftMatched && emitUnmatchedLeft) {
                            yield buildUnmatchedLeftRow(leftRow);
                        }
                        // eslint-disable-next-line no-await-in-loop -- streaming left duplicate run
                        leftItem = await pullLeft();
                    }

                    if (emitUnmatchedRight) {
                        if (!groupSpilled) {
                            for (let idx = 0; idx < rightGroup.length; idx++) {
                                if (rightMatched[idx] === 0) {
                                    yield buildUnmatchedRightRow(rightGroup[idx]);
                                }
                            }
                        } else {
                            let idx = 0;
                            // eslint-disable-next-line no-await-in-loop -- draining unmatched spilled right rows
                            for await (const rec of readSpillRecords(spillFile)) {
                                if (rightMatched[idx] === 0) {
                                    yield buildUnmatchedRightRow(deserializeSpillValue(rec));
                                }
                                idx++;
                            }
                        }
                    }

                    if (spillFile) {
                        // eslint-disable-next-line no-await-in-loop -- clean up spilled group file once consumed
                        await fs.promises.unlink(spillFile).catch(() => {});
                        spillBudget.release(spilledGroupBytes);
                    }
                }
            }

            if (emitUnmatchedLeft) {
                while (leftItem !== null) {
                    yield buildUnmatchedLeftRow(leftItem.row);
                    // eslint-disable-next-line no-await-in-loop -- draining remaining left stream
                    leftItem = await pullLeft();
                }
            }

            if (emitUnmatchedRight) {
                while (rightItem !== null) {
                    yield buildUnmatchedRightRow(rightItem.row);
                    // eslint-disable-next-line no-await-in-loop -- draining remaining right stream
                    rightItem = await pullRight();
                }
            }
        } finally {
            this.lastExecutionStats = {
                leftRows: leftRowCount,
                rightRows: rightRowCount,
                spilledGroups,
                spillDir
            };
            if (typeof leftIter.return === 'function') {
                await leftIter.return().catch(() => {});
            }
            if (typeof rightIter.return === 'function') {
                await rightIter.return().catch(() => {});
            }
            if (activeWriter) {
                await activeWriter.close().catch(() => {});
            }
            if (spillDir) {
                await fs.promises.rm(spillDir, { recursive: true, force: true }).catch(() => {});
            }
        }
    }
}
