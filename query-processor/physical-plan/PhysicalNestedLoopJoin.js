import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalNestedLoopJoin extends PhysicalNode {
    constructor(left, right, condition, joinType) {
        super('PhysicalNestedLoopJoin', [left, right]);
        this.condition = condition;
        this.joinType = joinType;
    }

    toString() {
        return `NestedLoopJoin (${this.joinType || 'INNER'})`;
    }

    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;
        let iterCount = 0;
        checkCancellation(ctx.session);

        // Materialize right side for nested-loop
        const rightRows = [];
        for await (const r of rightChild.execute(ctx)) {
            if ((++iterCount & 0xff) === 0) {
                await checkCancellationAndYield(ctx.session, iterCount);
            }
            rightRows.push(r);
        }

        const matchedRightIndices = new Set();
        // Determine keys for combined row construction; unwrap Filter/Project to find
        // the underlying scan's alias or schema-qualified table name.
        const makeRowKey = (child) => {
            let cur = child;
            while (cur && !cur.tableName && cur.children?.length === 1) {
                cur = cur.children[0];
            }
            if (!cur || !cur.tableName) return null;
            if (cur.alias) return cur.alias;
            const schema = cur.tableDescriptor?.schema;
            return schema ? `${schema}.${cur.tableName}` : cur.tableName;
        };
        const leftKey = makeRowKey(leftChild);
        const rightKey = makeRowKey(rightChild);

        for await (const leftRow of leftChild.execute(ctx)) {
            let matchFound = false;

            for (let i = 0; i < rightRows.length; i++) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                const rightRow = rightRows[i];
                const combinedRow = {
                    ...(Array.isArray(leftRow) ? { [leftKey]: leftRow } : leftRow),
                    ...(Array.isArray(rightRow) ? { [rightKey]: rightRow } : rightRow)
                };

                let conditionResult = false;
                if (this.condition) {
                    if (this.condition.type === 'BoundJoinCondition') {
                        // USING or NATURAL (resolved columns)
                        const leftCols = ctx.leftColumns || [];
                        const rightCols = ctx.rightColumns || [];
                        conditionResult = this.condition.columns.every(colName => {
                            const leftColIndex = leftCols.findIndex(c => c.name.toLowerCase() === colName.toLowerCase());
                            const rightColIndex = rightCols.findIndex(c => c.name.toLowerCase() === colName.toLowerCase());
                            return combinedRow[leftKey][leftColIndex] === combinedRow[rightKey][rightColIndex];
                        });
                    } else {
                        const evalRow = ctx.outerRow ? { ...ctx.outerRow, ...combinedRow } : combinedRow;
                        if (ctx.subqueryExecutor) {
                            // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                            conditionResult = await evaluateExpressionAsync(
                                ctx.tables, this.condition, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                            );
                        } else {
                            conditionResult = evaluateExpression(
                                ctx.tables, this.condition, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session, ctx.params
                            );
                        }
                    }
                } else {
                    // Cartesian product (CROSS JOIN)
                    conditionResult = true;
                }

                if (conditionResult) {
                    yield combinedRow;
                    matchFound = true;
                    matchedRightIndices.add(i);
                }
            }

            if (!matchFound) {
                if (this.joinType === 'LEFT' || this.joinType === 'FULL') {
                    const nullRightRow = new Array(ctx.rightColumnCount || 0).fill(null);
                    yield {
                        ...(Array.isArray(leftRow) ? { [leftKey]: leftRow } : leftRow),
                        [rightKey]: nullRightRow
                    };
                }
            }
        }

        // RIGHT / FULL: unmatched right rows
        if (this.joinType === 'RIGHT' || this.joinType === 'FULL') {
            for (let i = 0; i < rightRows.length; i++) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                if (!matchedRightIndices.has(i)) {
                    const nullLeftRow = new Array(ctx.leftColumnCount || 0).fill(null);
                    const rightRow = rightRows[i];
                    yield {
                        [leftKey]: nullLeftRow,
                        ...(Array.isArray(rightRow) ? { [rightKey]: rightRow } : rightRow)
                    };
                }
            }
        }
    }
}
