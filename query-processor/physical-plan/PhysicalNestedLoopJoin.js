import evaluateExpression from '../../execution-engine/evaluateExpression.js';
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

        // Materialize right side for nested-loop
        const rightRows = [];
        for await (const r of rightChild.execute(ctx)) {
            rightRows.push(r);
        }

        const matchedRightIndices = new Set();
        const joinNode = ctx.fromClause?.from || ctx.fromClause;

        // Determine keys for combined row construction; include schema when unaliased
        // so cross-schema joins on same-named tables do not collide.
        const makeRowKey = (node, child) => {
            const alias = node?.alias || child?.alias;
            if (alias) return alias;
            const schema = node?.schema || child?.tableDescriptor?.schema;
            const table = node?.table || node?.tableName || child?.tableName;
            return schema ? `${schema}.${table}` : table;
        };
        const leftKey = makeRowKey(joinNode?.left, leftChild);
        const rightKey = makeRowKey(joinNode?.right, rightChild);

        for await (const leftRow of leftChild.execute(ctx)) {
            let matchFound = false;

            for (let i = 0; i < rightRows.length; i++) {
                const rightRow = rightRows[i];
                const combinedRow = { [leftKey]: leftRow, [rightKey]: rightRow };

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
                        conditionResult = evaluateExpression(
                            ctx.tables, this.condition, combinedRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session
                        );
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
                    yield { [leftKey]: leftRow, [rightKey]: nullRightRow };
                }
            }
        }

        // RIGHT / FULL: unmatched right rows
        if (this.joinType === 'RIGHT' || this.joinType === 'FULL') {
            for (let i = 0; i < rightRows.length; i++) {
                if (!matchedRightIndices.has(i)) {
                    const nullLeftRow = new Array(ctx.leftColumnCount || 0).fill(null);
                    yield { [leftKey]: nullLeftRow, [rightKey]: rightRows[i] };
                }
            }
        }
    }
}
