import { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { compareValues } from '../../execution-engine/ValueUtils.js';
import { checkCancellation } from '../../execution-engine/QueryCancellation.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { PhysicalNode } from './PhysicalNode.js';
import { PhysicalFilter } from './PhysicalFilter.js';

export class PhysicalSort extends PhysicalNode {
    constructor(input, sortExpressions) {
        super('PhysicalSort', [input]);
        this.sortExpressions = sortExpressions;
    }

    async *execute(ctx) {
        let iterCount = 0;
        checkCancellation(ctx.session);

        // Buffer all rows from child
        const rows = [];
        for await (const row of this.children[0].execute(ctx)) {
            if ((++iterCount & 0xff) === 0) {
                checkCancellation(ctx.session);
            }
            rows.push(row);
        }

        // Pre-resolve positional ORDER BY expressions (e.g., ORDER BY 1)
        const resolvedSortExpressions = this.sortExpressions.map(order => {
            if (typeof order.columnIndex === 'number') {
                return order;
            }
            let expr = order.expression;
            if ((expr.type === 'LITERAL' || expr.type === 'BoundLiteral') && typeof expr.value === 'number') {
                const index = expr.value - 1;
                if (index >= 0 && index < ctx.selectExpressions.length) {
                    expr = ctx.selectExpressions[index].boundExpression || ctx.selectExpressions[index].expression;
                } else {
                    throw new ValidationError(`ORDER BY position ${expr.value} is not in select list`);
                }
            }
            return { ...order, expression: expr };
        });

        // Pre-evaluate sort keys asynchronously for all rows to support subqueries and O(N) evaluation
        const evaluatedRows = [];
        for (const row of rows) {
            if ((++iterCount & 0xff) === 0) {
                checkCancellation(ctx.session);
            }
            const sourceRow = row._sourceRow || row;
            const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, sourceRow, ctx);
            const sortKeys = [];
            for (const order of resolvedSortExpressions) {
                if (typeof order.columnIndex === 'number' && Array.isArray(row._projected)) {
                    sortKeys.push(row._projected[order.columnIndex]);
                } else {
                    const key = await evaluateExpressionAsync(ctx.tables, order.expression, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params);
                    sortKeys.push(key);
                }
            }
            evaluatedRows.push({ row, sortKeys });
        }

        evaluatedRows.sort((a, b) => {
            if ((++iterCount & 0xff) === 0) {
                checkCancellation(ctx.session);
            }
            const keysA = a.sortKeys;
            const keysB = b.sortKeys;
            for (let i = 0; i < resolvedSortExpressions.length; i++) {
                const cmp = compareValues(keysA[i], keysB[i]);
                if (cmp !== 0) {
                    const dir = resolvedSortExpressions[i].order === 'DESC' || resolvedSortExpressions[i].direction === 'DESC';
                    return dir ? -cmp : cmp;
                }
            }
            return 0;
        });

        for (const item of evaluatedRows) {
            yield item.row;
        }
    }

    toString() {
        return 'Sort';
    }
}
