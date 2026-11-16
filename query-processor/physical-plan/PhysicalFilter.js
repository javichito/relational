import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalFilter extends PhysicalNode {
    constructor(input, condition) {
        super('PhysicalFilter', [input]);
        this.condition = condition;
    }

    async *execute(ctx) {
        for await (const row of this.children[0].execute(ctx)) {
            // Build a row that includes outer-scope data for correlated subqueries
            const evalRow = this._mergeOuterRow(row, ctx);
            let conditionValue;
            if (ctx.subqueryExecutor) {
                conditionValue = await evaluateExpressionAsync(
                    ctx.tables, this.condition, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session
                );
            } else {
                conditionValue = evaluateExpression(
                    ctx.tables, this.condition, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session
                );
            }
            if (conditionValue) yield row;
        }
    }

    /**
     * Merge outer row data into an inner row so correlated references resolve.
     * @param {Array|Object} row - Inner row (flat array or keyed object).
     * @param {Object} ctx - Execution context with optional outerRow.
     * @returns {Array|Object} Row suitable for expression evaluation.
     */
    _mergeOuterRow(row, ctx) {
        if (!ctx.outerRow) return row;

        // If inner row is a flat array, key it by the inner table alias
        if (Array.isArray(row)) {
            const innerFrom = ctx.fromClause?.from || ctx.fromClause;
            const innerAlias = innerFrom?.alias || innerFrom?.table || innerFrom?.tableName;
            const merged = typeof ctx.outerRow === 'object' && !Array.isArray(ctx.outerRow)
                ? { ...ctx.outerRow } : {};
            if (innerAlias) {
                merged[innerAlias] = row;
            }
            return merged;
        }

        // If inner row is already keyed (join), merge outer keys in
        return { ...ctx.outerRow, ...row };
    }

    toString() {
        return 'Filter';
    }
}
