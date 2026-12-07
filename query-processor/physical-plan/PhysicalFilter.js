import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalFilter extends PhysicalNode {
    constructor(input, condition) {
        super('PhysicalFilter', [input]);
        this.condition = condition;
    }

    async *execute(ctx) {
        let iterCount = 0;
        checkCancellation(ctx.session);
        for await (const row of this.children[0].execute(ctx)) {
            if ((++iterCount & 0xff) === 0) {
                await checkCancellationAndYield(ctx.session, iterCount);
            }
            // Build a row that includes outer-scope data for correlated subqueries
            const evalRow = this._mergeOuterRow(row, ctx);
            let conditionValue;
            if (ctx.subqueryExecutor) {
                conditionValue = await evaluateExpressionAsync(
                    ctx.tables, this.condition, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                );
            } else {
                conditionValue = evaluateExpression(
                    ctx.tables, this.condition, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session, ctx.params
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

        if (row && typeof row === 'object' && row._windowRow) {
            return {
                ...row,
                baseRow: this._mergeOuterRow(row.baseRow, ctx)
            };
        }

        // If inner row is a flat array, key it by the inner table identifier(s)
        // so an unaliased inner table shadows an outer table of the same name.
        if (Array.isArray(row)) {
            const innerFrom = ctx.fromClause?.from || ctx.fromClause;
            const innerTable = innerFrom?.table || innerFrom?.tableName || null;
            const innerSchema = innerFrom?.schema || innerFrom?.schemaName || innerFrom?.tableDescriptor?.schema || null;
            const innerQualified = innerSchema && innerTable ? `${innerSchema}.${innerTable}` : innerTable;
            const merged = typeof ctx.outerRow === 'object' && !Array.isArray(ctx.outerRow)
                ? { ...ctx.outerRow } : {};
            if (innerFrom?.alias) {
                merged[innerFrom.alias] = row;
            } else {
                if (innerQualified) merged[innerQualified] = row;
                if (innerTable) merged[innerTable] = row;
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
