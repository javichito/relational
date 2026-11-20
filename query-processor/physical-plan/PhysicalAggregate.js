import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { serializeKeyValue } from '../../execution-engine/ValueUtils.js';
import { PhysicalNode } from './PhysicalNode.js';
import { PhysicalFilter } from './PhysicalFilter.js';

/**
 * Handles GROUP BY, HAVING, and implicit aggregation (e.g. SELECT COUNT(*) FROM t).
 */
export class PhysicalAggregate extends PhysicalNode {
    constructor(input, groupByExprs, havingExpr, hasAggregates) {
        super('PhysicalAggregate', input ? [input] : []);
        this.groupByExprs = groupByExprs;
        this.havingExpr = havingExpr;
        this.hasAggregates = hasAggregates;
    }

    async *execute(ctx) {
        const groups = new Map();

        for await (const row of this.children[0].execute(ctx)) {
            const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, row, ctx);
            let groupKey = 'SINGLE_GROUP';
            if (this.groupByExprs) {
                const keyValues = [];
                for (const expr of this.groupByExprs) {
                    if (ctx.subqueryExecutor) {
                        // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                        keyValues.push(await evaluateExpressionAsync(
                            ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                        ));
                    } else {
                        keyValues.push(evaluateExpression(
                            ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session, ctx.params
                        ));
                    }
                }
                groupKey = serializeKeyValue(keyValues);
            }
            if (!groups.has(groupKey)) {
                groups.set(groupKey, { isGroup: true, rows: [], key: groupKey });
            }
            groups.get(groupKey).rows.push(evalRow);
        }

        // Empty table with no GROUP BY but aggregates → single empty group
        if (groups.size === 0 && !this.groupByExprs && this.hasAggregates) {
            const emptyGroup = ctx.outerRow
                ? { ...ctx.outerRow, isGroup: true, rows: [] }
                : { isGroup: true, rows: [] };
            groups.set('SINGLE_GROUP', emptyGroup);
        }

        for (const group of groups.values()) {
            if (this.havingExpr) {
                const evalGroup = ctx.outerRow ? { ...ctx.outerRow, ...group } : group;
                let havingValue;
                if (ctx.subqueryExecutor) {
                    // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                    havingValue = await evaluateExpressionAsync(
                        ctx.tables, this.havingExpr, evalGroup, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                    );
                } else {
                    havingValue = evaluateExpression(
                        ctx.tables, this.havingExpr, evalGroup, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session, ctx.params
                    );
                }
                if (!havingValue) continue;
            }
            yield group;
        }
    }

    toString() {
        return 'Aggregate';
    }
}
