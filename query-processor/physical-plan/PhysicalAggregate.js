import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { PhysicalNode } from './PhysicalNode.js';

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
            let groupKey = 'SINGLE_GROUP';
            if (this.groupByExprs) {
                const keyValues = this.groupByExprs.map(expr =>
                    evaluateExpression(ctx.tables, expr, row, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session)
                );
                groupKey = JSON.stringify(keyValues);
            }
            if (!groups.has(groupKey)) {
                groups.set(groupKey, { isGroup: true, rows: [], key: groupKey });
            }
            groups.get(groupKey).rows.push(row);
        }

        // Empty table with no GROUP BY but aggregates → single empty group
        if (groups.size === 0 && !this.groupByExprs && this.hasAggregates) {
            groups.set('SINGLE_GROUP', { isGroup: true, rows: [] });
        }

        for (const group of groups.values()) {
            if (this.havingExpr) {
                const havingValue = evaluateExpression(
                    ctx.tables, this.havingExpr, group, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session
                );
                if (!havingValue) continue;
            }
            yield group;
        }
    }

    toString() {
        return 'Aggregate';
    }
}
