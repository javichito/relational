import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { PhysicalNode } from './PhysicalNode.js';
import { PhysicalFilter } from './PhysicalFilter.js';

export class PhysicalProject extends PhysicalNode {
    constructor(input, projections) {
        super('PhysicalProject', input ? [input] : []);
        this.projections = projections;
    }

    async *execute(ctx) {
        let iterCount = 0;
        checkCancellation(ctx.session);
        for await (const row of this.children[0].execute(ctx)) {
            if ((++iterCount & 0xff) === 0) {
                await checkCancellationAndYield(ctx.session, iterCount);
            }
            const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, row, ctx);
            let projected;
            if (ctx.subqueryExecutor) {
                projected = [];
                for (const exp of this.projections) {
                    // eslint-disable-next-line no-await-in-loop -- subquery projections must be sequential
                    const val = await evaluateExpressionAsync(
                        ctx.tables, exp.boundExpression || exp.expression, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                    );
                    projected.push(val);
                }
            } else {
                projected = this.projections.map(exp =>
                    evaluateExpression(ctx.tables, exp.boundExpression || exp.expression, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, false, ctx.session, ctx.params)
                );
            }
            yield { _projected: projected, _sourceRow: row };
        }
    }

    toString() {
        return 'Project';
    }
}
