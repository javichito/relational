import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { isAsyncScalarFunction } from '../../execution-engine/ScalarFunctions.js';
import { serializeKeyValue } from '../../execution-engine/ValueUtils.js';
import { analyzeBoundExpression } from '../optimizer/PredicatePushdown.js';
import { PhysicalNode } from './PhysicalNode.js';
import { PhysicalFilter } from './PhysicalFilter.js';

/**
 * Checks recursively whether a bound expression requires asynchronous evaluation
 * (subqueries or async scalar functions such as NEXTVAL/SLEEP).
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
 * Streaming O(1)-memory deduplication operator for `SELECT DISTINCT ON (expr, ...)`.
 * Expects its child stream to be ordered so rows sharing equal DISTINCT ON keys are
 * adjacent, emits only the first row of each key group, and uses canonical key
 * serialization (`NULL = NULL`, normalized Decimal/temporal/UUID/JSONB/Array equality).
 */
export class PhysicalDistinctOn extends PhysicalNode {
    /**
     * @param {PhysicalNode} input - Child physical operator producing ordered rows
     * @param {Array<Object>} distinctOnExpressions - Bound DISTINCT ON key expressions
     */
    constructor(input, distinctOnExpressions) {
        super('PhysicalDistinctOn', [input]);
        this.distinctOnExpressions = distinctOnExpressions || [];
        this.lastExecutionStats = null;
    }

    /**
     * Evaluates all DISTINCT ON key expressions synchronously for one row.
     * @param {Object|Array} row
     * @param {Object} ctx
     * @returns {Array<*>}
     * @private
     */
    _evaluateKeysSync(row, ctx) {
        const sourceRow = row._sourceRow || row;
        const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, sourceRow, ctx);
        const values = new Array(this.distinctOnExpressions.length);
        for (let i = 0; i < this.distinctOnExpressions.length; i++) {
            values[i] = evaluateExpression(
                ctx.tables, this.distinctOnExpressions[i], evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, false, ctx.session, ctx.params
            );
        }
        return values;
    }

    /**
     * Evaluates all DISTINCT ON key expressions asynchronously for one row.
     * @param {Object|Array} row
     * @param {Object} ctx
     * @returns {Promise<Array<*>>}
     * @private
     */
    async _evaluateKeysAsync(row, ctx) {
        const sourceRow = row._sourceRow || row;
        const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, sourceRow, ctx);
        const values = new Array(this.distinctOnExpressions.length);
        for (let i = 0; i < this.distinctOnExpressions.length; i++) {
            // eslint-disable-next-line no-await-in-loop -- preserve subquery/side-effect evaluation order
            values[i] = await evaluateExpressionAsync(
                ctx.tables, this.distinctOnExpressions[i], evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
            );
        }
        return values;
    }

    /**
     * Streams rows from the ordered child and yields only the first row of each
     * contiguous DISTINCT ON key group in O(1) memory.
     * @param {Object} ctx - Execution context
     * @yields {Object|Array} First row for each distinct key group
     */
    async *execute(ctx) {
        const hasAsync = this.distinctOnExpressions.some(exprNeedsAsync);

        let hasLastKey = false;
        let lastKey = null;
        let inputRows = 0;
        let outputRows = 0;
        let iterCount = 0;

        this.lastExecutionStats = {
            inputRows: 0,
            outputRows: 0,
            streaming: true
        };

        try {
            checkCancellation(ctx.session);

            for await (const row of this.children[0].execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                inputRows += 1;

                const values = hasAsync
                    ? await this._evaluateKeysAsync(row, ctx)
                    : this._evaluateKeysSync(row, ctx);

                const key = serializeKeyValue(values);
                if (hasLastKey && key === lastKey) {
                    continue;
                }

                hasLastKey = true;
                lastKey = key;
                outputRows += 1;
                yield row;
            }
        } finally {
            this.lastExecutionStats.inputRows = inputRows;
            this.lastExecutionStats.outputRows = outputRows;
        }
    }

    toString() {
        return 'Unique';
    }
}
