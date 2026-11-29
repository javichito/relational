import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { coerceLimitOffsetValue } from '../../execution-engine/ParameterUtils.js';
import { serializeKeyValue } from '../../execution-engine/ValueUtils.js';
import { checkCancellation } from '../../execution-engine/QueryCancellation.js';
import { PhysicalNode } from './PhysicalNode.js';

/**
 * PhysicalBitmapOrScan - Executes a union of multiple index-backed branch scans
 * (typically produced from compound `OR` predicates) and deduplicates matching rows
 * by primary row key so each qualifying row is yielded at most once.
 *
 * Branch plans live in `this.branchScans` rather than `this.children` so downstream
 * join and DML walkers continue treating this node as a single leaf table scan.
 */
export class PhysicalBitmapOrScan extends PhysicalNode {
    /**
     * @param {string} tableName - Base table name
     * @param {string|null} alias - Optional table alias
     * @param {Object} tableDescriptor - Table descriptor metadata
     * @param {Array<PhysicalNode>} branchScans - Non-empty list of per-branch scan subplans
     */
    constructor(tableName, alias, tableDescriptor, branchScans) {
        super('PhysicalBitmapOrScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
        this.branchScans = branchScans || [];
        this.limitExpr = null;
        this.offsetExpr = null;
    }

    /**
     * Returns the EXPLAIN label for this bitmap-OR union scan.
     *
     * @returns {string}
     */
    toString() {
        const display = this.alias && this.alias !== this.tableName
            ? `${this.tableName} AS ${this.alias}`
            : this.tableName;
        return `BitmapOrScan [${display}]`;
    }

    /**
     * Formats EXPLAIN output including each child branch scan subtree.
     *
     * @param {string} [indent='']
     * @returns {string}
     */
    explain(indent = '') {
        const costStr = this.estimatedCost != null
            ? ` (cost=${this.estimatedCost.toFixed(2)})`
            : '';
        let result = `${indent}${this.toString()}${costStr}\n`;
        for (const branch of this.branchScans) {
            result += branch.explain(indent + '  ');
        }
        return result;
    }

    /**
     * Evaluates each index-backed branch scan sequentially and yields deduplicated rows.
     *
     * @param {Object} ctx - Execution context
     * @yields {Array} Deduplicated row array with `_meta` attached
     */
    async *execute(ctx) {
        let maxYields = null;
        if (this.limitExpr || this.offsetExpr) {
            let offsetVal = 0;
            if (this.offsetExpr) {
                const rawOffset = evaluateExpression(
                    ctx.tables, this.offsetExpr, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params
                );
                offsetVal = coerceLimitOffsetValue(rawOffset, 'OFFSET');
            }
            let limitVal = null;
            if (this.limitExpr) {
                const rawLimit = evaluateExpression(
                    ctx.tables, this.limitExpr, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params
                );
                limitVal = coerceLimitOffsetValue(rawLimit, 'LIMIT');
            }
            if (limitVal !== null) {
                maxYields = offsetVal + limitVal;
            }
        }

        const seenKeys = new Set();
        let yielded = 0;
        let iterCount = 0;
        checkCancellation(ctx.session);

        for (const branch of this.branchScans) {
            // eslint-disable-next-line no-await-in-loop -- scan branches sequentially to bound memory and deduplicate rows cleanly
            for await (const row of branch.execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    checkCancellation(ctx.session);
                }
                const dedupKey = row?._meta?.key ?? serializeKeyValue(row);
                if (seenKeys.has(dedupKey)) {
                    continue;
                }
                seenKeys.add(dedupKey);
                yield row;
                yielded++;
                if (maxYields !== null && yielded >= maxYields) {
                    return;
                }
            }
        }
    }
}
