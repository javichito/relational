import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { coerceLimitOffsetValue } from '../../execution-engine/ParameterUtils.js';
import { streamVirtualTableRows } from '../../catalog/index.js';
import { PhysicalNode } from './PhysicalNode.js';

/**
 * PhysicalVirtualScan - Streams rows lazily from virtual system tables
 * (`pg_catalog.*`, `information_schema.*`) via async generators.
 *
 * Supports equality predicate hints for O(1) schema/table/OID pruning and
 * limit/offset pushdown so large catalogs never materialize O(T * C) arrays.
 */
export class PhysicalVirtualScan extends PhysicalNode {
    /**
     * @param {string} tableName - Virtual table name
     * @param {string|null} alias - Table alias
     * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} tableDescriptor - Table descriptor
     * @param {Object} [pushedHints={}] - Pushed-down equality hints (column -> literal value)
     */
    constructor(tableName, alias, tableDescriptor, pushedHints = {}) {
        super('PhysicalVirtualScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
        this.pushedHints = pushedHints;
    }

    toString() {
        const schemaName = this.tableDescriptor?.schema ?? 'pg_catalog';
        const fullName = `${schemaName}.${this.tableName}`;
        const display = this.alias && this.alias !== this.tableName
            ? `${fullName} AS ${this.alias}`
            : fullName;
        const hintKeys = Object.keys(this.pushedHints || {});
        if (hintKeys.length > 0) {
            return `VirtualScan [${display}] (hints: ${hintKeys.join(', ')})`;
        }
        return `VirtualScan [${display}]`;
    }

    async *execute(ctx) {
        let maxYields = null;
        if (this.limitExpr || this.offsetExpr) {
            let offsetVal = 0;
            if (this.offsetExpr) {
                const rawOffset = evaluateExpression(ctx.tables, this.offsetExpr, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params);
                offsetVal = coerceLimitOffsetValue(rawOffset, 'OFFSET');
            }
            let limitVal = null;
            if (this.limitExpr) {
                const rawLimit = evaluateExpression(ctx.tables, this.limitExpr, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params);
                limitVal = coerceLimitOffsetValue(rawLimit, 'LIMIT');
            }
            if (limitVal !== null) {
                maxYields = offsetVal + limitVal;
            }
        }

        const schemaName = this.tableDescriptor?.schema ?? 'pg_catalog';
        let yielded = 0;
        for await (const row of streamVirtualTableRows(ctx.catalog, schemaName, this.tableName, this.pushedHints, ctx.session)) {
            if (maxYields !== null && yielded >= maxYields) break;
            yield row;
            yielded++;
        }
    }
}
