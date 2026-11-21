import { PhysicalNode } from './PhysicalNode.js';

/**
 * PhysicalDerivedScan - Executes a derived table (`FROM (SELECT ...) AS alias`) or expanded
 * view subquery and yields projected value arrays matching `tableDescriptor.columns`.
 */
export class PhysicalDerivedScan extends PhysicalNode {
    /**
     * @param {string} alias - Derived table or view alias
     * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} tableDescriptor - Synthetic table descriptor
     * @param {Object} boundSubquery - BoundSelect or BoundSetOperation AST for the subquery
     * @param {PhysicalNode|null} [subqueryPlan=null] - Optional optimized physical plan for EXPLAIN display
     */
    constructor(alias, tableDescriptor, boundSubquery, subqueryPlan = null) {
        super('PhysicalDerivedScan', []);
        this.alias = alias;
        this.tableName = alias;
        this.tableDescriptor = tableDescriptor;
        this.boundSubquery = boundSubquery;
        this.subqueryPlan = subqueryPlan;
    }

    toString() {
        return `SubqueryScan [AS ${this.alias}]`;
    }

    explain(indent = '') {
        let result = super.explain(indent);
        if (this.subqueryPlan && typeof this.subqueryPlan.explain === 'function') {
            result += this.subqueryPlan.explain(indent + '  ');
        }
        return result;
    }

    async *execute(ctx) {
        if (!ctx.derivedExecutor) {
            throw new Error('PhysicalDerivedScan requires ctx.derivedExecutor');
        }
        const rows = await ctx.derivedExecutor(this.boundSubquery);
        for (const row of rows) {
            yield row;
        }
    }
}
