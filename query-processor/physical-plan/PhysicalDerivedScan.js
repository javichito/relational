import { PhysicalNode } from './PhysicalNode.js';

/**
 * PhysicalDerivedScan - Executes a derived table (`FROM (SELECT ...) AS alias`), CTE reference,
 * or expanded view subquery and yields projected value arrays matching `tableDescriptor.columns`.
 */
export class PhysicalDerivedScan extends PhysicalNode {
    /**
     * @param {string} alias - Derived table, CTE, or view alias
     * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} tableDescriptor - Synthetic table descriptor
     * @param {Object} boundSubquery - BoundSelect or BoundSetOperation AST for the subquery
     * @param {PhysicalNode|null} [subqueryPlan=null] - Optional optimized physical plan for EXPLAIN display
     * @param {string|null} [cteId=null] - Unique CTE identifier within the enclosing query for per-query memoization
     * @param {string|null} [cteName=null] - Original CTE name for EXPLAIN labeling
     * @param {boolean|null} [materialized=null] - Explicit MATERIALIZED (true) / NOT MATERIALIZED (false) hint
     */
    constructor(alias, tableDescriptor, boundSubquery, subqueryPlan = null, cteId = null, cteName = null, materialized = null) {
        super('PhysicalDerivedScan', []);
        this.alias = alias;
        this.tableName = alias;
        this.tableDescriptor = tableDescriptor;
        this.boundSubquery = boundSubquery;
        this.subqueryPlan = subqueryPlan;
        this.cteId = cteId;
        this.cteName = cteName;
        this.materialized = materialized;
    }

    toString() {
        if (this.cteName) {
            return this.alias && this.alias !== this.cteName
                ? `CTE Scan on ${this.cteName} AS ${this.alias}`
                : `CTE Scan on ${this.cteName}`;
        }
        return `SubqueryScan [AS ${this.alias}]`;
    }

    explain(indent = '', visitedCtes = null) {
        const seen = visitedCtes || new Set();
        let result = super.explain(indent, seen);
        if (this.subqueryPlan && typeof this.subqueryPlan.explain === 'function') {
            if (this.cteId) {
                // Expand each CTE subplan once per EXPLAIN output to avoid exponential duplication on chained/reused CTEs
                if (!seen.has(this.cteId)) {
                    seen.add(this.cteId);
                    result += this.subqueryPlan.explain(indent + '  ', seen);
                }
            } else {
                result += this.subqueryPlan.explain(indent + '  ', seen);
            }
        }
        return result;
    }

    async *execute(ctx) {
        if (!ctx.derivedExecutor) {
            throw new Error('PhysicalDerivedScan requires ctx.derivedExecutor');
        }
        const cteMeta = this.cteId
            ? { cteId: this.cteId, cteName: this.cteName, materialized: this.materialized }
            : null;
        const rows = await ctx.derivedExecutor(this.boundSubquery, cteMeta);
        for (const row of rows) {
            yield row;
        }
    }
}
