
/**
 * Base class for all logical plan nodes.
 */
export class LogicalNode {
    constructor(type, children = []) {
        this.type = type;
        this.children = children;
    }

    /**
     * Returns a string representation of the node.
     */
    toString() {
        return `${this.type}`;
    }

    /**
     * Pretty prints the plan tree.
     */
    explain(indent = '') {
        let result = `${indent}${this.toString()}\n`;
        for (const child of this.children) {
            if (child && typeof child.explain === 'function') {
                result += child.explain(indent + '  ');
            }
        }
        return result;
    }
}

export class LogicalProject extends LogicalNode {
    constructor(input, projections) {
        super('LogicalProject', input ? [input] : []);
        this.projections = projections; // List of BoundExpressions
    }

    toString() {
        return `LogicalProject [${this.projections.map(p => p.alias || p.toString()).join(', ')}]`;
    }
}

export class LogicalFilter extends LogicalNode {
    constructor(input, condition) {
        super('LogicalFilter', [input]);
        this.condition = condition; // BoundExpression
    }

    toString() {
        return `LogicalFilter [${this.condition}]`;
    }
}

export class LogicalScan extends LogicalNode {
    constructor(tableName, alias, tableDescriptor) {
        super('LogicalScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
    }

    toString() {
        return `LogicalScan [${this.tableName} AS ${this.alias}]`;
    }
}

export class LogicalVirtualScan extends LogicalNode {
    constructor(tableName, alias, tableDescriptor) {
        super('LogicalVirtualScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
    }

    toString() {
        const schemaName = this.tableDescriptor?.schema ?? 'pg_catalog';
        return `LogicalVirtualScan [${schemaName}.${this.tableName} AS ${this.alias}]`;
    }
}

export class LogicalDerivedScan extends LogicalNode {
    constructor(subqueryPlan, alias, tableDescriptor, boundSubquery, cteId = null, cteName = null, materialized = null) {
        super('LogicalDerivedScan', []);
        this.subqueryPlan = subqueryPlan;
        this.alias = alias;
        this.tableName = alias;
        this.tableDescriptor = tableDescriptor;
        this.boundSubquery = boundSubquery;
        this.cteId = cteId;
        this.cteName = cteName;
        this.materialized = materialized;
    }

    toString() {
        if (this.cteName) {
            return this.alias && this.alias !== this.cteName
                ? `LogicalDerivedScan [CTE ${this.cteName} AS ${this.alias}]`
                : `LogicalDerivedScan [CTE ${this.cteName}]`;
        }
        return `LogicalDerivedScan [AS ${this.alias}]`;
    }
}

export class LogicalTableFunctionScan extends LogicalNode {
    constructor(functionName, args, alias, tableDescriptor) {
        super('LogicalTableFunctionScan', []);
        this.functionName = functionName;
        this.args = args;
        this.alias = alias;
        this.tableName = alias;
        this.tableDescriptor = tableDescriptor;
    }

    toString() {
        return `LogicalTableFunctionScan (${this.functionName}) [AS ${this.alias}]`;
    }
}

export class LogicalJoin extends LogicalNode {
    constructor(left, right, joinType, condition) {
        super('LogicalJoin', [left, right]);
        this.joinType = joinType;
        this.condition = condition;
    }

    toString() {
        return `LogicalJoin ${this.joinType} [${this.condition}]`;
    }
}

/**
 * Logical hash semi-join operator representing `IN`, `= ANY`, or uncorrelated/decorrelated `EXISTS`.
 */
export class LogicalHashSemiJoin extends LogicalNode {
    /**
     * @param {LogicalNode} left - Outer left logical plan
     * @param {LogicalNode} right - Inner subquery logical plan
     * @param {Array<Object>} [leftKeys=[]] - Bound key expressions on left input
     * @param {Array<Object>} [rightKeys=[]] - Bound key expressions on right input
     * @param {Object|null} [residualCondition=null] - Optional non-equi correlated residual predicate
     * @param {Object|null} [rightBoundQuery=null] - BoundSelect metadata for subquery context
     * @param {boolean} [useProjectedRightKey=false] - True for `IN` / `= ANY` (uses projected column 0)
     */
    constructor(
        left,
        right,
        leftKeys = [],
        rightKeys = [],
        residualCondition = null,
        rightBoundQuery = null,
        useProjectedRightKey = false
    ) {
        super('LogicalHashSemiJoin', [left, right]);
        this.leftKeys = leftKeys;
        this.rightKeys = rightKeys;
        this.residualCondition = residualCondition;
        this.rightBoundQuery = rightBoundQuery;
        this.useProjectedRightKey = Boolean(useProjectedRightKey);
    }

    toString() {
        return 'LogicalHashSemiJoin';
    }
}

/**
 * Logical hash anti-join operator representing `NOT IN`, `<> ALL`, or uncorrelated/decorrelated `NOT EXISTS`.
 */
export class LogicalHashAntiJoin extends LogicalNode {
    /**
     * @param {LogicalNode} left - Outer left logical plan
     * @param {LogicalNode} right - Inner subquery logical plan
     * @param {Array<Object>} [leftKeys=[]] - Bound key expressions on left input
     * @param {Array<Object>} [rightKeys=[]] - Bound key expressions on right input
     * @param {'NOT_EXISTS'|'NOT_IN'} [antiJoinMode='NOT_EXISTS'] - Three-valued NULL semantics mode
     * @param {Object|null} [residualCondition=null] - Optional non-equi correlated residual predicate
     * @param {Object|null} [rightBoundQuery=null] - BoundSelect metadata for subquery context
     * @param {boolean} [useProjectedRightKey=false] - True for `NOT IN` / `<> ALL` (uses projected column 0)
     */
    constructor(
        left,
        right,
        leftKeys = [],
        rightKeys = [],
        antiJoinMode = 'NOT_EXISTS',
        residualCondition = null,
        rightBoundQuery = null,
        useProjectedRightKey = false
    ) {
        super('LogicalHashAntiJoin', [left, right]);
        this.leftKeys = leftKeys;
        this.rightKeys = rightKeys;
        this.antiJoinMode = antiJoinMode === 'NOT_IN' ? 'NOT_IN' : 'NOT_EXISTS';
        this.residualCondition = residualCondition;
        this.rightBoundQuery = rightBoundQuery;
        this.useProjectedRightKey = Boolean(useProjectedRightKey);
    }

    toString() {
        return `LogicalHashAntiJoin (${this.antiJoinMode})`;
    }
}

export class LogicalLimit extends LogicalNode {
    constructor(input, limit, offset) {
        super('LogicalLimit', [input]);
        this.limit = limit;
        this.offset = offset;
    }

    toString() {
        return `LogicalLimit [LIMIT: ${this.limit}, OFFSET: ${this.offset}]`;
    }
}

export class LogicalSort extends LogicalNode {
    constructor(input, sortExpressions) {
        super('LogicalSort', [input]);
        this.sortExpressions = sortExpressions; // Array of { expression, direction, nullsOrder }
    }

    toString() {
        return `LogicalSort [${this.sortExpressions.map(s => `${s.expression} ${s.direction}${s.nullsOrder ? ` NULLS ${s.nullsOrder}` : ''}`).join(', ')}]`;
    }
}

/**
 * Logical deduplication operator for `SELECT DISTINCT`.
 */
export class LogicalDistinct extends LogicalNode {
    /**
     * @param {LogicalNode} input - Child logical plan node
     */
    constructor(input) {
        super('LogicalDistinct', [input]);
    }

    toString() {
        return 'LogicalDistinct';
    }
}

/**
 * Logical streaming deduplication operator for `SELECT DISTINCT ON (expr, ...)`.
 * Expects its child input to be ordered by the DISTINCT ON expressions.
 */
export class LogicalDistinctOn extends LogicalNode {
    /**
     * @param {LogicalNode} input - Child logical plan node
     * @param {Array<Object>} distinctOnExpressions - Bound DISTINCT ON key expressions
     */
    constructor(input, distinctOnExpressions) {
        super('LogicalDistinctOn', [input]);
        this.distinctOnExpressions = distinctOnExpressions;
    }

    toString() {
        return `LogicalDistinctOn [${this.distinctOnExpressions.length} exprs]`;
    }
}

export class LogicalAggregate extends LogicalNode {
    constructor(input, groupByExprs, havingExpr, hasAggregates) {
        super('LogicalAggregate', [input]);
        this.groupByExprs = groupByExprs;
        this.havingExpr = havingExpr;
        this.hasAggregates = hasAggregates;
    }

    toString() {
        return `LogicalAggregate [GROUP BY: ${this.groupByExprs ? this.groupByExprs.length + ' exprs' : 'none'}]`;
    }
}

/**
 * Logical window function evaluation operator.
 */
export class LogicalWindow extends LogicalNode {
    /**
     * @param {LogicalNode|null} input - Child logical plan node
     * @param {Array<Object>} windowSpecs - Window function descriptors evaluated in this stage
     * @param {Array<Object>} [partitionBy=[]] - Shared partition key expressions
     * @param {Array<Object>} [maxOrderBy=[]] - Maximal ORDER BY prefix for this stage
     */
    constructor(input, windowSpecs, partitionBy = [], maxOrderBy = []) {
        super('LogicalWindow', input ? [input] : []);
        this.windowSpecs = windowSpecs;
        this.partitionBy = partitionBy;
        this.maxOrderBy = maxOrderBy;
    }

    toString() {
        const names = this.windowSpecs.map(w => `${w.functionName}()`).join(', ');
        return `LogicalWindow [${names}]`;
    }
}

export class LogicalLockRows extends LogicalNode {
    constructor(input, lockMode, option = null, filterPredicate = null) {
        super('LogicalLockRows', [input]);
        this.lockMode = lockMode;
        this.option = option;
        this.filterPredicate = filterPredicate;
    }

    toString() {
        const opt = this.option ? ` ${this.option}` : '';
        return `LogicalLockRows [FOR ${this.lockMode}${opt}]`;
    }
}

export class LogicalInsert extends LogicalNode {
    constructor(table, values) {
        super('LogicalInsert', []);
        this.table = table;
        this.values = values;
    }
}

export class LogicalUpdate extends LogicalNode {
    constructor(input, table, updates, returning, schema = 'public', filterPredicate = null) {
        super('LogicalUpdate', [input]);
        this.table = table;
        this.updates = updates;
        this.returning = returning;
        this.schema = schema ?? 'public';
        this.filterPredicate = filterPredicate;
    }

    toString() {
        return `LogicalUpdate [${this.table}]`;
    }
}

export class LogicalDelete extends LogicalNode {
    constructor(input, table, returning, schema = 'public', filterPredicate = null) {
        super('LogicalDelete', [input]);
        this.table = table;
        this.returning = returning;
        this.schema = schema ?? 'public';
        this.filterPredicate = filterPredicate;
    }

    toString() {
        return `LogicalDelete [${this.table}]`;
    }
}

export class LogicalSetOperation extends LogicalNode {
    constructor(left, right, operator, all, selectList) {
        super('LogicalSetOperation', [left, right]);
        this.operator = operator;
        this.all = all;
        this.selectList = selectList;
    }

    toString() {
        return `LogicalSetOperation [${this.operator}${this.all ? ' ALL' : ''}]`;
    }
}
