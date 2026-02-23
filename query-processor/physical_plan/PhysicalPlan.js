
import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { fromStorageRow, compareValues } from '../../execution-engine/ValueUtils.js';

/**
 * Base class for all physical plan nodes.
 */
export class PhysicalNode {
    constructor(type, children = []) {
        this.type = type;
        this.children = children;
    }

    /**
     * Pretty prints the plan tree.
     */
    explain(indent = '') {
        let result = `${indent}${this.toString()}\n`;
        for (const child of this.children) {
            result += child.explain(indent + '  ');
        }
        return result;
    }

    toString() {
        return `${this.type}`;
    }

    // eslint-disable-next-line require-yield -- Abstract base: subclasses override with real yields
    async *execute(_ctx) {
        throw new Error(`${this.type} does not implement execute()`);
    }
}

export class PhysicalSeqScan extends PhysicalNode {
    constructor(tableName, alias, tableDescriptor) {
        super('PhysicalSeqScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
    }

    toString() {
        const display = this.alias && this.alias !== this.tableName
            ? `${this.tableName} AS ${this.alias}`
            : this.tableName;
        return `SeqScan [${display}]`;
    }

    async *execute(ctx) {
        let maxYields = null;
        if (this.limitExpr || this.offsetExpr) {
            let offsetVal = 0;
            if (this.offsetExpr) {
                offsetVal = evaluateExpression(ctx.tables, this.offsetExpr, {}, [], [], ctx.fromClause);
                if (offsetVal === null) offsetVal = 0;
            }
            let limitVal = null;
            if (this.limitExpr) {
                limitVal = evaluateExpression(ctx.tables, this.limitExpr, {}, [], [], ctx.fromClause);
            }
            if (limitVal !== null) {
                maxYields = offsetVal + limitVal;
            }
        }

        let yielded = 0;
        for await (const entry of ctx.lsm.scan(`row:${this.tableName}:`, `row:${this.tableName}:~`)) {
            if (maxYields !== null && yielded >= maxYields) break;

            yield fromStorageRow(entry.value);
            yielded++;
        }
    }
}

export class PhysicalIndexScan extends PhysicalNode {
    constructor(tableName, alias, tableDescriptor, indexDescriptor, scanBounds) {
        super('PhysicalIndexScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
        this.indexDescriptor = indexDescriptor;
        this.scanBounds = scanBounds;
    }

    toString() {
        const display = this.alias && this.alias !== this.tableName
            ? `${this.tableName} AS ${this.alias}`
            : this.tableName;
        const cols = this.indexDescriptor.columns.join(', ');
        return `IndexScan [${display} USE INDEX ${this.indexDescriptor.name} (${cols})]`;
    }

    async *execute(ctx) {
        const secondaryIndex = ctx.indexManager.getIndex(this.indexDescriptor.name);
        const { startValues, endValues, startColumnDefs, endColumnDefs, exactMatch } = this.scanBounds;

        let maxYields = null;
        if (this.limitExpr || this.offsetExpr) {
            let offsetVal = 0;
            if (this.offsetExpr) {
                offsetVal = evaluateExpression(ctx.tables, this.offsetExpr, {}, [], [], ctx.fromClause);
                if (offsetVal === null) offsetVal = 0;
            }
            let limitVal = null;
            if (this.limitExpr) {
                limitVal = evaluateExpression(ctx.tables, this.limitExpr, {}, [], [], ctx.fromClause);
            }
            if (limitVal !== null) {
                maxYields = offsetVal + limitVal;
            }
        }

        // SecondaryIndex.scan() takes a single columnDefs; use whichever side
        // is longer — the empty side defaults to start/end of keyspace in scan().
        const columnDefs = startColumnDefs.length >= endColumnDefs.length
            ? startColumnDefs : endColumnDefs;

        let yielded = 0;
        for await (const entry of secondaryIndex.scan(startValues, endValues, columnDefs, { exactMatch })) {
            if (maxYields !== null && yielded >= maxYields) break;

            const encodedPK = secondaryIndex.extractPKFromKey(entry.key);
            const rowData = await ctx.lsm.get(`row:${this.tableName}:${encodedPK}`);
            if (rowData !== null) {
                yield fromStorageRow(rowData);
                yielded++;
            }
        }
    }
}

export class PhysicalFilter extends PhysicalNode {
    constructor(input, condition) {
        super('PhysicalFilter', [input]);
        this.condition = condition;
    }

    async *execute(ctx) {
        for await (const row of this.children[0].execute(ctx)) {
            const conditionValue = evaluateExpression(
                ctx.tables, this.condition, row, ctx.columns, ctx.selectExpressions, ctx.fromClause
            );
            if (conditionValue) yield row;
        }
    }

    toString() {
        return 'Filter';
    }
}

export class PhysicalProject extends PhysicalNode {
    constructor(input, projections) {
        super('PhysicalProject', [input]);
        this.projections = projections;
    }

    async *execute(ctx) {
        for await (const row of this.children[0].execute(ctx)) {
            const projected = this.projections.map(exp =>
                evaluateExpression(ctx.tables, exp.boundExpression || exp.expression, row, ctx.columns, ctx.selectExpressions, ctx.fromClause)
            );
            yield { _projected: projected, _sourceRow: row };
        }
    }

    toString() {
        return 'Project';
    }
}

export class PhysicalNestedLoopJoin extends PhysicalNode {
    constructor(left, right, condition, joinType) {
        super('PhysicalNestedLoopJoin', [left, right]);
        this.condition = condition;
        this.joinType = joinType;
    }

    toString() {
        return `NestedLoopJoin (${this.joinType || 'INNER'})`;
    }

    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;

        // Materialize right side for nested-loop
        const rightRows = [];
        for await (const r of rightChild.execute(ctx)) {
            rightRows.push(r);
        }

        const matchedRightIndices = new Set();
        const joinNode = ctx.fromClause?.from || ctx.fromClause;

        // Determine keys for combined row construction
        const leftKey = joinNode?.left?.alias || joinNode?.left?.table || joinNode?.left?.tableName ||
            leftChild.alias || leftChild.tableName;
        const rightKey = joinNode?.right?.alias || joinNode?.right?.table || joinNode?.right?.tableName ||
            rightChild.alias || rightChild.tableName;

        for await (const leftRow of leftChild.execute(ctx)) {
            let matchFound = false;

            for (let i = 0; i < rightRows.length; i++) {
                const rightRow = rightRows[i];
                const combinedRow = { [leftKey]: leftRow, [rightKey]: rightRow };

                let conditionResult = false;
                if (this.condition) {
                    if (this.condition.type === 'BoundJoinCondition') {
                        // USING or NATURAL (resolved columns)
                        const leftCols = ctx.leftColumns || [];
                        const rightCols = ctx.rightColumns || [];
                        conditionResult = this.condition.columns.every(colName => {
                            const leftColIndex = leftCols.findIndex(c => c.name.toLowerCase() === colName.toLowerCase());
                            const rightColIndex = rightCols.findIndex(c => c.name.toLowerCase() === colName.toLowerCase());
                            return combinedRow[leftKey][leftColIndex] === combinedRow[rightKey][rightColIndex];
                        });
                    } else {
                        conditionResult = evaluateExpression(
                            ctx.tables, this.condition, combinedRow, ctx.columns, ctx.selectExpressions, ctx.fromClause
                        );
                    }
                } else {
                    // Cartesian product (CROSS JOIN)
                    conditionResult = true;
                }

                if (conditionResult) {
                    yield combinedRow;
                    matchFound = true;
                    matchedRightIndices.add(i);
                }
            }

            if (!matchFound) {
                if (this.joinType === 'LEFT' || this.joinType === 'FULL') {
                    const nullRightRow = new Array(ctx.rightColumnCount || 0).fill(null);
                    yield { [leftKey]: leftRow, [rightKey]: nullRightRow };
                }
            }
        }

        // RIGHT / FULL: unmatched right rows
        if (this.joinType === 'RIGHT' || this.joinType === 'FULL') {
            for (let i = 0; i < rightRows.length; i++) {
                if (!matchedRightIndices.has(i)) {
                    const nullLeftRow = new Array(ctx.leftColumnCount || 0).fill(null);
                    yield { [leftKey]: nullLeftRow, [rightKey]: rightRows[i] };
                }
            }
        }
    }
}

export class PhysicalHashJoin extends PhysicalNode {
    constructor(left, right, leftCol, rightCol, joinType) {
        super('PhysicalHashJoin', [left, right]);
        this.leftCol = leftCol;
        this.rightCol = rightCol;
        this.joinType = joinType;
    }
}

export class PhysicalSort extends PhysicalNode {
    constructor(input, sortExpressions) {
        super('PhysicalSort', [input]);
        this.sortExpressions = sortExpressions;
    }

    async *execute(ctx) {
        // Buffer all rows from child
        const rows = [];
        for await (const row of this.children[0].execute(ctx)) {
            rows.push(row);
        }

        rows.sort((a, b) => {
            // Unwrap projected rows back to source for ORDER BY evaluation
            const rowA = a._sourceRow || a;
            const rowB = b._sourceRow || b;
            for (const order of this.sortExpressions) {
                const valA = evaluateExpression(ctx.tables, order.expression, rowA, ctx.columns, ctx.selectExpressions, ctx.fromClause, true);
                const valB = evaluateExpression(ctx.tables, order.expression, rowB, ctx.columns, ctx.selectExpressions, ctx.fromClause, true);
                const cmp = compareValues(valA, valB);
                if (cmp !== 0) return (order.order === 'DESC' || order.direction === 'DESC') ? -cmp : cmp;
            }
            return 0;
        });

        for (const row of rows) {
            yield row;
        }
    }

    toString() {
        return 'Sort';
    }
}

export class PhysicalLimit extends PhysicalNode {
    constructor(input, limit, offset) {
        super('PhysicalLimit', [input]);
        this.limit = limit;
        this.offset = offset;
    }

    async *execute(ctx) {
        let offsetVal = 0;
        if (this.offset) {
            offsetVal = evaluateExpression(ctx.tables, this.offset, {}, [], [], ctx.fromClause);
            if (offsetVal === null) offsetVal = 0;
        }

        let limitVal = null;
        if (this.limit) {
            limitVal = evaluateExpression(ctx.tables, this.limit, {}, [], [], ctx.fromClause);
        }

        let index = 0;
        let yielded = 0;
        for await (const row of this.children[0].execute(ctx)) {
            if (index < offsetVal) {
                index++;
                continue;
            }
            if (limitVal !== null && yielded >= limitVal) break;
            yield row;
            yielded++;
            index++;
        }
    }

    toString() {
        return 'Limit';
    }
}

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
                    evaluateExpression(ctx.tables, expr, row, ctx.columns, ctx.selectExpressions, ctx.fromClause)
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
                    ctx.tables, this.havingExpr, group, ctx.columns, ctx.selectExpressions, ctx.fromClause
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
