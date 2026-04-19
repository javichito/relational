
import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { fromStorageRow, compareValues, encodePrimaryKey, toStorageRow, validateAndCastValue } from '../../execution-engine/ValueUtils.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';

/**
 * Base class for all physical plan nodes.
 */
export class PhysicalNode {
    constructor(type, children = []) {
        this.type = type;
        this.children = children;
    }

    /**
     * Pretty prints the plan tree. Includes cost estimates when available.
     */
    explain(indent = '') {
        const costStr = this.estimatedCost != null
            ? ` (cost=${this.estimatedCost.toFixed(2)})`
            : '';
        let result = `${indent}${this.toString()}${costStr}\n`;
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

            const row = fromStorageRow(entry.value);
            row._meta = { key: entry.key };
            yield row;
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
                const row = fromStorageRow(rowData);
                row._meta = { key: `row:${this.tableName}:${encodedPK}` };
                yield row;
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
            // Build a row that includes outer-scope data for correlated subqueries
            const evalRow = this._mergeOuterRow(row, ctx);
            let conditionValue;
            if (ctx.subqueryExecutor) {
                conditionValue = await evaluateExpressionAsync(
                    ctx.tables, this.condition, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor
                );
            } else {
                conditionValue = evaluateExpression(
                    ctx.tables, this.condition, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause
                );
            }
            if (conditionValue) yield row;
        }
    }

    /**
     * Merge outer row data into an inner row so correlated references resolve.
     * @param {Array|Object} row - Inner row (flat array or keyed object).
     * @param {Object} ctx - Execution context with optional outerRow.
     * @returns {Array|Object} Row suitable for expression evaluation.
     */
    _mergeOuterRow(row, ctx) {
        if (!ctx.outerRow) return row;

        // If inner row is a flat array, key it by the inner table alias
        if (Array.isArray(row)) {
            const innerFrom = ctx.fromClause?.from || ctx.fromClause;
            const innerAlias = innerFrom?.alias || innerFrom?.table || innerFrom?.tableName;
            const merged = typeof ctx.outerRow === 'object' && !Array.isArray(ctx.outerRow)
                ? { ...ctx.outerRow } : {};
            if (innerAlias) {
                merged[innerAlias] = row;
            }
            return merged;
        }

        // If inner row is already keyed (join), merge outer keys in
        return { ...ctx.outerRow, ...row };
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
            const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, row, ctx);
            let projected;
            if (ctx.subqueryExecutor) {
                projected = [];
                for (const exp of this.projections) {
                    // eslint-disable-next-line no-await-in-loop -- subquery projections must be sequential
                    const val = await evaluateExpressionAsync(
                        ctx.tables, exp.boundExpression || exp.expression, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor
                    );
                    projected.push(val);
                }
            } else {
                projected = this.projections.map(exp =>
                    evaluateExpression(ctx.tables, exp.boundExpression || exp.expression, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause)
                );
            }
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

        // Pre-resolve positional ORDER BY expressions (e.g., ORDER BY 1)
        const resolvedSortExpressions = this.sortExpressions.map(order => {
            let expr = order.expression;
            if ((expr.type === 'LITERAL' || expr.type === 'BoundLiteral') && typeof expr.value === 'number') {
                const index = expr.value - 1;
                if (index >= 0 && index < ctx.selectExpressions.length) {
                    expr = ctx.selectExpressions[index].boundExpression || ctx.selectExpressions[index].expression;
                } else {
                    throw new ValidationError(`ORDER BY position ${expr.value} is not in select list`);
                }
            }
            return { ...order, expression: expr };
        });

        // Pre-evaluate sort keys asynchronously for all rows to support subqueries and O(N) evaluation
        const evaluatedRows = [];
        for (const row of rows) {
            const sourceRow = row._sourceRow || row;
            const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, sourceRow, ctx);
            const sortKeys = [];
            for (const order of resolvedSortExpressions) {
                const key = await evaluateExpressionAsync(ctx.tables, order.expression, evalRow, ctx.columns, ctx.selectExpressions, ctx.fromClause, ctx.subqueryExecutor);
                sortKeys.push(key);
            }
            evaluatedRows.push({ row, sortKeys });
        }

        evaluatedRows.sort((a, b) => {
            const keysA = a.sortKeys;
            const keysB = b.sortKeys;
            for (let i = 0; i < resolvedSortExpressions.length; i++) {
                const cmp = compareValues(keysA[i], keysB[i]);
                if (cmp !== 0) {
                    const dir = resolvedSortExpressions[i].order === 'DESC' || resolvedSortExpressions[i].direction === 'DESC';
                    return dir ? -cmp : cmp;
                }
            }
            return 0;
        });

        for (const item of evaluatedRows) {
            yield item.row;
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

export class PhysicalUpdate extends PhysicalNode {
    constructor(input, tableName, updates, returning) {
        super('PhysicalUpdate', [input]);
        this.tableName = tableName;
        this.updates = updates;
        this.returning = returning;
    }

    async *execute(ctx) {
        const table = ctx.tables.get(this.tableName);
        const pkColName = table?.primaryKey;
        const pkColIndex = pkColName ? table.columns.findIndex(c => c.name === pkColName) : -1;

        const deletes = [];
        const pendingUpdates = [];

        for await (const rowData of this.children[0].execute(ctx)) {
            const row = rowData[this.tableName] || rowData;
            const key = row._meta.key;

            const newRow = [...row];
            let pkWasUpdated = false;

            for (const update of this.updates) {
                const colIndex = table.columns.findIndex(c => c.name === update.column);
                if (colIndex === -1) {
                    ctx.session && (ctx.session.transaction = null);
                    throw new ValidationError(`Column ${update.column} does not exist in table ${table.name}`);
                }

                let newValue;
                if (update.value.type === 'DEFAULT') {
                    newValue = table.columns[colIndex].default !== undefined ? table.columns[colIndex].default : null;
                } else if (update.value.type === 'NULL') {
                    newValue = null;
                } else {
                    newValue = evaluateExpression(
                        ctx.tables, update.value, rowData, ctx.columns, ctx.selectExpressions, ctx.fromClause
                    );
                }

                if (colIndex === pkColIndex && newRow[colIndex] !== newValue) {
                    pkWasUpdated = true;
                }

                try {
                    newRow[colIndex] = validateAndCastValue(newValue, table.columns[colIndex]);
                } catch (err) {
                    ctx.session && (ctx.session.transaction = null);
                    throw new ValidationError(err.message);
                }
            }

            for (let i = 0; i < table.columns.length; i++) {
                const colDef = table.columns[i];
                if (colDef.notNull && (newRow[i] === null || newRow[i] === undefined)) {
                    ctx.session && (ctx.session.transaction = null);
                    throw new ValidationError(`NULL value not allowed for column ${colDef.name}`);
                }
            }

            const encodedPk = key.split(':').slice(2).join(':');
            let newEncodedPk = encodedPk;
            let newKey = key;

            if (pkWasUpdated && pkColIndex >= 0) {
                const pkValue = newRow[pkColIndex];
                if (pkValue === null || pkValue === undefined) {
                    ctx.session && (ctx.session.transaction = null);
                    throw new ValidationError(`NULL value not allowed for primary key column ${table.primaryKey}`);
                }

                const pkDataType = table.columns[pkColIndex].dataType;
                newEncodedPk = encodePrimaryKey(pkValue, pkDataType);
                newKey = `row:${this.tableName}:${newEncodedPk}`;
            }

            if (ctx.session && ctx.session.transaction) {
                deletes.push({ key: key, newKey: newKey, oldRow: row, newRow: newRow, pkWasUpdated });
            } else {
                pendingUpdates.push({ key, newKey, row, newRow, encodedPk, newEncodedPk, pkWasUpdated, pkColName });
            }

            let yieldedRow;
            if (rowData[this.tableName]) {
                yieldedRow = { ...rowData, [this.tableName]: newRow };
            } else {
                yieldedRow = newRow;
            }
            yield yieldedRow;
        }

        if (pendingUpdates.length > 0) {
            await ctx.commitMutex.runExclusive(async () => {
                const primaryEntries = [];
                const allIndexEntries = new Map();
                const usedNewKeys = new Set();

                for (const update of pendingUpdates) {
                    const { key, newKey, row, newRow, encodedPk, newEncodedPk, pkWasUpdated, pkColName } = update;

                    // eslint-disable-next-line no-await-in-loop
                    const uniqueViolation = await ctx.indexManager.checkUniqueConstraints(newRow, table, this.tableName, encodedPk);
                    if (uniqueViolation.violated) {
                        throw new ValidationError(`Duplicate key value violates unique constraint on index ${uniqueViolation.indexName}`);
                    }

                    const indexEntries = ctx.indexManager.buildUpdateEntriesGrouped(row, newRow, encodedPk, newEncodedPk, table, this.tableName);
                    for (const [indexName, entries] of indexEntries) {
                        if (!allIndexEntries.has(indexName)) allIndexEntries.set(indexName, []);
                        allIndexEntries.get(indexName).push(...entries);
                    }

                    if (pkWasUpdated && newKey !== key) {
                        if (usedNewKeys.has(newKey)) throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                        // eslint-disable-next-line no-await-in-loop
                        const existing = await ctx.lsm.get(newKey);
                        if (existing !== null) throw new ValidationError(`Duplicate key value violates unique constraint on ${pkColName}`);
                        usedNewKeys.add(newKey);
                        primaryEntries.push({ type: 'del', key: key });
                        primaryEntries.push({ type: 'put', key: newKey, value: toStorageRow(newRow) });
                    } else {
                        primaryEntries.push({ type: 'put', key: key, value: toStorageRow(newRow) });
                    }
                }

                const lsmBatches = new Map();
                lsmBatches.set('primary', primaryEntries);
                for (const [indexName, entries] of allIndexEntries) {
                    lsmBatches.set(indexName, entries);
                }
                await ctx.unifiedWal.multiLSMBatch(lsmBatches);
            });
        }

        if (ctx.session && ctx.session.transaction && deletes.length > 0) {
            ctx.session.transaction.writes.push({
                type: 'UPDATE',
                tableName: this.tableName,
                updates: deletes
            });
        }
    }

    toString() {
        return `Update [${this.tableName}]`;
    }
}

export class PhysicalDelete extends PhysicalNode {
    constructor(input, tableName, returning) {
        super('PhysicalDelete', [input]);
        this.tableName = tableName;
        this.returning = returning;
    }

    async *execute(ctx) {
        const table = ctx.tables.get(this.tableName);

        const deletes = [];
        const pendingDeletes = [];

        for await (const rowData of this.children[0].execute(ctx)) {
            const row = rowData[this.tableName] || rowData;
            const key = row._meta.key;
            const encodedPk = key.split(':').slice(2).join(':');

            if (ctx.session && ctx.session.transaction) {
                deletes.push({ key: key, oldRow: row });
            } else {
                pendingDeletes.push({ key, row, encodedPk });
            }

            yield rowData; // Yield original row for RETURNING
        }

        if (pendingDeletes.length > 0) {
            await ctx.commitMutex.runExclusive(async () => {
                const primaryEntries = [];
                const allIndexEntries = new Map();

                for (const del of pendingDeletes) {
                    const { key, row, encodedPk } = del;

                    const indexEntries = ctx.indexManager.buildDeleteEntriesGrouped(row, encodedPk, table, this.tableName);
                    for (const [indexName, entries] of indexEntries) {
                        if (!allIndexEntries.has(indexName)) allIndexEntries.set(indexName, []);
                        allIndexEntries.get(indexName).push(...entries);
                    }

                    primaryEntries.push({ type: 'del', key: key });
                }

                const lsmBatches = new Map();
                lsmBatches.set('primary', primaryEntries);
                for (const [indexName, entries] of allIndexEntries) {
                    lsmBatches.set(indexName, entries);
                }
                await ctx.unifiedWal.multiLSMBatch(lsmBatches);
            });
            ctx.catalog.updateStats(this.tableName, -pendingDeletes.length);
        }


        if (ctx.session && ctx.session.transaction && deletes.length > 0) {
            ctx.session.transaction.writes.push({
                type: 'DELETE',
                tableName: this.tableName,
                deletes: deletes
            });
        }
    }

    toString() {
        return `Delete [${this.tableName}]`;
    }
}

/**
 * Implements UNION, INTERSECT, and EXCEPT set operations with ALL/DISTINCT semantics.
 * Both children must be fully projected (yielding { _projected: [...] } rows).
 */
export class PhysicalSetOperation extends PhysicalNode {
    constructor(left, right, operator, all, selectList) {
        super('PhysicalSetOperation', [left, right]);
        this.operator = operator;
        this.all = all;
        this.selectList = selectList;
    }

    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;

        if (this.operator === 'UNION') {
            yield* this._executeUnion(leftChild, rightChild, ctx);
        } else if (this.operator === 'INTERSECT') {
            yield* this._executeIntersect(leftChild, rightChild, ctx);
        } else if (this.operator === 'EXCEPT') {
            yield* this._executeExcept(leftChild, rightChild, ctx);
        }
    }

    async *_executeUnion(left, right, ctx) {
        if (this.all) {
            for await (const row of left.execute(ctx)) {
                yield row;
            }
            for await (const row of right.execute(ctx)) {
                yield row;
            }
        } else {
            const seen = new Set();
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                if (!seen.has(key)) {
                    seen.add(key);
                    yield row;
                }
            }
            for await (const row of right.execute(ctx)) {
                const key = this._rowKey(row);
                if (!seen.has(key)) {
                    seen.add(key);
                    yield row;
                }
            }
        }
    }

    async *_executeIntersect(left, right, ctx) {
        // Build frequency map from right side
        const rightCounts = new Map();
        for await (const row of right.execute(ctx)) {
            const key = this._rowKey(row);
            rightCounts.set(key, (rightCounts.get(key) || 0) + 1);
        }

        if (this.all) {
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                const count = rightCounts.get(key) || 0;
                if (count > 0) {
                    rightCounts.set(key, count - 1);
                    yield row;
                }
            }
        } else {
            const emitted = new Set();
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                if (rightCounts.has(key) && rightCounts.get(key) > 0 && !emitted.has(key)) {
                    emitted.add(key);
                    yield row;
                }
            }
        }
    }

    async *_executeExcept(left, right, ctx) {
        // Build frequency map from right side
        const rightCounts = new Map();
        for await (const row of right.execute(ctx)) {
            const key = this._rowKey(row);
            rightCounts.set(key, (rightCounts.get(key) || 0) + 1);
        }

        if (this.all) {
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                const count = rightCounts.get(key) || 0;
                if (count > 0) {
                    rightCounts.set(key, count - 1);
                } else {
                    yield row;
                }
            }
        } else {
            const emitted = new Set();
            const rightKeys = new Set(rightCounts.keys());
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                if (!rightKeys.has(key) && !emitted.has(key)) {
                    emitted.add(key);
                    yield row;
                }
            }
        }
    }

    /**
     * Serializes a row's projected values for identity comparison.
     * JSON.stringify treats null identity correctly for set operations.
     * @param {Object} row - A row with _projected array.
     * @returns {string} Serialized row key.
     */
    _rowKey(row) {
        return JSON.stringify(row._projected);
    }

    toString() {
        return `SetOperation [${this.operator}${this.all ? ' ALL' : ''}]`;
    }
}
