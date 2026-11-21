import evaluateExpression, { evaluateExpressionAsync } from './evaluateExpression.js';
import getExpressionDataType from './getExpressionDataType.js';
import { GucRegistry } from './GucRegistry.js';
import { compareValues, isDecimal, serializeKeyValue, toOutputValue } from './ValueUtils.js';
import ValidationError from './errors/ValidationError.js';
import processFromClause from './processFromClause.js';
import { LogicalPlanner } from '../query-processor/planner/LogicalPlanner.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import { PredicatePushdown } from '../query-processor/optimizer/PredicatePushdown.js';

/**
 * Executes a physical plan tree produced by the planner pipeline and formats
 * the result into the wire-protocol JSON string.
 *
 * SELECT pipeline: BoundSelect → LogicalPlanner → Optimizer → execute() → format
 */
export class PlanExecutor {
    constructor(
        catalog, tables, lsm, indexManager, unifiedWal, commitMutex,
        txManager = null, lockManager = null, ssiManager = null
    ) {
        this.catalog = catalog;
        this.tables = tables;
        this.lsm = lsm;
        this.indexManager = indexManager;
        this.unifiedWal = unifiedWal;
        this.commitMutex = commitMutex;
        this.txManager = txManager;
        this.lockManager = lockManager;
        this.ssiManager = ssiManager;
        this.logicalPlanner = new LogicalPlanner();
        this.optimizer = new Optimizer(catalog);
        this.predicatePushdown = new PredicatePushdown();
    }

    async executeSelect(boundNode, session = null, readTs = Infinity, params = null) {
        // Set operations are handled by a dedicated path
        if (boundNode.type === 'BoundSetOperation') {
            return this.executeSetOperation(boundNode, session, readTs, params);
        }

        const fromClause = boundNode.from;

        // No FROM clause (e.g. SELECT 1, SELECT 1+2)
        if (!fromClause) {
            return this.executeSelectNoFrom(boundNode, session, readTs, params);
        }

        // Build column metadata via processFromClause (reuses existing column resolution)
        const { columns } = await processFromClause(fromClause, this.tables, this.lsm, null, readTs);
        const selectExpressions = boundNode.selectList;

        // Plan and optimize
        const logicalPlan = this.logicalPlanner.plan(boundNode);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = this.optimizer.optimize(optimizedLogicalPlan, params);

        // Build execution context shared by all nodes
        const ctx = {
            catalog: this.catalog,
            lsm: this.lsm,
            tables: this.tables,
            indexManager: this.indexManager,
            txManager: this.txManager,
            lockManager: this.lockManager,
            ssiManager: this.ssiManager,
            gucs: GucRegistry.ensureSession(session),
            readTs,
            columns,
            selectExpressions,
            fromClause: boundNode,
            session,
            params,
            subqueryExecutor: (boundSelect, outerRow, outerColumns) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params),
            derivedExecutor: (boundSubquery) =>
                this._collectSetOperationRows(boundSubquery, session, null, [], readTs, params)
        };

        // For JOINs, set up left/right column counts for NULL padding
        if (fromClause.type === 'BoundJoin') {
            this.setupJoinContext(ctx, fromClause);
        }

        // Consume the iterator
        const resultRows = [];
        for await (const row of physicalPlan.execute(ctx)) {
            resultRows.push(row);
        }

        return this.formatResult(resultRows, selectExpressions, columns, fromClause, session, null, null, params);
    }

    /**
     * Execute a BoundSetOperation (UNION, INTERSECT, EXCEPT) and format results.
     * Each operand is executed independently via recursive calls, then results are
     * combined using the correct set algebra and optional ORDER BY / LIMIT / OFFSET.
     * Column names are taken from the leftmost SELECT per PostgreSQL spec.
     * @param {Object} boundNode - A BoundSetOperation node from the binder.
     * @param {Object|null} [session] - Session context.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @returns {Promise<string>} Wire-protocol JSON result string.
     */
    async executeSetOperation(boundNode, session = null, readTs = Infinity, params = null) {
        const resultRows = await this._collectSetOperationRows(boundNode, session, null, [], readTs, params);
        const leftSelectList = this._getLeftmostSelectList(boundNode);
        return this.formatSetOperationResult(resultRows, leftSelectList);
    }

    /**
     * Recursively collects projected row arrays from a BoundSelect or BoundSetOperation,
     * applying set-operation ORDER BY and LIMIT/OFFSET at each level.
     * @param {Object} node - A BoundSelect or BoundSetOperation node.
     * @param {Object|null} [session] - Session context.
     * @param {Object|null} [outerRow] - Optional outer row for correlated subqueries.
     * @param {Array} [outerColumns] - Optional outer columns for correlated subqueries.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @returns {Promise<Array<Array>>} Array of value arrays.
     */
    async _collectSetOperationRows(node, session = null, outerRow = null, outerColumns = [], readTs = Infinity, params = null) {
        if (node.type === 'BoundSetOperation') {
            const leftRows = await this._collectSetOperationRows(node.left, session, outerRow, outerColumns, readTs, params);
            const rightRows = await this._collectSetOperationRows(node.right, session, outerRow, outerColumns, readTs, params);
            const combined = this._applySetOperation(node.operator, node.all, leftRows, rightRows);
            return this._applySetOperationModifiers(combined, node, session, params);
        }

        // BoundSelect — execute as a standalone query and collect projected values
        return this._executeSelectAsProjectedRows(node, session, outerRow, outerColumns, readTs, params);
    }

    /**
     * Executes a BoundSelect and returns raw projected value arrays.
     * @param {Object} boundSelect - A BoundSelect node.
     * @param {Object|null} [session] - Session context.
     * @param {Object|null} [outerRow] - Optional outer row for correlated subqueries.
     * @param {Array} [outerColumns] - Optional outer columns for correlated subqueries.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @returns {Promise<Array<Array>>} Array of value arrays.
     */
    async _executeSelectAsProjectedRows(boundSelect, session = null, outerRow = null, outerColumns = [], readTs = Infinity, params = null) {
        if (!boundSelect.from) {
            const values = [];
            for (const se of boundSelect.selectList) {
                const expr = se.boundExpression || se.expression;
                // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                const val = await evaluateExpressionAsync(
                    this.tables, expr, outerRow || {}, outerColumns, [], boundSelect,
                    (innerBoundSelect, innerRow, innerColumns) =>
                        this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params),
                    false,
                    session,
                    params
                );
                values.push(val);
            }
            let rows = [values];
            rows = this._applySetOperationLimitOffset(rows, boundSelect.limit, boundSelect.offset, session, params);
            return this._applyModifierList(rows, boundSelect.outerModifiers, session, params);
        }

        const { columns } = await processFromClause(boundSelect.from, this.tables, this.lsm, null, readTs);
        const mergedColumns = outerColumns.length > 0 ? [...columns, ...outerColumns] : columns;
        const selectExpressions = boundSelect.selectList;

        const logicalPlan = this.logicalPlanner.plan(boundSelect);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = this.optimizer.optimize(optimizedLogicalPlan, params);

        const ctx = {
            catalog: this.catalog,
            lsm: this.lsm,
            tables: this.tables,
            indexManager: this.indexManager,
            txManager: this.txManager,
            lockManager: this.lockManager,
            ssiManager: this.ssiManager,
            gucs: GucRegistry.ensureSession(session),
            readTs,
            columns: mergedColumns,
            selectExpressions,
            fromClause: boundSelect,
            outerRow,
            session,
            params,
            subqueryExecutor: (innerBoundSelect, innerRow, innerColumns) =>
                this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params),
            derivedExecutor: (boundSubquery) =>
                this._collectSetOperationRows(boundSubquery, session, null, [], readTs, params)
        };

        if (boundSelect.from?.type === 'BoundJoin') {
            this.setupJoinContext(ctx, boundSelect.from);
        }

        const rows = [];
        for await (const row of physicalPlan.execute(ctx)) {
            if (row._projected) {
                rows.push(row._projected);
            } else {
                const projected = selectExpressions.map(exp =>
                    evaluateExpression(this.tables, exp.boundExpression || exp.expression, row, mergedColumns, selectExpressions, boundSelect, false, session, params)
                );
                rows.push(projected);
            }
        }
        return rows;
    }

    /**
     * Applies ORDER BY, LIMIT/OFFSET, and any outerModifiers to a set operation's projected rows.
     * @param {Array<Array>} rows - Projected value arrays.
     * @param {Object} node - BoundSetOperation node.
     * @param {Object|null} [session] - Session context.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @returns {Array<Array>}
     */
    _applySetOperationModifiers(rows, node, session = null, params = null) {
        let result = this._sortSetOperationRows(rows, node.orderBy);
        result = this._applySetOperationLimitOffset(result, node.limit, node.offset, session, params);
        return this._applyModifierList(result, node.outerModifiers, session, params);
    }

    /**
     * Sequentially applies an array of { orderBy, limit, offset } modifier objects.
     * @param {Array<Array>} rows - Projected value arrays.
     * @param {Array<Object>|undefined} modifiers - Optional list of outer modifiers.
     * @param {Object|null} [session] - Session context.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @returns {Array<Array>}
     */
    _applyModifierList(rows, modifiers, session = null, params = null) {
        if (!modifiers || modifiers.length === 0) {
            return rows;
        }
        let result = rows;
        for (const mod of modifiers) {
            result = this._sortSetOperationRows(result, mod.orderBy);
            result = this._applySetOperationLimitOffset(result, mod.limit, mod.offset, session, params);
        }
        return result;
    }

    /**
     * Sorts projected row arrays according to bound ORDER BY clauses using compareValues.
     * @param {Array<Array>} rows - Projected value arrays.
     * @param {Array<Object>|null} orderBy - Bound orderBy items with columnIndex and direction.
     * @returns {Array<Array>} Sorted row arrays.
     */
    _sortSetOperationRows(rows, orderBy) {
        if (!orderBy || orderBy.length === 0 || rows.length <= 1) {
            return rows;
        }
        return [...rows].sort((a, b) => {
            for (const item of orderBy) {
                const cmp = compareValues(a[item.columnIndex], b[item.columnIndex]);
                if (cmp !== 0) {
                    const isDesc = item.direction === 'DESC' || item.order === 'DESC';
                    return isDesc ? -cmp : cmp;
                }
            }
            return 0;
        });
    }

    /**
     * Applies LIMIT and OFFSET expressions to projected row arrays.
     * @param {Array<Array>} rows - Projected value arrays.
     * @param {Object|null} limitExpr - Bound LIMIT expression or null.
     * @param {Object|null} offsetExpr - Bound OFFSET expression or null.
     * @param {Object|null} [session] - Session context.
     * @returns {Array<Array>} Sliced row arrays.
     */
    _applySetOperationLimitOffset(rows, limitExpr, offsetExpr, session = null, params = null) {
        if (!limitExpr && !offsetExpr) {
            return rows;
        }

        let offsetVal = 0;
        if (offsetExpr) {
            const rawOffset = evaluateExpression(this.tables, offsetExpr, {}, [], [], null, false, session, params);
            if (rawOffset !== null && rawOffset !== undefined) {
                offsetVal = this._coerceLimitOffsetInt(rawOffset, 'OFFSET');
            }
        }

        let limitVal = null;
        if (limitExpr) {
            const rawLimit = evaluateExpression(this.tables, limitExpr, {}, [], [], null, false, session, params);
            if (rawLimit !== null && rawLimit !== undefined) {
                limitVal = this._coerceLimitOffsetInt(rawLimit, 'LIMIT');
            }
        }

        const end = limitVal !== null ? offsetVal + limitVal : undefined;
        return rows.slice(offsetVal, end);
    }

    /**
     * Validates and converts an evaluated LIMIT or OFFSET value to a non-negative integer.
     * @param {*} val - Evaluated numeric value.
     * @param {string} clause - 'LIMIT' or 'OFFSET' for error messages.
     * @returns {number} Non-negative integer.
     */
    _coerceLimitOffsetInt(val, clause) {
        let num;
        if (isDecimal(val)) {
            if (!val.isInteger()) {
                throw new ValidationError(`${clause} must be an integer`);
            }
            num = val.toNumber();
        } else if (typeof val === 'bigint') {
            num = Number(val);
        } else if (typeof val === 'number') {
            if (!Number.isInteger(val)) {
                throw new ValidationError(`${clause} must be an integer`);
            }
            num = val;
        } else {
            throw new ValidationError(`${clause} must be an integer`);
        }

        if (num < 0) {
            throw new ValidationError(`${clause} must not be negative`);
        }
        return num;
    }

    /**
     * Applies a set operation (UNION, INTERSECT, EXCEPT) to two arrays of projected rows.
     * Implements correct multiset semantics for ALL variants.
     * @param {string} operator - 'UNION', 'INTERSECT', or 'EXCEPT'.
     * @param {boolean} all - True for ALL, false for DISTINCT.
     * @param {Array<Array>} leftRows - Projected rows from left operand.
     * @param {Array<Array>} rightRows - Projected rows from right operand.
     * @returns {Array<Array>} Result rows.
     */
    _applySetOperation(operator, all, leftRows, rightRows) {
        const rowKey = (row) => serializeKeyValue(row);

        if (operator === 'UNION') {
            if (all) {
                return [...leftRows, ...rightRows];
            }
            const seen = new Set();
            const result = [];
            for (const row of [...leftRows, ...rightRows]) {
                const key = rowKey(row);
                if (!seen.has(key)) {
                    seen.add(key);
                    result.push(row);
                }
            }
            return result;
        }

        if (operator === 'INTERSECT') {
            const rightCounts = new Map();
            for (const row of rightRows) {
                const key = rowKey(row);
                rightCounts.set(key, (rightCounts.get(key) || 0) + 1);
            }
            if (all) {
                const result = [];
                for (const row of leftRows) {
                    const key = rowKey(row);
                    const count = rightCounts.get(key) || 0;
                    if (count > 0) {
                        rightCounts.set(key, count - 1);
                        result.push(row);
                    }
                }
                return result;
            }
            const emitted = new Set();
            const result = [];
            for (const row of leftRows) {
                const key = rowKey(row);
                if (rightCounts.has(key) && rightCounts.get(key) > 0 && !emitted.has(key)) {
                    emitted.add(key);
                    result.push(row);
                }
            }
            return result;
        }

        if (operator === 'EXCEPT') {
            const rightCounts = new Map();
            for (const row of rightRows) {
                const key = rowKey(row);
                rightCounts.set(key, (rightCounts.get(key) || 0) + 1);
            }
            if (all) {
                const result = [];
                for (const row of leftRows) {
                    const key = rowKey(row);
                    const count = rightCounts.get(key) || 0;
                    if (count > 0) {
                        rightCounts.set(key, count - 1);
                    } else {
                        result.push(row);
                    }
                }
                return result;
            }
            const emitted = new Set();
            const rightKeys = new Set(rightCounts.keys());
            const result = [];
            for (const row of leftRows) {
                const key = rowKey(row);
                if (!rightKeys.has(key) && !emitted.has(key)) {
                    emitted.add(key);
                    result.push(row);
                }
            }
            return result;
        }

        return [];
    }

    /**
     * Recursively finds the leftmost BoundSelect's selectList for column metadata.
     * @param {Object} node - A BoundSelect or BoundSetOperation node.
     * @returns {Array} The selectList from the leftmost SELECT.
     */
    _getLeftmostSelectList(node) {
        if (node.type === 'BoundSelect') return node.selectList;
        if (node.type === 'BoundSetOperation') return this._getLeftmostSelectList(node.left);
        return [];
    }

    /**
     * Formats set operation results into the wire-protocol JSON string.
     * @param {Array} resultRows - Arrays of projected value arrays.
     * @param {Array} selectList - Select list from leftmost operand for column names/types.
     * @returns {string} Wire-protocol JSON string.
     */
    formatSetOperationResult(resultRows, selectList) {
        const formattedRows = resultRows.map(row => {
            return '[' + row.map(value =>
                (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value))
            ).join(', ') + ']';
        }).join(', ');

        const columnNames = selectList.map(exp => {
            if (exp.alias) {
                return typeof exp.alias === 'object' ? exp.alias.value : exp.alias;
            }
            const inner = exp.boundExpression || exp.expression;
            return inner.attribute || inner.name || inner.column || inner.value || 'column';
        });
        const colNamesStr = columnNames.map(name => JSON.stringify(String(name))).join(', ');

        const columnTypes = selectList.map(se => {
            try {
                return getExpressionDataType(se.boundExpression || se.expression, [], null, selectList, this.tables);
            } catch {
                return 'unknown';
            }
        });
        const colTypesStr = columnTypes.map(t => `"${t}"`).join(', ');

        return `{"status":"ok","rows":[${formattedRows}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;
    }

    /**
     * Execute a BoundSelect subquery and return raw projected value arrays.
     * For correlated subqueries, the outer row data and column metadata are
     * merged into the inner execution context so expression evaluation can
     * resolve references to outer-scope tables.
     * @param {Object} boundSelect - A BoundSelect node from the binder.
     * @param {Object} [outerRow] - The current outer row (for correlated subqueries).
     * @param {Array} [outerColumns] - Column descriptors from the outer scope.
     * @param {Object|null} [session=null] - Session context.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp inherited from outer statement.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @returns {Promise<Array<Array>>} Array of value tuples, one per result row.
     */
    async executeSubquery(boundSelect, outerRow = null, outerColumns = [], session = null, readTs = Infinity, params = null) {
        if (boundSelect.type === 'BoundSetOperation') {
            return this._collectSetOperationRows(boundSelect, session, outerRow, outerColumns, readTs, params);
        }

        if (!boundSelect.from) {
            // No FROM clause: use async evaluator to support nested subqueries
            // and correlated outer-scope references (e.g. SELECT (SELECT t1.id) FROM t1)
            const values = [];
            for (const se of boundSelect.selectList) {
                const expr = se.boundExpression || se.expression;
                // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                const val = await evaluateExpressionAsync(
                    this.tables, expr, outerRow || {}, outerColumns, [], boundSelect,
                    (innerBoundSelect, innerRow, innerColumns) =>
                        this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params),
                    false,
                    session,
                    params
                );
                values.push(val);
            }
            return [values];
        }

        const { columns } = await processFromClause(boundSelect.from, this.tables, this.lsm, null, readTs);

        // Merge outer-scope columns so BoundColumn resolution finds outer references
        const mergedColumns = [...columns, ...outerColumns];
        const selectExpressions = boundSelect.selectList;

        const logicalPlan = this.logicalPlanner.plan(boundSelect);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = this.optimizer.optimize(optimizedLogicalPlan, params);

        const ctx = {
            catalog: this.catalog,
            lsm: this.lsm,
            tables: this.tables,
            indexManager: this.indexManager,
            txManager: this.txManager,
            lockManager: this.lockManager,
            ssiManager: this.ssiManager,
            gucs: GucRegistry.ensureSession(session),
            readTs,
            columns: mergedColumns,
            selectExpressions,
            fromClause: boundSelect,
            outerRow,
            session,
            params,
            subqueryExecutor: (innerBoundSelect, innerRow, innerColumns) =>
                this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params),
            derivedExecutor: (boundSubquery) =>
                this._collectSetOperationRows(boundSubquery, session, null, [], readTs, params)
        };

        if (boundSelect.from?.type === 'BoundJoin') {
            this.setupJoinContext(ctx, boundSelect.from);
        }

        const resultRows = [];
        for await (const row of physicalPlan.execute(ctx)) {
            if (row._projected) {
                resultRows.push(row._projected);
            } else {
                // Evaluate the select list against the row
                const projected = selectExpressions.map(exp =>
                    evaluateExpression(this.tables, exp.boundExpression || exp.expression, row, mergedColumns, selectExpressions, boundSelect, false, session, params)
                );
                resultRows.push(projected);
            }
        }

        return resultRows;
    }

    explainStatement(boundNode, params = null) {
        const logicalPlan = this.logicalPlanner.plan(boundNode);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = this.optimizer.optimize(optimizedLogicalPlan, params);
        this.optimizer.annotatePlanCosts(physicalPlan);
        const planText = physicalPlan.explain().trimEnd();
        return this.formatExplainResult(planText);
    }

    async explainAnalyzeStatement(boundNode, session = null, readTs = Infinity, params = null) {
        const fromClause = boundNode.from;

        if (!fromClause) {
            // No FROM: nothing meaningful to analyze, just show the plan
            return this.explainStatement(boundNode, params);
        }

        const { columns } = await processFromClause(fromClause, this.tables, this.lsm, null, readTs);
        const selectExpressions = boundNode.selectList;

        const logicalPlan = this.logicalPlanner.plan(boundNode);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = this.optimizer.optimize(optimizedLogicalPlan, params);

        const ctx = {
            catalog: this.catalog,
            lsm: this.lsm,
            tables: this.tables,
            indexManager: this.indexManager,
            txManager: this.txManager,
            lockManager: this.lockManager,
            ssiManager: this.ssiManager,
            gucs: GucRegistry.ensureSession(session),
            readTs,
            session,
            params,
            columns,
            selectExpressions,
            fromClause: boundNode,
            subqueryExecutor: (boundSelect, outerRow, outerColumns) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params),
            derivedExecutor: (boundSubquery) =>
                this._collectSetOperationRows(boundSubquery, session, null, [], readTs, params)
        };

        if (fromClause.type === 'BoundJoin') {
            this.setupJoinContext(ctx, fromClause);
        }

        // Instrument every node to collect row counts and timing
        const stats = new Map();
        this.instrumentNode(physicalPlan, stats);

        // Drain the iterator to collect actual metrics
        for await (const _ of physicalPlan.execute(ctx)) { // eslint-disable-line no-unused-vars
            // Consuming rows triggers instrumentation in wrapped generators
        }

        const planText = this.buildAnalyzeOutput(physicalPlan, stats).trimEnd();
        return this.formatExplainResult(planText);
    }

    /**
     * Recursively wraps each node's execute() to measure rows and time.
     */
    instrumentNode(node, stats) {
        const nodeId = stats.size;
        stats.set(node, { id: nodeId, rows: 0, timeMs: 0 });

        for (const child of node.children) {
            this.instrumentNode(child, stats);
        }

        const originalExecute = node.execute.bind(node);
        const nodeStat = stats.get(node);

        node.execute = async function* (ctx) {
            let totalTime = 0;
            const iter = originalExecute(ctx);
            while (true) {
                const start = performance.now();
                // eslint-disable-next-line no-await-in-loop
                const { value, done } = await iter.next();
                totalTime += performance.now() - start;
                nodeStat.timeMs = totalTime;
                if (done) break;
                nodeStat.rows++;
                yield value;
            }
        };
    }

    buildAnalyzeOutput(node, stats, indent = '') {
        const stat = stats.get(node);
        const timing = `(actual rows=${stat.rows} time=${stat.timeMs.toFixed(3)}ms)`;
        let result = `${indent}${node.toString()} ${timing}\n`;
        for (const child of node.children) {
            result += this.buildAnalyzeOutput(child, stats, indent + '  ');
        }
        return result;
    }

    formatExplainResult(planText) {
        const lines = planText.split('\n');
        const rows = lines.map(line => `[${JSON.stringify(line)}]`).join(', ');
        return `{"status":"ok","rows":[${rows}],"column_names":["QUERY PLAN"],"column_types":["TEXT"]}\0`;
    }

    setupJoinContext(ctx, fromClause) {
        // Count columns per side for NULL padding in outer joins
        const countColumns = (node) => {
            if (node.type === 'BoundTable' || node.type === 'BoundDerivedTable') {
                return node.tableDescriptor?.columns?.length || 0;
            }
            if (node.type === 'BoundJoin') {
                return countColumns(node.left) + countColumns(node.right);
            }
            return 0;
        };
        ctx.leftColumnCount = countColumns(fromClause.left);
        ctx.rightColumnCount = countColumns(fromClause.right);

        // For USING/NATURAL join conditions that need left/right columns
        const getColumns = (node) => {
            if (node.type === 'BoundTable' || node.type === 'BoundDerivedTable') {
                return node.tableDescriptor?.columns || [];
            }
            return [];
        };
        ctx.leftColumns = getColumns(fromClause.left);
        ctx.rightColumns = getColumns(fromClause.right);
    }

    formatResult(resultRows, selectExpressions, columns, fromClause, session = null, command = null, rowCount = null, params = null) {
        const formattedRows = resultRows.map(row => {
            // Projected rows already have their values in _projected
            if (row._projected) {
                return '[' + row._projected.map(value =>
                    (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value))
                ).join(', ') + ']';
            }
            // Fallback: project here (shouldn't normally happen with proper plan)
            const projectedRow = selectExpressions.map(exp =>
                evaluateExpression(this.tables, exp.boundExpression || exp.expression, row, columns, selectExpressions, { from: fromClause }, false, session, params)
            );
            return '[' + projectedRow.map(value =>
                (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value))
            ).join(', ') + ']';
        }).join(', ');

        const columnNames = selectExpressions.map(exp => {
            if (exp.alias) {
                return typeof exp.alias === 'object' ? exp.alias.value : exp.alias;
            }
            const inner = exp.boundExpression || exp.expression;
            return inner.attribute || inner.name || inner.column || inner.value || 'column';
        });
        const colNamesStr = columnNames.map(name => JSON.stringify(String(name))).join(', ');

        const columnTypes = selectExpressions.map(se => {
            try {
                return getExpressionDataType(se.boundExpression || se.expression, columns, fromClause, selectExpressions, this.tables);
            } catch {
                return 'unknown';
            }
        });
        const colTypesStr = columnTypes.map(t => `"${t}"`).join(', ');

        const tableOids = [];
        const columnAttrNums = [];
        for (const se of selectExpressions) {
            const inner = se.boundExpression || se.expression;
            if (inner && inner.type === 'BoundColumn') {
                const colMeta = columns.find(c =>
                    c.name.toLowerCase() === inner.column.toLowerCase() &&
                    (!inner.table || c.tableAlias === inner.table || c.tableName === inner.table) &&
                    (!inner.schema || c.schemaName === inner.schema)
                );
                if (colMeta && colMeta.tableName) {
                    const schemaName = colMeta.schemaName || 'public';
                    const tableDesc = this.catalog.resolveTable(schemaName, colMeta.tableName);
                    tableOids.push(tableDesc?.oid ?? 0);
                    const attrIdx = tableDesc ? tableDesc.columns.findIndex(tc => tc.name === colMeta.name) : -1;
                    columnAttrNums.push(attrIdx >= 0 ? attrIdx + 1 : 0);
                    continue;
                }
            }
            tableOids.push(0);
            columnAttrNums.push(0);
        }

        const extraFields = [];
        if (command) {
            extraFields.push(`"command":${JSON.stringify(command)}`);
        }
        if (rowCount !== null) {
            extraFields.push(`"rowCount":${rowCount}`);
        }
        const extraStr = extraFields.length > 0 ? `,${extraFields.join(',')}` : '';

        return `{"status":"ok","rows":[${formattedRows}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}],"table_oids":[${tableOids.join(', ')}],"column_attr_nums":[${columnAttrNums.join(', ')}]${extraStr}}\0`;
    }

    async executeSelectNoFrom(boundNode, session = null, readTs = Infinity, params = null) {
        const selectExpressions = boundNode.selectList;
        const values = [];
        for (const se of selectExpressions) {
            const expr = se.boundExpression || se.expression;
            // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
            const val = await evaluateExpressionAsync(
                this.tables, expr, {}, [], [], null,
                (boundSelect, outerRow, outerColumns) =>
                    this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params),
                false,
                session,
                params
            );
            values.push(val);
        }

        const columnNames = selectExpressions.map(exp => {
            const alias = exp.alias;
            if (!alias) return 'column';
            return typeof alias === 'object' ? alias.value : alias;
        });
        const colNamesStr = columnNames.map(name => JSON.stringify(String(name))).join(', ');

        const result = values.map(value =>
            (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value))
        ).join(', ');

        const columnTypes = selectExpressions.map(se => {
            try {
                return getExpressionDataType(se.boundExpression || se.expression, [], null, selectExpressions, this.tables);
            } catch {
                return 'unknown';
            }
        });
        const colTypesStr = columnTypes.map(t => `"${t}"`).join(', ');

        return `{"status":"ok","rows":[[${result}]],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;
    }

    async executeUpdate(boundNode, session, readTs = Infinity, params = null) {
        const fromClause = boundNode.from;
        const schemaName = boundNode.schema ?? 'public';

        const table = boundNode.tableDescriptor || this.tables.get(`${schemaName}.${boundNode.table}`);
        let columns = table.columns.map(c => ({ ...c, schemaName, tableName: boundNode.table, tableAlias: boundNode.alias || boundNode.table }));
        if (fromClause) {
            const fromData = await processFromClause(fromClause, this.tables, this.lsm, null, readTs);
            columns = [...columns, ...fromData.columns];
        }

        const logicalPlan = this.logicalPlanner.plan(boundNode);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = this.optimizer.optimize(optimizedLogicalPlan, params);

        const ctx = {
            catalog: this.catalog,
            lsm: this.lsm,
            tables: this.tables,
            indexManager: this.indexManager,
            unifiedWal: this.unifiedWal,
            commitMutex: this.commitMutex,
            txManager: this.txManager,
            lockManager: this.lockManager,
            ssiManager: this.ssiManager,
            gucs: GucRegistry.ensureSession(session),
            readTs,
            session,
            params,
            columns,
            selectExpressions: [],
            fromClause: null,
            subqueryExecutor: (boundSelect, outerRow, outerColumns) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params),
            derivedExecutor: (boundSubquery) =>
                this._collectSetOperationRows(boundSubquery, session, null, [], readTs, params)
        };

        if (fromClause) {
            ctx.fromClause = {
                type: 'JOIN_CLAUSE',
                left: { type: 'BoundTable', schema: schemaName, table: boundNode.table, alias: boundNode.alias || boundNode.table },
                right: fromClause
            };
        } else {
            ctx.fromClause = { type: 'BoundTable', schema: schemaName, table: boundNode.table, alias: boundNode.alias || boundNode.table };
        }

        const resultRows = [];
        for await (const row of physicalPlan.execute(ctx)) {
            resultRows.push(row);
        }

        const rowCount = resultRows.length;
        if (boundNode.returning) {
            return this.formatResult(resultRows, boundNode.returning, columns, ctx.fromClause, session, `UPDATE ${rowCount}`, rowCount, params);
        }

        return `{"status":"ok","command":"UPDATE ${rowCount}","rowCount":${rowCount}}\0`;
    }

    async executeDelete(boundNode, session, readTs = Infinity, params = null) {
        const usingClause = boundNode.using;
        const schemaName = boundNode.schema ?? 'public';

        const table = boundNode.tableDescriptor || this.tables.get(`${schemaName}.${boundNode.table}`);
        let columns = table.columns.map(c => ({ ...c, schemaName, tableName: boundNode.table, tableAlias: boundNode.alias || boundNode.table }));
        if (usingClause) {
            const usingData = await processFromClause(usingClause, this.tables, this.lsm, null, readTs);
            columns = [...columns, ...usingData.columns];
        }

        const logicalPlan = this.logicalPlanner.plan(boundNode);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = this.optimizer.optimize(optimizedLogicalPlan, params);

        const ctx = {
            catalog: this.catalog,
            lsm: this.lsm,
            tables: this.tables,
            indexManager: this.indexManager,
            unifiedWal: this.unifiedWal,
            commitMutex: this.commitMutex,
            txManager: this.txManager,
            lockManager: this.lockManager,
            ssiManager: this.ssiManager,
            gucs: GucRegistry.ensureSession(session),
            readTs,
            session,
            params,
            columns,
            selectExpressions: [],
            fromClause: null,
            subqueryExecutor: (boundSelect, outerRow, outerColumns) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params),
            derivedExecutor: (boundSubquery) =>
                this._collectSetOperationRows(boundSubquery, session, null, [], readTs, params)
        };

        if (usingClause) {
            ctx.fromClause = {
                type: 'JOIN_CLAUSE',
                left: { type: 'BoundTable', schema: schemaName, table: boundNode.table, alias: boundNode.alias || boundNode.table },
                right: usingClause
            };
        } else {
            ctx.fromClause = { type: 'BoundTable', schema: schemaName, table: boundNode.table, alias: boundNode.alias || boundNode.table };
        }

        const resultRows = [];
        for await (const row of physicalPlan.execute(ctx)) {
            resultRows.push(row);
        }

        const rowCount = resultRows.length;
        if (boundNode.returning) {
            return this.formatResult(resultRows, boundNode.returning, columns, ctx.fromClause, session, `DELETE ${rowCount}`, rowCount, params);
        }

        return `{"status":"ok","command":"DELETE ${rowCount}","rowCount":${rowCount}}\0`;
    }
}
