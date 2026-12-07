
import {
    LogicalProject,
    LogicalFilter,
    LogicalScan,
    LogicalVirtualScan,
    LogicalDerivedScan,
    LogicalTableFunctionScan,
    LogicalJoin,
    LogicalHashSemiJoin,
    LogicalHashAntiJoin,
    LogicalLimit,
    LogicalSort,
    LogicalDistinct,
    LogicalDistinctOn,
    LogicalAggregate,
    LogicalWindow,
    LogicalLockRows,
    LogicalInsert,
    LogicalUpdate,
    LogicalDelete,
    LogicalSetOperation
} from './LogicalPlan.js';
import { combineConjuncts, containsVolatileFunction } from '../optimizer/PredicatePushdown.js';
import { areHashKeyTypesCompatible } from '../binder/TypeSystem.js';
import { collectWindowExpressions, groupWindowStages } from '../../execution-engine/WindowUtils.js';

const EQUALITY_OPS = new Set(['=', 'EQUAL']);
const INEQUALITY_OPS = new Set(['<>', '!=', 'NOT_EQUAL']);

/**
 * Splits top-level AND conjuncts from a bound boolean expression.
 *
 * @param {Object|null} expr
 * @param {Array<Object>} [out=[]]
 * @returns {Array<Object>}
 */
function splitAndConjuncts(expr, out = []) {
    if (!expr) return out;
    if (expr.type === 'BoundBinaryExpression' && expr.operator === 'AND') {
        splitAndConjuncts(expr.left, out);
        splitAndConjuncts(expr.right, out);
    } else {
        out.push(expr);
    }
    return out;
}

/**
 * Inspects a bound expression for inner column refs, `outerLevel === 1` refs,
 * deeper outer refs (`outerLevel >= 2`), nested subqueries, volatile functions, and unknown nodes.
 *
 * @param {Object|null} expr - Bound expression node
 * @param {number} [subqueryDepth=0] - Nesting depth relative to candidate subquery
 * @param {Object} [flags] - Accumulator flags
 * @returns {{ hasInnerCol: boolean, hasOuterLevel1: boolean, hasDeeperOuter: boolean, hasOuterInNestedSubquery: boolean, hasSubquery: boolean, hasVolatile: boolean, unpushable: boolean }}
 */
function analyzeCorrelatedExpr(expr, subqueryDepth = 0, flags = null) {
    const state = flags || {
        hasInnerCol: false,
        hasOuterLevel1: false,
        hasDeeperOuter: false,
        hasOuterInNestedSubquery: false,
        hasSubquery: false,
        hasVolatile: false,
        unpushable: false
    };
    if (!expr || typeof expr !== 'object') return state;

    if (subqueryDepth === 0 && containsVolatileFunction(expr)) {
        state.hasVolatile = true;
    }

    switch (expr.type) {
        case 'BoundLiteral':
        case 'BoundParameter':
        case 'BoundStar':
        case 'BoundDefault':
            return state;
        case 'BoundColumn': {
            const level = expr.outerLevel || 0;
            if (subqueryDepth === 0) {
                if (level === 0) state.hasInnerCol = true;
                else if (level === 1) state.hasOuterLevel1 = true;
                else state.hasDeeperOuter = true;
            } else if (level > subqueryDepth) {
                state.hasOuterInNestedSubquery = true;
                if (level > subqueryDepth + 1) {
                    state.hasDeeperOuter = true;
                }
            }
            return state;
        }
        case 'BoundBinaryExpression':
            analyzeCorrelatedExpr(expr.left, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.right, subqueryDepth, state);
            return state;
        case 'BoundUnaryExpression':
            analyzeCorrelatedExpr(expr.operand || expr.right, subqueryDepth, state);
            return state;
        case 'BoundFunction':
        case 'BoundFunctionCall':
            for (const arg of expr.args || expr.arguments || []) {
                analyzeCorrelatedExpr(arg, subqueryDepth, state);
            }
            return state;
        case 'BoundCastExpression':
            analyzeCorrelatedExpr(expr.expression, subqueryDepth, state);
            return state;
        case 'BoundAtTimeZoneExpression':
            analyzeCorrelatedExpr(expr.expression, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.timezone, subqueryDepth, state);
            return state;
        case 'BoundCoalesceExpression':
            for (const arg of expr.arguments || []) {
                analyzeCorrelatedExpr(arg, subqueryDepth, state);
            }
            return state;
        case 'BoundNullIfExpression':
            analyzeCorrelatedExpr(expr.left, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.right, subqueryDepth, state);
            return state;
        case 'BoundCaseExpression':
            analyzeCorrelatedExpr(expr.baseExpression, subqueryDepth, state);
            for (const c of expr.cases || []) {
                analyzeCorrelatedExpr(c.condition, subqueryDepth, state);
                analyzeCorrelatedExpr(c.result, subqueryDepth, state);
            }
            analyzeCorrelatedExpr(expr.elseResult, subqueryDepth, state);
            return state;
        case 'BoundBetweenExpression':
            analyzeCorrelatedExpr(expr.left, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.lowerBound, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.upperBound, subqueryDepth, state);
            return state;
        case 'BoundIsNullExpression':
        case 'BoundIsBooleanTestExpression':
            analyzeCorrelatedExpr(expr.left, subqueryDepth, state);
            return state;
        case 'BoundIsDistinctFromExpression':
            analyzeCorrelatedExpr(expr.left, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.right, subqueryDepth, state);
            return state;
        case 'BoundArrayQuantifiedExpression':
            analyzeCorrelatedExpr(expr.left, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.arrayExpr, subqueryDepth, state);
            return state;
        case 'BoundArrayLiteral':
            for (const el of expr.elements || []) {
                analyzeCorrelatedExpr(el, subqueryDepth, state);
            }
            return state;
        case 'BoundSubscriptExpression':
            analyzeCorrelatedExpr(expr.target, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.index, subqueryDepth, state);
            return state;
        case 'BoundLikeExpression':
            analyzeCorrelatedExpr(expr.left || expr.expression, subqueryDepth, state);
            analyzeCorrelatedExpr(expr.right || expr.pattern, subqueryDepth, state);
            return state;
        case 'BoundInListExpression':
            analyzeCorrelatedExpr(expr.left, subqueryDepth, state);
            for (const v of expr.values || []) {
                analyzeCorrelatedExpr(v, subqueryDepth, state);
            }
            return state;
        case 'BoundSubqueryExists':
        case 'BoundScalarSubquery':
            state.hasSubquery = true;
            analyzeSubqueryOuterRefs(expr.subquery, subqueryDepth + 1, state);
            return state;
        case 'BoundSubqueryIn':
        case 'BoundSubqueryAny':
        case 'BoundSubqueryAll':
            state.hasSubquery = true;
            analyzeCorrelatedExpr(expr.left, subqueryDepth, state);
            analyzeSubqueryOuterRefs(expr.subquery, subqueryDepth + 1, state);
            return state;
        default:
            state.unpushable = true;
            return state;
    }
}

/**
 * Walks a bound query AST (`BoundSelect` or `BoundSetOperation`) at `subqueryDepth`
 * to detect any outer-scope column references.
 *
 * @param {Object|null} boundNode - Bound query AST node
 * @param {number} [subqueryDepth=0] - Nesting depth relative to candidate subquery
 * @param {Object|null} [flags=null] - Accumulator flags
 * @returns {Object}
 */
function analyzeSubqueryOuterRefs(boundNode, subqueryDepth = 0, flags = null) {
    const state = flags || {
        hasInnerCol: false,
        hasOuterLevel1: false,
        hasDeeperOuter: false,
        hasOuterInNestedSubquery: false,
        hasSubquery: false,
        hasVolatile: false,
        unpushable: false
    };
    if (!boundNode || typeof boundNode !== 'object') return state;

    if (boundNode.type === 'BoundSetOperation') {
        analyzeSubqueryOuterRefs(boundNode.left, subqueryDepth, state);
        analyzeSubqueryOuterRefs(boundNode.right, subqueryDepth, state);
        analyzeCorrelatedExpr(boundNode.limit, subqueryDepth, state);
        analyzeCorrelatedExpr(boundNode.offset, subqueryDepth, state);
        return state;
    }

    if (boundNode.type !== 'BoundSelect') {
        state.unpushable = true;
        return state;
    }

    const walkFrom = (fromNode) => {
        if (!fromNode) return;
        if (fromNode.type === 'BoundTable') return;
        if (fromNode.type === 'BoundDerivedTable') {
            analyzeSubqueryOuterRefs(fromNode.subquery, subqueryDepth, state);
            return;
        }
        if (fromNode.type === 'BoundTableFunction') {
            for (const a of fromNode.args || []) {
                analyzeCorrelatedExpr(a, subqueryDepth, state);
            }
            return;
        }
        if (fromNode.type === 'BoundJoin') {
            walkFrom(fromNode.left);
            walkFrom(fromNode.right);
            analyzeCorrelatedExpr(fromNode.condition, subqueryDepth, state);
        }
    };

    walkFrom(boundNode.from);
    for (const d of boundNode.distinctOn || []) analyzeCorrelatedExpr(d, subqueryDepth, state);
    for (const se of boundNode.selectList || []) {
        analyzeCorrelatedExpr(se.boundExpression || se.expression, subqueryDepth, state);
    }
    analyzeCorrelatedExpr(boundNode.where, subqueryDepth, state);
    for (const g of boundNode.groupBy || []) analyzeCorrelatedExpr(g, subqueryDepth, state);
    analyzeCorrelatedExpr(boundNode.having, subqueryDepth, state);
    for (const o of boundNode.orderBy || []) analyzeCorrelatedExpr(o.expression, subqueryDepth, state);
    analyzeCorrelatedExpr(boundNode.limit, subqueryDepth, state);
    analyzeCorrelatedExpr(boundNode.offset, subqueryDepth, state);

    return state;
}

/**
 * Checks whether a bound query contains any outer-scope column reference (`outerLevel > 0`).
 *
 * @param {Object|null} boundNode
 * @returns {boolean}
 */
function hasAnyOuterRefs(boundNode) {
    const flags = analyzeSubqueryOuterRefs(boundNode, 0);
    return flags.hasOuterLevel1 || flags.hasDeeperOuter || flags.hasOuterInNestedSubquery;
}

/**
 * Non-mutatingly clones a bound expression tree while lowering `outerLevel === 1`
 * column references to `0` so hoisted semi/anti-join keys and residual predicates
 * evaluate against the outer query tuple.
 *
 * @param {Object|null} expr - Bound expression node
 * @returns {Object|null}
 */
function lowerOuterLevelOneRefs(expr) {
    if (!expr || typeof expr !== 'object') return expr;
    switch (expr.type) {
        case 'BoundColumn': {
            if (expr.outerLevel !== 1) return expr;
            const cloned = { ...expr };
            delete cloned.outerLevel;
            return cloned;
        }
        case 'BoundBinaryExpression': {
            const left = lowerOuterLevelOneRefs(expr.left);
            const right = lowerOuterLevelOneRefs(expr.right);
            return (left === expr.left && right === expr.right) ? expr : { ...expr, left, right };
        }
        case 'BoundUnaryExpression': {
            const key = expr.operand !== undefined ? 'operand' : 'right';
            const inner = lowerOuterLevelOneRefs(expr[key]);
            return inner === expr[key] ? expr : { ...expr, [key]: inner };
        }
        case 'BoundFunction':
        case 'BoundFunctionCall': {
            const key = expr.args !== undefined ? 'args' : 'arguments';
            const rawArgs = expr[key];
            if (!Array.isArray(rawArgs)) return expr;
            let changed = false;
            const nextArgs = rawArgs.map(arg => {
                const cloned = lowerOuterLevelOneRefs(arg);
                if (cloned !== arg) changed = true;
                return cloned;
            });
            return changed ? { ...expr, [key]: nextArgs } : expr;
        }
        case 'BoundCastExpression': {
            const expression = lowerOuterLevelOneRefs(expr.expression);
            return expression === expr.expression ? expr : { ...expr, expression };
        }
        case 'BoundAtTimeZoneExpression': {
            const expression = lowerOuterLevelOneRefs(expr.expression);
            const timezone = lowerOuterLevelOneRefs(expr.timezone);
            return (expression === expr.expression && timezone === expr.timezone)
                ? expr
                : { ...expr, expression, timezone };
        }
        case 'BoundBetweenExpression': {
            const left = lowerOuterLevelOneRefs(expr.left);
            const lowerBound = lowerOuterLevelOneRefs(expr.lowerBound);
            const upperBound = lowerOuterLevelOneRefs(expr.upperBound);
            return (left === expr.left && lowerBound === expr.lowerBound && upperBound === expr.upperBound)
                ? expr
                : { ...expr, left, lowerBound, upperBound };
        }
        case 'BoundIsNullExpression':
        case 'BoundIsBooleanTestExpression': {
            const left = lowerOuterLevelOneRefs(expr.left);
            return left === expr.left ? expr : { ...expr, left };
        }
        case 'BoundIsDistinctFromExpression': {
            const left = lowerOuterLevelOneRefs(expr.left);
            const right = lowerOuterLevelOneRefs(expr.right);
            return (left === expr.left && right === expr.right) ? expr : { ...expr, left, right };
        }
        case 'BoundArrayQuantifiedExpression': {
            const left = lowerOuterLevelOneRefs(expr.left);
            const arrayExpr = lowerOuterLevelOneRefs(expr.arrayExpr);
            return (left === expr.left && arrayExpr === expr.arrayExpr) ? expr : { ...expr, left, arrayExpr };
        }
        case 'BoundArrayLiteral': {
            let changed = false;
            const elements = (expr.elements || []).map(el => {
                const cloned = lowerOuterLevelOneRefs(el);
                if (cloned !== el) changed = true;
                return cloned;
            });
            return changed ? { ...expr, elements } : expr;
        }
        case 'BoundSubscriptExpression': {
            const target = lowerOuterLevelOneRefs(expr.target);
            const index = lowerOuterLevelOneRefs(expr.index);
            return (target === expr.target && index === expr.index) ? expr : { ...expr, target, index };
        }
        case 'BoundCaseExpression': {
            const baseExpression = lowerOuterLevelOneRefs(expr.baseExpression);
            let changed = baseExpression !== expr.baseExpression;
            const cases = (expr.cases || []).map(c => {
                const condition = lowerOuterLevelOneRefs(c.condition);
                const result = lowerOuterLevelOneRefs(c.result);
                if (condition !== c.condition || result !== c.result) {
                    changed = true;
                    return { ...c, condition, result };
                }
                return c;
            });
            const elseResult = lowerOuterLevelOneRefs(expr.elseResult);
            if (elseResult !== expr.elseResult) changed = true;
            return changed ? { ...expr, baseExpression, cases, elseResult } : expr;
        }
        case 'BoundCoalesceExpression': {
            let changed = false;
            const args = (expr.arguments || []).map(a => {
                const cloned = lowerOuterLevelOneRefs(a);
                if (cloned !== a) changed = true;
                return cloned;
            });
            return changed ? { ...expr, arguments: args } : expr;
        }
        case 'BoundNullIfExpression': {
            const left = lowerOuterLevelOneRefs(expr.left);
            const right = lowerOuterLevelOneRefs(expr.right);
            return (left === expr.left && right === expr.right) ? expr : { ...expr, left, right };
        }
        case 'BoundInListExpression': {
            const left = lowerOuterLevelOneRefs(expr.left);
            let changed = left !== expr.left;
            const values = (expr.values || []).map(v => {
                const cloned = lowerOuterLevelOneRefs(v);
                if (cloned !== v) changed = true;
                return cloned;
            });
            return changed ? { ...expr, left, values } : expr;
        }
        default:
            return expr;
    }
}

/**
 * Collects bare and schema-qualified table/alias identifiers from a bound FROM tree
 * to ensure combined residual evaluation never hits table-key collisions.
 *
 * @param {Object|null} fromNode - Bound FROM AST node
 * @param {Set<string>} [out=new Set()]
 * @returns {Set<string>}
 */
function collectBoundFromTableKeys(fromNode, out = new Set()) {
    if (!fromNode) return out;
    if (fromNode.type === 'BoundTable') {
        const aliasOrName = (fromNode.alias || fromNode.table).toLowerCase();
        out.add(aliasOrName);
        const schema = (fromNode.schema || fromNode.tableDescriptor?.schema || 'public').toLowerCase();
        out.add(`${schema}.${aliasOrName}`);
        return out;
    }
    if (fromNode.type === 'BoundDerivedTable' || fromNode.type === 'BoundTableFunction') {
        if (fromNode.alias) {
            out.add(fromNode.alias.toLowerCase());
        }
        return out;
    }
    if (fromNode.type === 'BoundJoin') {
        collectBoundFromTableKeys(fromNode.left, out);
        collectBoundFromTableKeys(fromNode.right, out);
    }
    return out;
}

/**
 * The LogicalPlanner converts a Bound Statement (from the Binder) 
 * into a tree of LogicalNode objects.
 */
export class LogicalPlanner {
    plan(boundNode, ctePlanCache = new Map()) {
        if (!boundNode) return null;

        switch (boundNode.type) {
            case 'BoundSelect':
                return this.planSelect(boundNode, ctePlanCache);
            case 'BoundInsert':
                return new LogicalInsert(boundNode.table, boundNode.values);
            case 'BoundUpdate':
                return this.planUpdate(boundNode, ctePlanCache);
            case 'BoundDelete':
                return this.planDelete(boundNode, ctePlanCache);
            case 'BoundSetOperation':
                return this.planSetOperation(boundNode, ctePlanCache);
            default:
                // Pass-through for nodes that don't need planning yet (DDL, etc.)
                return boundNode;
        }
    }

    planSelect(node, ctePlanCache = new Map()) {
        // 1. Base: FROM clause (Scan or Join)
        let root = this.planFrom(node.from, ctePlanCache);

        // 2. Filter: WHERE clause (rewriting eligible IN/NOT IN/EXISTS/NOT EXISTS conjuncts to semi/anti-joins)
        if (node.where) {
            root = this._applyWhereWithSemiAntiJoins(root, node.where, node.from, ctePlanCache);
        }

        // Row-locking queries follow PostgreSQL plan placement:
        // Scan/Join -> Filter -> Sort -> LockRows -> Limit/Offset -> Project
        // so rows rejected by WHERE are never locked, SKIP LOCKED feeds Limit the next
        // unlocked row, and Project observes rows refreshed by EvalPlanQual.
        if (node.forLock) {
            if (node.orderBy && node.orderBy.length > 0) {
                root = new LogicalSort(root, node.orderBy);
            }

            root = new LogicalLockRows(root, node.forLock.lockMode, node.forLock.option, node.where);

            if (node.limit !== null || node.offset !== null) {
                root = new LogicalLimit(root, node.limit, node.offset);
            }

            if (node.outerModifiers) {
                for (const mod of node.outerModifiers) {
                    if (mod.orderBy && mod.orderBy.length > 0) {
                        root = new LogicalSort(root, mod.orderBy);
                    }
                    if (mod.limit !== null || mod.offset !== null) {
                        root = new LogicalLimit(root, mod.limit, mod.offset);
                    }
                }
            }

            if (node.selectList && node.selectList.length > 0) {
                root = new LogicalProject(root, node.selectList);
            }

            return root;
        }

        // Standard (non-locking) plan: Scan/Join -> Filter -> Aggregate -> Project -> Sort -> Limit

        // 3. Aggregate: GROUP BY / HAVING / implicit aggregates
        if (node.hasAggregates || node.groupBy) {
            root = new LogicalAggregate(root, node.groupBy, node.having, node.hasAggregates);
        }

        // 3b. Window functions: group compatible specs and insert Sort -> LogicalWindow stages
        if (node.hasWindowFunctions) {
            const winRoots = [
                ...(node.selectList || []).map(se => se?.boundExpression ?? se?.expression ?? se),
                ...(node.distinctOn || []),
                ...(node.orderBy || []).map(o => o?.expression ?? o)
            ];
            const windowSpecs = collectWindowExpressions(winRoots);
            const stages = groupWindowStages(windowSpecs, node.orderBy);
            for (const stage of stages) {
                if (stage.sortExpressions.length > 0 && root) {
                    root = new LogicalSort(root, stage.sortExpressions);
                }
                root = new LogicalWindow(root, stage.windowSpecs, stage.partitionBy, stage.maxOrderBy);
            }
        }

        // DISTINCT ON evaluates Sort and streaming Unique before Project so expressions
        // referencing columns absent from the SELECT list work directly and index/PK sort
        // elimination applies cleanly without materializing hidden projection columns.
        if (node.distinctOn && node.distinctOn.length > 0) {
            if (node.orderBy && node.orderBy.length > 0) {
                root = new LogicalSort(root, node.orderBy);
            }

            root = new LogicalDistinctOn(root, node.distinctOn);

            if (node.selectList && node.selectList.length > 0) {
                root = new LogicalProject(root, node.selectList);
            }

            if (node.limit !== null || node.offset !== null) {
                root = new LogicalLimit(root, node.limit, node.offset);
            }

            if (node.outerModifiers) {
                for (const mod of node.outerModifiers) {
                    if (mod.orderBy && mod.orderBy.length > 0) {
                        root = new LogicalSort(root, mod.orderBy);
                    }
                    if (mod.limit !== null || mod.offset !== null) {
                        root = new LogicalLimit(root, mod.limit, mod.offset);
                    }
                }
            }

            return root;
        }

        // 4. Project: SELECT list
        if (node.selectList && node.selectList.length > 0) {
            root = new LogicalProject(root, node.selectList);
        }

        // 4b. Distinct: deduplicate projected rows before ORDER BY / LIMIT
        if (node.distinct) {
            root = new LogicalDistinct(root);
        }

        // 5. Sort & Limit/Offset (including any outer modifiers from parenthesized expressions)
        return this._applySortLimitModifiers(root, node);
    }

    /**
     * Wraps a logical plan node with LogicalSort and LogicalLimit nodes for
     * ORDER BY / LIMIT / OFFSET and any outerModifiers.
     * @param {import('./LogicalPlan.js').LogicalNode} root - Base logical plan node.
     * @param {Object} node - BoundSelect or BoundSetOperation node.
     * @returns {import('./LogicalPlan.js').LogicalNode}
     */
    _applySortLimitModifiers(root, node) {
        if (node.orderBy && node.orderBy.length > 0) {
            root = new LogicalSort(root, node.orderBy);
        }

        if (node.limit !== null || node.offset !== null) {
            root = new LogicalLimit(root, node.limit, node.offset);
        }

        if (node.outerModifiers) {
            for (const mod of node.outerModifiers) {
                if (mod.orderBy && mod.orderBy.length > 0) {
                    root = new LogicalSort(root, mod.orderBy);
                }
                if (mod.limit !== null || mod.offset !== null) {
                    root = new LogicalLimit(root, mod.limit, mod.offset);
                }
            }
        }

        return root;
    }

    planFrom(node, ctePlanCache = new Map()) {
        if (!node) return null;

        if (node.type === 'BoundTable') {
            if (node.tableDescriptor?.isVirtual) {
                return new LogicalVirtualScan(node.table, node.alias, node.tableDescriptor);
            }
            return new LogicalScan(node.table, node.alias, node.tableDescriptor);
        }

        if (node.type === 'BoundDerivedTable') {
            let subqueryPlan;
            // Memoize CTE logical subplans by cteId so chained/repeated CTE references stay O(N)
            if (node.cteId && ctePlanCache.has(node.cteId)) {
                subqueryPlan = ctePlanCache.get(node.cteId);
            } else {
                subqueryPlan = this.plan(node.subquery, ctePlanCache);
                if (node.cteId) {
                    ctePlanCache.set(node.cteId, subqueryPlan);
                }
            }
            return new LogicalDerivedScan(
                subqueryPlan,
                node.alias,
                node.tableDescriptor,
                node.subquery,
                node.cteId || null,
                node.cteName || null,
                node.materialized ?? null
            );
        }

        if (node.type === 'BoundTableFunction') {
            return new LogicalTableFunctionScan(node.functionName, node.args, node.alias, node.tableDescriptor);
        }

        if (node.type === 'BoundJoin') {
            const left = this.planFrom(node.left, ctePlanCache);
            const right = this.planFrom(node.right, ctePlanCache);
            return new LogicalJoin(left, right, node.joinType, node.condition);
        }

        throw new Error(`Unsupported bound FROM node type: ${node.type}`);
    }

    planUpdate(node, ctePlanCache = new Map()) {
        let root = new LogicalScan(node.table, node.alias, node.tableDescriptor);

        if (node.from) {
            root = new LogicalJoin(root, this.planFrom(node.from, ctePlanCache), 'INNER JOIN', null);
        }

        if (node.where) {
            const updateFrom = node.from
                ? {
                    type: 'BoundJoin',
                    left: {
                        type: 'BoundTable',
                        table: node.table,
                        alias: node.alias,
                        schema: node.schema,
                        tableDescriptor: node.tableDescriptor
                    },
                    right: node.from
                }
                : {
                    type: 'BoundTable',
                    table: node.table,
                    alias: node.alias,
                    schema: node.schema,
                    tableDescriptor: node.tableDescriptor
                };
            root = this._applyWhereWithSemiAntiJoins(root, node.where, updateFrom, ctePlanCache);
        }

        return new LogicalUpdate(root, node.table, node.updates, node.returning, node.schema, node.where);
    }

    planDelete(node, ctePlanCache = new Map()) {
        let root = new LogicalScan(node.table, node.alias, node.tableDescriptor);

        if (node.using) {
            root = new LogicalJoin(root, this.planFrom(node.using, ctePlanCache), 'INNER JOIN', null);
        }

        if (node.where) {
            const deleteFrom = node.using
                ? {
                    type: 'BoundJoin',
                    left: {
                        type: 'BoundTable',
                        table: node.table,
                        alias: node.alias,
                        schema: node.schema,
                        tableDescriptor: node.tableDescriptor
                    },
                    right: node.using
                }
                : {
                    type: 'BoundTable',
                    table: node.table,
                    alias: node.alias,
                    schema: node.schema,
                    tableDescriptor: node.tableDescriptor
                };
            root = this._applyWhereWithSemiAntiJoins(root, node.where, deleteFrom, ctePlanCache);
        }

        return new LogicalDelete(root, node.table, node.returning, node.schema, node.where);
    }

    /**
     * Rewrites eligible top-level WHERE conjuncts (`IN`, `NOT IN`, `= ANY`, `<> ALL`,
     * and uncorrelated or safely decorrelated `EXISTS` / `NOT EXISTS`) into
     * `LogicalHashSemiJoin` / `LogicalHashAntiJoin` operators while keeping residual
     * and non-rewritable predicates in `LogicalFilter`.
     *
     * @param {import('./LogicalPlan.js').LogicalNode} root - Base FROM logical subtree
     * @param {Object} whereExpr - Bound WHERE expression
     * @param {Object|null} outerFrom - Bound FROM AST for outer table collision checks
     * @param {Map<string, import('./LogicalPlan.js').LogicalNode>} ctePlanCache - Per-query CTE plan cache
     * @returns {import('./LogicalPlan.js').LogicalNode}
     * @private
     */
    _applyWhereWithSemiAntiJoins(root, whereExpr, outerFrom, ctePlanCache) {
        const conjuncts = splitAndConjuncts(whereExpr);
        const remainingConjuncts = [];
        const semiAntiSpecs = [];

        for (const conj of conjuncts) {
            const spec = this._tryConvertConjunctToSemiAntiJoin(conj, outerFrom, ctePlanCache);
            if (spec) {
                semiAntiSpecs.push(spec);
            } else {
                remainingConjuncts.push(conj);
            }
        }

        if (semiAntiSpecs.length === 0) {
            return new LogicalFilter(root, whereExpr);
        }

        let current = root;
        if (remainingConjuncts.length > 0) {
            current = new LogicalFilter(current, combineConjuncts(remainingConjuncts));
        }

        for (const spec of semiAntiSpecs) {
            if (spec.kind === 'SEMI') {
                current = new LogicalHashSemiJoin(
                    current,
                    spec.subqueryPlan,
                    spec.leftKeys,
                    spec.rightKeys,
                    spec.residualCondition,
                    spec.rightBoundQuery,
                    spec.useProjectedRightKey
                );
            } else {
                current = new LogicalHashAntiJoin(
                    current,
                    spec.subqueryPlan,
                    spec.leftKeys,
                    spec.rightKeys,
                    spec.antiJoinMode,
                    spec.residualCondition,
                    spec.rightBoundQuery,
                    spec.useProjectedRightKey
                );
            }
        }

        return current;
    }

    /**
     * Attempts to convert a single top-level WHERE conjunct into a semi-join or anti-join
     * descriptor. Returns `null` when the predicate must fall back to `LogicalFilter`.
     *
     * @param {Object} conj - Bound boolean conjunct
     * @param {Object|null} outerFrom - Outer bound FROM AST
     * @param {Map<string, import('./LogicalPlan.js').LogicalNode>} ctePlanCache - Per-query CTE plan cache
     * @returns {Object|null}
     * @private
     */
    _tryConvertConjunctToSemiAntiJoin(conj, outerFrom, ctePlanCache) {
        if (!conj || typeof conj !== 'object') return null;

        let mode = null;
        let lhs = null;
        let subquery = null;

        if (conj.type === 'BoundUnaryExpression' && conj.operator === 'NOT') {
            const inner = conj.operand || conj.right;
            if (!inner) return null;
            if (inner.type === 'BoundSubqueryExists') {
                mode = 'ANTI_EXISTS';
                subquery = inner.subquery;
            } else if (inner.type === 'BoundSubqueryIn' && !inner.negated) {
                mode = 'ANTI_IN';
                lhs = inner.left;
                subquery = inner.subquery;
            } else if (inner.type === 'BoundSubqueryAny' && EQUALITY_OPS.has(inner.operator)) {
                mode = 'ANTI_IN';
                lhs = inner.left;
                subquery = inner.subquery;
            } else {
                return null;
            }
        } else if (conj.type === 'BoundSubqueryIn') {
            mode = conj.negated ? 'ANTI_IN' : 'SEMI_IN';
            lhs = conj.left;
            subquery = conj.subquery;
        } else if (conj.type === 'BoundSubqueryAny' && EQUALITY_OPS.has(conj.operator)) {
            mode = 'SEMI_IN';
            lhs = conj.left;
            subquery = conj.subquery;
        } else if (conj.type === 'BoundSubqueryAll' && INEQUALITY_OPS.has(conj.operator)) {
            mode = 'ANTI_IN';
            lhs = conj.left;
            subquery = conj.subquery;
        } else if (conj.type === 'BoundSubqueryExists') {
            mode = 'SEMI_EXISTS';
            subquery = conj.subquery;
        } else {
            return null;
        }

        if (!subquery || subquery.type !== 'BoundSelect' || !subquery.from || subquery.forLock) {
            return null;
        }

        if (mode === 'SEMI_IN' || mode === 'ANTI_IN') {
            if (!lhs || containsVolatileFunction(lhs)) return null;
            if (!Array.isArray(subquery.selectList) || subquery.selectList.length !== 1) return null;
            if (hasAnyOuterRefs(subquery)) return null;

            const rightExpr = subquery.selectList[0].boundExpression || subquery.selectList[0].expression;
            if (!areHashKeyTypesCompatible(lhs.dataType, rightExpr?.dataType)) {
                return null;
            }

            const subqueryPlan = this.planSelect(subquery, ctePlanCache);
            return {
                kind: mode === 'SEMI_IN' ? 'SEMI' : 'ANTI',
                antiJoinMode: 'NOT_IN',
                leftKeys: [lhs],
                rightKeys: [],
                residualCondition: null,
                rightBoundQuery: subquery,
                subqueryPlan,
                useProjectedRightKey: true
            };
        }

        // EXISTS / NOT EXISTS: uncorrelated short-circuit or safely decorrelated equi-join
        if (!hasAnyOuterRefs(subquery)) {
            const subqueryPlan = this.planSelect(subquery, ctePlanCache);
            return {
                kind: mode === 'SEMI_EXISTS' ? 'SEMI' : 'ANTI',
                antiJoinMode: 'NOT_EXISTS',
                leftKeys: [],
                rightKeys: [],
                residualCondition: null,
                rightBoundQuery: subquery,
                subqueryPlan,
                useProjectedRightKey: false
            };
        }

        return this._tryDecorrelateExists(subquery, mode === 'SEMI_EXISTS' ? 'SEMI' : 'ANTI', outerFrom, ctePlanCache);
    }

    /**
     * Safely decorrelates a correlated `EXISTS` / `NOT EXISTS` subquery into a semi/anti-join
     * when outer references appear exclusively in top-level `WHERE` conjuncts, at least one
     * compatible `innerExpr = outerExpr` key can be extracted, and no aggregates, GROUP BY,
     * HAVING, LIMIT/OFFSET, multi-level correlations, or table-key collisions exist.
     *
     * @param {Object} subquery - BoundSelect AST node
     * @param {'SEMI'|'ANTI'} kind - Semi-join or anti-join kind
     * @param {Object|null} outerFrom - Outer bound FROM AST
     * @param {Map<string, import('./LogicalPlan.js').LogicalNode>} ctePlanCache - Per-query CTE plan cache
     * @returns {Object|null}
     * @private
     */
    _tryDecorrelateExists(subquery, kind, outerFrom, ctePlanCache) {
        if (
            !subquery.where ||
            subquery.hasAggregates ||
            (Array.isArray(subquery.groupBy) && subquery.groupBy.length > 0) ||
            subquery.having ||
            (Array.isArray(subquery.distinctOn) && subquery.distinctOn.length > 0) ||
            (subquery.limit !== null && subquery.limit !== undefined) ||
            (subquery.offset !== null && subquery.offset !== undefined) ||
            (Array.isArray(subquery.outerModifiers) && subquery.outerModifiers.length > 0)
        ) {
            return null;
        }

        // Reject outer references anywhere outside WHERE (FROM/JOIN ON, SELECT, ORDER BY).
        const nonWhereQuery = { ...subquery, where: null };
        if (hasAnyOuterRefs(nonWhereQuery)) {
            return null;
        }

        const innerWhereConjuncts = splitAndConjuncts(subquery.where);
        const remainingInnerWhere = [];
        const leftKeys = [];
        const rightKeys = [];
        const correlatedResiduals = [];

        for (const innerConj of innerWhereConjuncts) {
            const flags = analyzeCorrelatedExpr(innerConj, 0);
            if (flags.hasDeeperOuter || flags.hasOuterInNestedSubquery || flags.unpushable) {
                return null;
            }
            if (!flags.hasOuterLevel1) {
                remainingInnerWhere.push(innerConj);
                continue;
            }
            if (flags.hasSubquery || flags.hasVolatile) {
                return null;
            }

            if (innerConj.type === 'BoundBinaryExpression' && EQUALITY_OPS.has(innerConj.operator)) {
                const lhsFlags = analyzeCorrelatedExpr(innerConj.left, 0);
                const rhsFlags = analyzeCorrelatedExpr(innerConj.right, 0);
                const typesOk = areHashKeyTypesCompatible(innerConj.left?.dataType, innerConj.right?.dataType);

                if (typesOk) {
                    const lhsPureOuter = lhsFlags.hasOuterLevel1 && !lhsFlags.hasInnerCol &&
                        !lhsFlags.hasDeeperOuter && !lhsFlags.hasOuterInNestedSubquery &&
                        !lhsFlags.hasSubquery && !lhsFlags.hasVolatile && !lhsFlags.unpushable;
                    const rhsPureInner = !rhsFlags.hasOuterLevel1 && !rhsFlags.hasDeeperOuter &&
                        !rhsFlags.hasOuterInNestedSubquery && !rhsFlags.hasSubquery &&
                        !rhsFlags.hasVolatile && !rhsFlags.unpushable;

                    if (lhsPureOuter && rhsPureInner) {
                        leftKeys.push(lowerOuterLevelOneRefs(innerConj.left));
                        rightKeys.push(innerConj.right);
                        continue;
                    }

                    const rhsPureOuter = rhsFlags.hasOuterLevel1 && !rhsFlags.hasInnerCol &&
                        !rhsFlags.hasDeeperOuter && !rhsFlags.hasOuterInNestedSubquery &&
                        !rhsFlags.hasSubquery && !rhsFlags.hasVolatile && !rhsFlags.unpushable;
                    const lhsPureInner = !lhsFlags.hasOuterLevel1 && !lhsFlags.hasDeeperOuter &&
                        !lhsFlags.hasOuterInNestedSubquery && !lhsFlags.hasSubquery &&
                        !lhsFlags.hasVolatile && !lhsFlags.unpushable;

                    if (rhsPureOuter && lhsPureInner) {
                        leftKeys.push(lowerOuterLevelOneRefs(innerConj.right));
                        rightKeys.push(innerConj.left);
                        continue;
                    }
                }
            }

            correlatedResiduals.push(lowerOuterLevelOneRefs(innerConj));
        }

        if (leftKeys.length === 0) {
            return null;
        }

        if (correlatedResiduals.length > 0) {
            // DISTINCT on the inner query would collapse distinct inner rows before residual checks.
            if (subquery.distinct) {
                return null;
            }
            const outerTableKeys = collectBoundFromTableKeys(outerFrom);
            const innerTableKeys = collectBoundFromTableKeys(subquery.from);
            for (const key of innerTableKeys) {
                if (outerTableKeys.has(key)) {
                    return null;
                }
            }
        }

        const decorrelatedSubquery = {
            ...subquery,
            where: combineConjuncts(remainingInnerWhere)
        };
        const subqueryPlan = this.planSelect(decorrelatedSubquery, ctePlanCache);

        return {
            kind,
            antiJoinMode: 'NOT_EXISTS',
            leftKeys,
            rightKeys,
            residualCondition: combineConjuncts(correlatedResiduals),
            rightBoundQuery: decorrelatedSubquery,
            subqueryPlan,
            useProjectedRightKey: false
        };
    }

    /**
     * Plans a bound set operation by recursively planning both operands and
     * applying any trailing ORDER BY / LIMIT / OFFSET clauses.
     * @param {Object} node - BoundSetOperation node.
     * @param {Map<string, import('./LogicalPlan.js').LogicalNode>} [ctePlanCache] - Per-query CTE plan cache.
     * @returns {import('./LogicalPlan.js').LogicalNode}
     */
    planSetOperation(node, ctePlanCache = new Map()) {
        const left = this.plan(node.left, ctePlanCache);
        const right = this.plan(node.right, ctePlanCache);
        const root = new LogicalSetOperation(left, right, node.operator, node.all, node.selectList);
        return this._applySortLimitModifiers(root, node);
    }
}
