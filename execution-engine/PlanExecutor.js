import evaluateExpression, { evaluateExpressionAsync } from './evaluateExpression.js';
import getExpressionDataType from './getExpressionDataType.js';
import { GucRegistry } from './GucRegistry.js';
import {
    createOverlayFilteredLsm,
    getCachedTransactionalCatalogView,
    getHiddenCommittedTables,
    hasCatalogOverlay
} from './TransactionCatalogOverlay.js';
import { checkCancellation, checkCancellationAndYield } from './QueryCancellation.js';
import { compareValues, isDecimal, serializeKeyValue, toOutputValue } from './ValueUtils.js';
import ValidationError from './errors/ValidationError.js';
import processFromClause from './processFromClause.js';
import { LogicalPlanner } from '../query-processor/planner/LogicalPlanner.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import { PredicatePushdown } from '../query-processor/optimizer/PredicatePushdown.js';
import { PlanCache, analyzeAndKeyBoundNode } from '../query-processor/optimizer/PlanCache.js';
import { PhysicalSetOperation } from '../query-processor/physical-plan/PhysicalSetOperation.js';
import { PhysicalSort } from '../query-processor/physical-plan/PhysicalSort.js';
import { parsePlanCacheMaxSize } from '../utils/config.js';

const VOLATILE_SUBQUERY_FUNCTIONS = new Set([
    'RANDOM', 'NEXTVAL', 'SETVAL', 'CURRVAL',
    'SLEEP', 'PG_SLEEP', 'NOW', 'CURRENT_TIMESTAMP',
    'CURRENT_DATE', 'CURRENT_TIME'
]);

/**
 * Checks recursively whether a bound expression node references any outer-scope column
 * beyond `depth`.
 * @param {Object|null} expr - Bound expression AST node
 * @param {number} depth - Nesting depth relative to candidate query root
 * @param {WeakMap<object, boolean>} memo - Memoization map to avoid exponential walks on CTE DAGs
 * @returns {boolean}
 */
function exprHasOuterColumnRefs(expr, depth, memo) {
    if (!expr || typeof expr !== 'object') return false;
    switch (expr.type) {
        case 'BoundColumn':
            return (expr.outerLevel || 0) > depth;
        case 'BoundLiteral':
        case 'BoundParameter':
        case 'BoundStar':
        case 'BoundDefault':
            return false;
        case 'BoundBinaryExpression':
            return exprHasOuterColumnRefs(expr.left, depth, memo) || exprHasOuterColumnRefs(expr.right, depth, memo);
        case 'BoundUnaryExpression':
            return exprHasOuterColumnRefs(expr.right || expr.operand, depth, memo);
        case 'BoundFunction': {
            const args = expr.args || expr.arguments || [];
            return args.some(arg => exprHasOuterColumnRefs(arg, depth, memo)) ||
                Boolean(expr.filter && exprHasOuterColumnRefs(expr.filter, depth, memo));
        }
        case 'BoundWindowFunction': {
            const args = expr.args || expr.arguments || [];
            return args.some(arg => exprHasOuterColumnRefs(arg, depth, memo)) ||
                Boolean(expr.filter && exprHasOuterColumnRefs(expr.filter, depth, memo)) ||
                (expr.partitionBy || []).some(p => exprHasOuterColumnRefs(p, depth, memo)) ||
                (expr.orderBy || []).some(o => exprHasOuterColumnRefs(o.expression, depth, memo));
        }
        case 'BoundCastExpression':
            return exprHasOuterColumnRefs(expr.expression, depth, memo);
        case 'BoundAtTimeZoneExpression':
            return exprHasOuterColumnRefs(expr.expression, depth, memo) || exprHasOuterColumnRefs(expr.timezone, depth, memo);
        case 'BoundBetweenExpression':
            return exprHasOuterColumnRefs(expr.left, depth, memo) ||
                exprHasOuterColumnRefs(expr.lowerBound, depth, memo) ||
                exprHasOuterColumnRefs(expr.upperBound, depth, memo);
        case 'BoundIsNullExpression':
            return exprHasOuterColumnRefs(expr.left, depth, memo);
        case 'BoundCaseExpression':
            return exprHasOuterColumnRefs(expr.baseExpression, depth, memo) ||
                (expr.cases || []).some(c => exprHasOuterColumnRefs(c.condition, depth, memo) || exprHasOuterColumnRefs(c.result, depth, memo)) ||
                exprHasOuterColumnRefs(expr.elseResult, depth, memo);
        case 'BoundCoalesceExpression':
            return (expr.arguments || []).some(a => exprHasOuterColumnRefs(a, depth, memo));
        case 'BoundNullIfExpression':
            return exprHasOuterColumnRefs(expr.left, depth, memo) || exprHasOuterColumnRefs(expr.right, depth, memo);
        case 'BoundInListExpression':
            return exprHasOuterColumnRefs(expr.left, depth, memo) || (expr.values || []).some(v => exprHasOuterColumnRefs(v, depth, memo));
        case 'BoundSubqueryExists':
        case 'BoundScalarSubquery':
            return hasOuterColumnRefs(expr.subquery, depth + 1, memo);
        case 'BoundSubqueryIn':
        case 'BoundSubqueryAny':
        case 'BoundSubqueryAll':
            return exprHasOuterColumnRefs(expr.left, depth, memo) || hasOuterColumnRefs(expr.subquery, depth + 1, memo);
        default:
            return false;
    }
}

/**
 * Returns true if a bound query (`BoundSelect` or `BoundSetOperation`) references any
 * outer-scope column beyond `depth`.
 * @param {Object|null} boundNode - Bound query AST node
 * @param {number} [depth=0] - Current nesting depth
 * @param {WeakMap<object, boolean>} [memo=new WeakMap()] - Memoization map for shared CTE DAGs
 * @returns {boolean}
 */
function hasOuterColumnRefs(boundNode, depth = 0, memo = new WeakMap()) {
    if (!boundNode || typeof boundNode !== 'object') return false;
    if (depth === 0 && memo.has(boundNode)) {
        return memo.get(boundNode);
    }

    let result = false;
    if (boundNode.type === 'BoundSetOperation') {
        result = hasOuterColumnRefs(boundNode.left, depth, memo) ||
            hasOuterColumnRefs(boundNode.right, depth, memo) ||
            exprHasOuterColumnRefs(boundNode.limit, depth, memo) ||
            exprHasOuterColumnRefs(boundNode.offset, depth, memo);
    } else if (boundNode.type === 'BoundSelect') {
        const checkFrom = (fromNode) => {
            if (!fromNode) return false;
            if (fromNode.type === 'BoundTable') return false;
            if (fromNode.type === 'BoundDerivedTable') return hasOuterColumnRefs(fromNode.subquery, depth, memo);
            if (fromNode.type === 'BoundTableFunction') return (fromNode.args || []).some(a => exprHasOuterColumnRefs(a, depth, memo));
            if (fromNode.type === 'BoundJoin') {
                return checkFrom(fromNode.left) || checkFrom(fromNode.right) || exprHasOuterColumnRefs(fromNode.condition, depth, memo);
            }
            return false;
        };

        result = checkFrom(boundNode.from) ||
            (boundNode.distinctOn || []).some(d => exprHasOuterColumnRefs(d, depth, memo)) ||
            (boundNode.selectList || []).some(se => exprHasOuterColumnRefs(se.boundExpression || se.expression, depth, memo)) ||
            exprHasOuterColumnRefs(boundNode.where, depth, memo) ||
            (boundNode.groupBy || []).some(g => exprHasOuterColumnRefs(g, depth, memo)) ||
            exprHasOuterColumnRefs(boundNode.having, depth, memo) ||
            (boundNode.orderBy || []).some(o => exprHasOuterColumnRefs(o.expression, depth, memo)) ||
            exprHasOuterColumnRefs(boundNode.limit, depth, memo) ||
            exprHasOuterColumnRefs(boundNode.offset, depth, memo);
    }

    if (depth === 0) {
        memo.set(boundNode, result);
    }
    return result;
}

/**
 * Checks recursively whether a bound expression node references no outer scope above
 * `depth` and invokes no volatile or side-effecting SQL functions.
 * @param {Object|null} expr - Bound expression AST node
 * @param {number} depth - Nesting depth relative to candidate subquery root
 * @param {WeakMap<object, boolean>} [memo] - Optional memo map for shared CTE DAGs
 * @returns {boolean}
 */
function isExprCacheable(expr, depth, memo = null) {
    if (!expr || typeof expr !== 'object') return true;
    switch (expr.type) {
        case 'BoundColumn':
            return (expr.outerLevel || 0) <= depth;
        case 'BoundLiteral':
        case 'BoundParameter':
        case 'BoundStar':
        case 'BoundDefault':
            return true;
        case 'BoundBinaryExpression':
            return isExprCacheable(expr.left, depth, memo) && isExprCacheable(expr.right, depth, memo);
        case 'BoundUnaryExpression':
            return isExprCacheable(expr.right, depth, memo);
        case 'BoundFunction': {
            const fnName = (expr.name || expr.functionName || '').toUpperCase();
            if (VOLATILE_SUBQUERY_FUNCTIONS.has(fnName)) return false;
            const args = expr.args || expr.arguments || [];
            return args.every(arg => isExprCacheable(arg, depth, memo)) &&
                (!expr.filter || isExprCacheable(expr.filter, depth, memo));
        }
        case 'BoundWindowFunction': {
            const fnName = (expr.name || expr.functionName || '').toUpperCase();
            if (VOLATILE_SUBQUERY_FUNCTIONS.has(fnName)) return false;
            const args = expr.args || expr.arguments || [];
            return args.every(arg => isExprCacheable(arg, depth, memo)) &&
                (!expr.filter || isExprCacheable(expr.filter, depth, memo)) &&
                (expr.partitionBy || []).every(p => isExprCacheable(p, depth, memo)) &&
                (expr.orderBy || []).every(o => isExprCacheable(o.expression, depth, memo));
        }
        case 'BoundCastExpression':
            return isExprCacheable(expr.expression, depth, memo);
        case 'BoundAtTimeZoneExpression':
            return isExprCacheable(expr.expression, depth, memo) && isExprCacheable(expr.timezone, depth, memo);
        case 'BoundBetweenExpression':
            return isExprCacheable(expr.left, depth, memo) &&
                isExprCacheable(expr.lowerBound, depth, memo) &&
                isExprCacheable(expr.upperBound, depth, memo);
        case 'BoundIsNullExpression':
        case 'BoundIsBooleanTestExpression':
            return isExprCacheable(expr.left, depth, memo);
        case 'BoundIsDistinctFromExpression':
            return isExprCacheable(expr.left, depth, memo) && isExprCacheable(expr.right, depth, memo);
        case 'BoundArrayQuantifiedExpression':
            return isExprCacheable(expr.left, depth, memo) && isExprCacheable(expr.arrayExpr, depth, memo);
        case 'BoundArrayLiteral':
            return (expr.elements || []).every(el => isExprCacheable(el, depth, memo));
        case 'BoundSubscriptExpression':
            return isExprCacheable(expr.target, depth, memo) && isExprCacheable(expr.index, depth, memo);
        case 'BoundCaseExpression':
            return isExprCacheable(expr.baseExpression, depth, memo) &&
                (expr.cases || []).every(c => isExprCacheable(c.condition, depth, memo) && isExprCacheable(c.result, depth, memo)) &&
                isExprCacheable(expr.elseResult, depth, memo);
        case 'BoundCoalesceExpression':
            return (expr.arguments || []).every(a => isExprCacheable(a, depth, memo));
        case 'BoundNullIfExpression':
            return isExprCacheable(expr.left, depth, memo) && isExprCacheable(expr.right, depth, memo);
        case 'BoundInListExpression':
            return isExprCacheable(expr.left, depth, memo) && (expr.values || []).every(v => isExprCacheable(v, depth, memo));
        case 'BoundSubqueryExists':
        case 'BoundScalarSubquery':
            return isSubqueryCacheable(expr.subquery, depth + 1, memo);
        case 'BoundSubqueryIn':
        case 'BoundSubqueryAny':
        case 'BoundSubqueryAll':
            return isExprCacheable(expr.left, depth, memo) && isSubqueryCacheable(expr.subquery, depth + 1, memo);
        default:
            return false;
    }
}

/**
 * Returns true if a bound subquery (`BoundSelect` or `BoundSetOperation`) has no free
 * outer-column references beyond `depth` and contains no volatile functions, so its result
 * can be safely memoized within a single top-level query execution.
 * @param {Object|null} boundNode - Candidate subquery AST node
 * @param {number} [depth=0] - Current nesting depth relative to candidate root
 * @param {WeakMap<object, boolean>|null} [memo=null] - Memoization map for shared CTE DAGs
 * @returns {boolean}
 */
export function isSubqueryCacheable(boundNode, depth = 0, memo = null) {
    if (!boundNode || typeof boundNode !== 'object') return true;
    const activeMemo = memo || new WeakMap();
    if (depth === 0 && activeMemo.has(boundNode)) {
        return activeMemo.get(boundNode);
    }

    let result;
    if (boundNode.type === 'BoundSetOperation') {
        result = isSubqueryCacheable(boundNode.left, depth, activeMemo) &&
            isSubqueryCacheable(boundNode.right, depth, activeMemo) &&
            isExprCacheable(boundNode.limit, depth, activeMemo) &&
            isExprCacheable(boundNode.offset, depth, activeMemo);
    } else if (boundNode.type !== 'BoundSelect') {
        result = false;
    } else {
        const checkFrom = (fromNode) => {
            if (!fromNode) return true;
            if (fromNode.type === 'BoundTable') return true;
            if (fromNode.type === 'BoundDerivedTable') return isSubqueryCacheable(fromNode.subquery, depth, activeMemo);
            if (fromNode.type === 'BoundTableFunction') return (fromNode.args || []).every(a => isExprCacheable(a, depth, activeMemo));
            if (fromNode.type === 'BoundJoin') {
                return checkFrom(fromNode.left) && checkFrom(fromNode.right) && isExprCacheable(fromNode.condition, depth, activeMemo);
            }
            return false;
        };

        result = checkFrom(boundNode.from) &&
            (boundNode.distinctOn || []).every(d => isExprCacheable(d, depth, activeMemo)) &&
            (boundNode.selectList || []).every(se => isExprCacheable(se.boundExpression || se.expression, depth, activeMemo)) &&
            isExprCacheable(boundNode.where, depth, activeMemo) &&
            (boundNode.groupBy || []).every(g => isExprCacheable(g, depth, activeMemo)) &&
            isExprCacheable(boundNode.having, depth, activeMemo) &&
            (boundNode.orderBy || []).every(o => isExprCacheable(o.expression, depth, activeMemo)) &&
            isExprCacheable(boundNode.limit, depth, activeMemo) &&
            isExprCacheable(boundNode.offset, depth, activeMemo);
    }

    if (depth === 0) {
        activeMemo.set(boundNode, result);
    }
    return result;
}

/**
 * Non-mutatingly clones a bound expression tree while substituting `outerLevel === 1`
 * column references with `BoundLiteral` nodes from the current outer row, enabling the
 * optimizer to plan index/PK scans on correlated subquery predicates without touching deeper scopes.
 * @param {Object|null} expr - Bound WHERE expression node
 * @param {(colNode: Object) => *} resolveOuterCol - Evaluates an outer column node against the outer row
 * @returns {Object|null}
 */
export function substituteOuterLevelOneRefs(expr, resolveOuterCol) {
    if (!expr || typeof expr !== 'object') return expr;
    switch (expr.type) {
        case 'BoundColumn': {
            if (expr.outerLevel !== 1) return expr;
            try {
                const rawVal = resolveOuterCol(expr);
                const val = rawVal === undefined ? null : rawVal;
                return {
                    type: 'BoundLiteral',
                    value: val,
                    dataType: val === null ? 'NULL' : expr.dataType
                };
            } catch {
                return expr;
            }
        }
        case 'BoundBinaryExpression': {
            const left = substituteOuterLevelOneRefs(expr.left, resolveOuterCol);
            const right = substituteOuterLevelOneRefs(expr.right, resolveOuterCol);
            return (left === expr.left && right === expr.right) ? expr : { ...expr, left, right };
        }
        case 'BoundUnaryExpression': {
            const right = substituteOuterLevelOneRefs(expr.right, resolveOuterCol);
            return right === expr.right ? expr : { ...expr, right };
        }
        case 'BoundFunction': {
            const rawArgs = expr.args || expr.arguments;
            let changed = false;
            const nextArgs = Array.isArray(rawArgs)
                ? rawArgs.map(arg => {
                    const cloned = substituteOuterLevelOneRefs(arg, resolveOuterCol);
                    if (cloned !== arg) changed = true;
                    return cloned;
                })
                : rawArgs;
            const nextFilter = expr.filter ? substituteOuterLevelOneRefs(expr.filter, resolveOuterCol) : expr.filter;
            if (nextFilter !== expr.filter) changed = true;
            if (!changed) return expr;
            return {
                ...expr,
                ...(expr.args ? { args: nextArgs } : {}),
                ...(expr.arguments ? { arguments: nextArgs } : {}),
                ...(expr.filter !== undefined ? { filter: nextFilter } : {})
            };
        }
        case 'BoundWindowFunction': {
            let changed = false;
            const nextArgs = (expr.args || []).map(arg => {
                const cloned = substituteOuterLevelOneRefs(arg, resolveOuterCol);
                if (cloned !== arg) changed = true;
                return cloned;
            });
            const nextFilter = expr.filter ? substituteOuterLevelOneRefs(expr.filter, resolveOuterCol) : expr.filter;
            if (nextFilter !== expr.filter) changed = true;
            const nextPart = (expr.partitionBy || []).map(p => {
                const cloned = substituteOuterLevelOneRefs(p, resolveOuterCol);
                if (cloned !== p) changed = true;
                return cloned;
            });
            const nextOrder = (expr.orderBy || []).map(o => {
                const cloned = substituteOuterLevelOneRefs(o.expression, resolveOuterCol);
                if (cloned !== o.expression) {
                    changed = true;
                    return { ...o, expression: cloned };
                }
                return o;
            });
            if (!changed) return expr;
            return {
                ...expr,
                args: nextArgs,
                ...(expr.filter !== undefined ? { filter: nextFilter } : {}),
                partitionBy: nextPart,
                orderBy: nextOrder
            };
        }
        case 'BoundCastExpression': {
            const inner = substituteOuterLevelOneRefs(expr.expression, resolveOuterCol);
            return inner === expr.expression ? expr : { ...expr, expression: inner };
        }
        case 'BoundAtTimeZoneExpression': {
            const inner = substituteOuterLevelOneRefs(expr.expression, resolveOuterCol);
            const tz = substituteOuterLevelOneRefs(expr.timezone, resolveOuterCol);
            return (inner === expr.expression && tz === expr.timezone)
                ? expr
                : { ...expr, expression: inner, timezone: tz };
        }
        case 'BoundBetweenExpression': {
            const left = substituteOuterLevelOneRefs(expr.left, resolveOuterCol);
            const lowerBound = substituteOuterLevelOneRefs(expr.lowerBound, resolveOuterCol);
            const upperBound = substituteOuterLevelOneRefs(expr.upperBound, resolveOuterCol);
            return (left === expr.left && lowerBound === expr.lowerBound && upperBound === expr.upperBound)
                ? expr
                : { ...expr, left, lowerBound, upperBound };
        }
        case 'BoundIsNullExpression':
        case 'BoundIsBooleanTestExpression': {
            const left = substituteOuterLevelOneRefs(expr.left, resolveOuterCol);
            return left === expr.left ? expr : { ...expr, left };
        }
        case 'BoundIsDistinctFromExpression': {
            const left = substituteOuterLevelOneRefs(expr.left, resolveOuterCol);
            const right = substituteOuterLevelOneRefs(expr.right, resolveOuterCol);
            return (left === expr.left && right === expr.right) ? expr : { ...expr, left, right };
        }
        case 'BoundArrayQuantifiedExpression': {
            const left = substituteOuterLevelOneRefs(expr.left, resolveOuterCol);
            const arrayExpr = substituteOuterLevelOneRefs(expr.arrayExpr, resolveOuterCol);
            return (left === expr.left && arrayExpr === expr.arrayExpr) ? expr : { ...expr, left, arrayExpr };
        }
        case 'BoundArrayLiteral': {
            let changed = false;
            const elements = (expr.elements || []).map(el => {
                const cloned = substituteOuterLevelOneRefs(el, resolveOuterCol);
                if (cloned !== el) changed = true;
                return cloned;
            });
            return changed ? { ...expr, elements } : expr;
        }
        case 'BoundSubscriptExpression': {
            const target = substituteOuterLevelOneRefs(expr.target, resolveOuterCol);
            const index = substituteOuterLevelOneRefs(expr.index, resolveOuterCol);
            return (target === expr.target && index === expr.index) ? expr : { ...expr, target, index };
        }
        case 'BoundCaseExpression': {
            const baseExpression = substituteOuterLevelOneRefs(expr.baseExpression, resolveOuterCol);
            let changed = baseExpression !== expr.baseExpression;
            const cases = (expr.cases || []).map(c => {
                const condition = substituteOuterLevelOneRefs(c.condition, resolveOuterCol);
                const result = substituteOuterLevelOneRefs(c.result, resolveOuterCol);
                if (condition !== c.condition || result !== c.result) {
                    changed = true;
                    return { ...c, condition, result };
                }
                return c;
            });
            const elseResult = substituteOuterLevelOneRefs(expr.elseResult, resolveOuterCol);
            if (elseResult !== expr.elseResult) changed = true;
            return changed ? { ...expr, baseExpression, cases, elseResult } : expr;
        }
        case 'BoundCoalesceExpression': {
            let changed = false;
            const nextArgs = (expr.arguments || []).map(a => {
                const cloned = substituteOuterLevelOneRefs(a, resolveOuterCol);
                if (cloned !== a) changed = true;
                return cloned;
            });
            return changed ? { ...expr, arguments: nextArgs } : expr;
        }
        case 'BoundNullIfExpression': {
            const left = substituteOuterLevelOneRefs(expr.left, resolveOuterCol);
            const right = substituteOuterLevelOneRefs(expr.right, resolveOuterCol);
            return (left === expr.left && right === expr.right) ? expr : { ...expr, left, right };
        }
        case 'BoundInListExpression': {
            const left = substituteOuterLevelOneRefs(expr.left, resolveOuterCol);
            let changed = left !== expr.left;
            const values = (expr.values || []).map(v => {
                const cloned = substituteOuterLevelOneRefs(v, resolveOuterCol);
                if (cloned !== v) changed = true;
                return cloned;
            });
            return changed ? { ...expr, left, values } : expr;
        }
        case 'BoundSubqueryIn':
        case 'BoundSubqueryAny':
        case 'BoundSubqueryAll': {
            const left = substituteOuterLevelOneRefs(expr.left, resolveOuterCol);
            return left === expr.left ? expr : { ...expr, left };
        }
        default:
            return expr;
    }
}

/**
 * Executes a physical plan tree produced by the planner pipeline and formats
 * the result into the wire-protocol JSON string.
 *
 * SELECT pipeline: BoundSelect → LogicalPlanner → Optimizer → execute() → format
 */
/**
 * Resolves the PostgreSQL-compatible output column name for a SELECT expression.
 * Maps EXISTS subqueries to `'exists'` and function calls to lowercase function names,
 * matching PostgreSQL clients that key associative rows by column name.
 *
 * @param {Object} exp - Bound or AST projection expression.
 * @param {boolean} [hasFromClause=true] - Whether the enclosing query has a FROM clause.
 * @returns {string} Output column name.
 */
export function resolveSelectColumnName(exp, hasFromClause = true) {
    if (exp?.alias) {
        return typeof exp.alias === 'object' ? exp.alias.value : exp.alias;
    }
    const inner = exp?.boundExpression || exp?.expression || exp;
    if (!inner) return 'column';
    if (inner.type === 'BoundSubqueryExists' || inner.type === 'SUBQUERY_EXISTS') {
        return 'exists';
    }
    if ((inner.type === 'BoundFunction' || inner.type === 'FUNCTION_CALL' ||
        inner.type === 'BoundWindowFunction' || inner.type === 'WINDOW_FUNCTION_EXPRESSION') && (inner.name || inner.functionName)) {
        return String(inner.name || inner.functionName).toLowerCase();
    }
    if (!hasFromClause) {
        return 'column';
    }
    return inner.attribute || inner.name || inner.column || inner.value || 'column';
}

export class PlanExecutor {
    constructor(
        catalog, tables, lsm, indexManager, unifiedWal, commitMutex,
        txManager = null, lockManager = null, ssiManager = null, options = {}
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
        this.planCache = new PlanCache({
            maxSize: options?.planCacheMaxSize ?? parsePlanCacheMaxSize(process.env.PLAN_CACHE_MAX_SIZE)
        });
        this._unsubscribeCatalogChanges = this.catalog?.addChangeListener?.((event) => {
            if (event.tableKey) {
                this.planCache.invalidateTable(event.tableKey);
            } else {
                this.planCache.invalidateAll();
            }
        }) || null;
    }

    /**
     * Resolve effective catalog, tables view, LSM proxy, and optimizer for the current session.
     * Merges transaction-local `catalogOverlay` / `viewOverlay` when active while incurring zero
     * overhead for read-only / non-DDL transactions.
     * @param {Object|null} session - Active client session
     * @returns {{ catalog: Object, tables: Object, lsm: Object, optimizer: Optimizer, hasOverlay: boolean }}
     * @private
     */
    _resolveEffectiveContext(session) {
        const tx = session?.transaction || null;
        if (hasCatalogOverlay(tx) || (tx?.viewOverlay && tx.viewOverlay.size > 0)) {
            const cached = getCachedTransactionalCatalogView(this.catalog, tx);
            if (!cached.optimizer) {
                cached.optimizer = new Optimizer(cached.view);
            }
            const hiddenTables = getHiddenCommittedTables(tx.catalogOverlay);
            const effectiveLsm = hiddenTables.size > 0
                ? createOverlayFilteredLsm(this.lsm, hiddenTables)
                : this.lsm;
            return {
                catalog: cached.view,
                tables: cached.tablesView,
                lsm: effectiveLsm,
                optimizer: cached.optimizer,
                hasOverlay: true
            };
        }
        return {
            catalog: this.catalog,
            tables: this.tables,
            lsm: this.lsm,
            optimizer: this.optimizer,
            hasOverlay: false
        };
    }

    /**
     * Retrieve a compiled physical plan from `planCache` when eligible, or compile and
     * store it after LogicalPlanner → PredicatePushdown → Optimizer.
     * Bypasses caching when transaction-local DDL overlays are active or when parameter
     * values include NULL/non-integer numbers that require concrete index-coercion planning.
     *
     * @param {Object} boundNode - Bound SELECT/UPDATE/DELETE AST node
     * @param {{ catalog: Object, optimizer: Optimizer, hasOverlay: boolean }} effectiveContext
     * @param {Array<*>|null} params - Bound query parameter values
     * @returns {import('../query-processor/physical-plan/PhysicalNode.js').PhysicalNode}
     */
    _getOrBuildPhysicalPlan(boundNode, effectiveContext, params) {
        const { catalog: effectiveCatalog, optimizer: effectiveOptimizer, hasOverlay } = effectiveContext;
        if (!this.planCache.enabled || hasOverlay) {
            const logicalPlan = this.logicalPlanner.plan(boundNode);
            const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
            return effectiveOptimizer.optimize(optimizedLogicalPlan, params);
        }

        const { key, tables, hasParams } = analyzeAndKeyBoundNode(boundNode);
        if (hasParams && Array.isArray(params) && params.length > 0) {
            const canUseGenericPlan = params.every(
                v => v !== null && v !== undefined && !(typeof v === 'number' && !Number.isInteger(v))
            );
            if (!canUseGenericPlan) {
                const logicalPlan = this.logicalPlanner.plan(boundNode);
                const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
                return effectiveOptimizer.optimize(optimizedLogicalPlan, params);
            }
        }

        const cached = this.planCache.get(key, effectiveCatalog);
        if (cached) {
            return cached;
        }

        const optimizerParams = hasParams ? null : params;
        const logicalPlan = this.logicalPlanner.plan(boundNode);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = effectiveOptimizer.optimize(optimizedLogicalPlan, optimizerParams);

        this.planCache.set(key, physicalPlan, tables, effectiveCatalog);
        return physicalPlan;
    }

    async executeSelect(boundNode, session = null, readTs = Infinity, params = null, options = null) {
        // Set operations are handled by a dedicated path
        if (boundNode.type === 'BoundSetOperation') {
            return this.executeSetOperation(boundNode, session, readTs, params, options);
        }

        const fromClause = boundNode.from;

        // No FROM clause (e.g. SELECT 1, SELECT 1+2)
        if (!fromClause) {
            return this.executeSelectNoFrom(boundNode, session, readTs, params, options);
        }

        const effectiveContext = this._resolveEffectiveContext(session);
        const {
            catalog: effectiveCatalog,
            tables: effectiveTables,
            lsm: effectiveLsm
        } = effectiveContext;

        // Build column metadata via processFromClause (reuses existing column resolution)
        const { columns } = await processFromClause(fromClause, effectiveTables, effectiveLsm, null, readTs);
        const selectExpressions = boundNode.selectList;

        // Plan and optimize (reusing cached compiled plan when eligible)
        const physicalPlan = this._getOrBuildPhysicalPlan(boundNode, effectiveContext, params);

        // Build execution context shared by all nodes
        const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };
        const ctx = {
            catalog: effectiveCatalog,
            lsm: effectiveLsm,
            tables: effectiveTables,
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
            subqueryExecutor: (boundSelect, outerRow, outerColumns, opt) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params, opt, subqueryCache),
            derivedExecutor: (boundSubquery, cteMeta) =>
                this._executeDerived(boundSubquery, cteMeta, session, null, [], readTs, params, subqueryCache)
        };

        // For JOINs, set up left/right column counts for NULL padding
        if (fromClause.type === 'BoundJoin') {
            this.setupJoinContext(ctx, fromClause);
        }

        if (options?.streamCallbacks) {
            const { onMeta, onRow } = options.streamCallbacks;
            const meta = this.buildSelectColumnMetadata(selectExpressions, columns, fromClause, true);
            let metaSent = false;
            let rowCount = 0;

            checkCancellation(session);
            for await (const row of physicalPlan.execute(ctx)) {
                if ((++rowCount & 0xff) === 0) {
                    await checkCancellationAndYield(session, rowCount);
                }
                const projected = this.projectRowValues(row, selectExpressions, columns, fromClause, session, params, effectiveTables);
                if (!metaSent) {
                    await onMeta(meta);
                    metaSent = true;
                }
                await onRow(projected);
            }
            if (!metaSent) {
                await onMeta(meta);
            }
            return {
                status: 'ok',
                streamed: true,
                rowCount,
                command: `SELECT ${rowCount}`,
                ...meta
            };
        }

        // Consume the iterator
        const resultRows = [];
        let rowCount = 0;
        checkCancellation(session);
        for await (const row of physicalPlan.execute(ctx)) {
            if ((++rowCount & 0xff) === 0) {
                await checkCancellationAndYield(session, rowCount);
            }
            resultRows.push(row);
        }

        return this.formatResult(
            resultRows, selectExpressions, columns, fromClause, session, null, null, params,
            Boolean(options?.returnObject)
        );
    }

    /**
     * Creates an incremental, demand-driven async row cursor for PgWire portal pagination
     * (`Execute` with `maxRows > 0`). Rows are pulled lazily from the physical plan iterator
     * instead of materializing the full result set in memory.
     *
     * @param {Object} boundNode - A `BoundSelect` or `BoundSetOperation` node
     * @param {Object|null} [session=null] - Active session state
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp
     * @param {Array<*>|null} [params=null] - Bound query parameter values
     * @returns {Promise<{ meta: Object, iterator: AsyncGenerator<Array<*>, void, unknown> }>}
     */
    async createSelectCursor(boundNode, session = null, readTs = Infinity, params = null) {
        if (boundNode.type === 'BoundSetOperation') {
            const leftSelectList = this._getLeftmostSelectList(boundNode);
            const meta = this.buildSelectColumnMetadata(leftSelectList, [], null, true, false);
            const self = this;
            async function* streamSetOpRows() {
                const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };
                const resultRows = await self._collectSetOperationRows(
                    boundNode, session, null, [], readTs, params, subqueryCache
                );
                let count = 0;
                for (const row of resultRows) {
                    if ((++count & 0xff) === 0) {
                        checkCancellation(session);
                    }
                    yield row.map(v => (v === null || v === undefined) ? null : toOutputValue(v, session));
                }
            }
            return { meta, iterator: streamSetOpRows() };
        }

        const fromClause = boundNode.from;
        if (!fromClause) {
            const effectiveCtx = this._resolveEffectiveContext(session);
            const meta = this.buildSelectColumnMetadata(boundNode.selectList, [], null, false, false, effectiveCtx);
            const self = this;
            async function* streamNoFromRow() {
                const res = await self.executeSelectNoFrom(boundNode, session, readTs, params, { returnObject: true });
                for (const row of res.rows) {
                    yield row;
                }
            }
            return { meta, iterator: streamNoFromRow() };
        }

        const effectiveContext = this._resolveEffectiveContext(session);
        const {
            catalog: effectiveCatalog,
            tables: effectiveTables,
            lsm: effectiveLsm
        } = effectiveContext;

        const { columns } = await processFromClause(fromClause, effectiveTables, effectiveLsm, null, readTs);
        const selectExpressions = boundNode.selectList;
        const physicalPlan = this._getOrBuildPhysicalPlan(boundNode, effectiveContext, params);

        const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };
        const ctx = {
            catalog: effectiveCatalog,
            lsm: effectiveLsm,
            tables: effectiveTables,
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
            subqueryExecutor: (boundSelect, outerRow, outerColumns, opt) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params, opt, subqueryCache),
            derivedExecutor: (boundSubquery, cteMeta) =>
                this._executeDerived(boundSubquery, cteMeta, session, null, [], readTs, params, subqueryCache)
        };

        if (fromClause.type === 'BoundJoin') {
            this.setupJoinContext(ctx, fromClause);
        }

        const meta = this.buildSelectColumnMetadata(selectExpressions, columns, fromClause, true, true, effectiveContext);
        const self = this;

        async function* streamPlanRows() {
            const planIter = physicalPlan.execute(ctx);
            let count = 0;
            try {
                checkCancellation(session);
                for await (const row of planIter) {
                    if ((++count & 0xff) === 0) {
                        checkCancellation(session);
                    }
                    yield self.projectRowValues(row, selectExpressions, columns, fromClause, session, params, effectiveTables);
                }
            } finally {
                if (typeof planIter.return === 'function') {
                    await planIter.return().catch(() => {});
                }
            }
        }

        return { meta, iterator: streamPlanRows() };
    }

    /**
     * Execute a BoundSetOperation (UNION, INTERSECT, EXCEPT) and format results.
     * Streams operands through `PhysicalSetOperation` (and `PhysicalSort` for ORDER BY)
     * so large set operations spill cleanly under `work_mem` and enforce `temp_file_limit`.
     * Column names are taken from the leftmost SELECT per PostgreSQL spec.
     * @param {Object} boundNode - A BoundSetOperation node from the binder.
     * @param {Object|null} [session] - Session context.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @param {{ returnObject?: boolean, streamCallbacks?: { onMeta: Function, onRow: Function } }|null} [options=null] - Delivery options.
     * @returns {Promise<string|Object>} Wire-protocol JSON result string or structured result object.
     */
    async executeSetOperation(boundNode, session = null, readTs = Infinity, params = null, options = null) {
        const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };
        const leftSelectList = this._getLeftmostSelectList(boundNode);
        if (options?.streamCallbacks) {
            const { onMeta, onRow } = options.streamCallbacks;
            const meta = this.buildSelectColumnMetadata(leftSelectList, [], null, true, false);
            await onMeta(meta);
            let rowCount = 0;
            const streamNode = this._buildSetOperationPlanNode(
                boundNode, session, null, [], readTs, params, subqueryCache
            );
            const setOpCtx = this._buildSetOpContext(session, params);
            checkCancellation(session);
            for await (const row of streamNode.execute(setOpCtx)) {
                if ((++rowCount & 0xff) === 0) {
                    await checkCancellationAndYield(session, rowCount);
                }
                const values = Array.isArray(row?._projected) ? row._projected : row;
                const outRow = values.map(v => (v === null || v === undefined) ? null : toOutputValue(v, session));
                await onRow(outRow);
            }
            return {
                status: 'ok',
                streamed: true,
                rowCount,
                command: `SELECT ${rowCount}`,
                ...meta
            };
        }
        const resultRows = await this._collectSetOperationRows(boundNode, session, null, [], readTs, params, subqueryCache);
        return this.formatSetOperationResult(resultRows, leftSelectList, Boolean(options?.returnObject), session);
    }

    /**
     * Collect raw projected value arrays from a bound SELECT or set-operation query without
     * stringifying internal JS types (`BigInt`, `Decimal`, `Buffer`, `TimestampValue`, etc.).
     * @param {Object} boundQuery - A `BoundSelect` or `BoundSetOperation` node.
     * @param {Object|null} [session=null] - Session context.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @returns {Promise<Array<Array<*>>>} Projected rows using internal runtime types.
     */
    async collectQueryRows(boundQuery, session = null, readTs = Infinity, params = null) {
        return this._collectSetOperationRows(
            boundQuery,
            session,
            null,
            [],
            readTs,
            params,
            { full: new Map(), exists: new Map(), cte: new Map() }
        );
    }

    /**
     * Executes a derived table, view, or CTE query, memoizing CTE results per query execution
     * in `subqueryCache.cte` keyed by `cteId` so reused/chained CTEs execute once rather than exponentially.
     * @param {Object} boundSubquery - BoundSelect or BoundSetOperation node
     * @param {{ cteId?: string, cteName?: string, materialized?: boolean|null }|null} cteMeta - CTE metadata
     * @param {Object|null} session - Client session state
     * @param {Object|null} outerRow - Optional outer row when inside a correlated subquery
     * @param {Array} outerColumns - Optional outer column metadata
     * @param {number} readTs - MVCC snapshot read timestamp
     * @param {Array<*>|null} params - Bound query parameters
     * @param {{ full: Map, exists: Map, cte?: Map }|null} subqueryCache - Per-query memoization cache
     * @returns {Promise<Array<Array>>} Projected value tuples
     */
    async _executeDerived(boundSubquery, cteMeta, session, outerRow, outerColumns, readTs, params, subqueryCache) {
        const isCorrelated = Boolean(outerRow) && hasOuterColumnRefs(boundSubquery);
        const canCacheCte = Boolean(
            cteMeta?.cteId &&
            subqueryCache?.cte &&
            !isCorrelated &&
            (cteMeta.materialized !== false || isSubqueryCacheable(boundSubquery))
        );
        if (canCacheCte && subqueryCache.cte.has(cteMeta.cteId)) {
            return subqueryCache.cte.get(cteMeta.cteId);
        }
        const rows = await this._collectSetOperationRows(
            boundSubquery,
            session,
            isCorrelated ? outerRow : null,
            isCorrelated ? outerColumns : [],
            readTs,
            params,
            subqueryCache
        );
        if (canCacheCte) {
            subqueryCache.cte.set(cteMeta.cteId, rows);
        }
        return rows;
    }

    /**
     * Builds the execution context passed to `PhysicalSetOperation` and `PhysicalSort`
     * for streaming set-operation execution under `work_mem` and `temp_file_limit`.
     * @param {Object|null} session
     * @param {Array<*>|null} params
     * @returns {Object}
     * @private
     */
    _buildSetOpContext(session, params) {
        const effectiveContext = this._resolveEffectiveContext(session);
        return {
            catalog: effectiveContext.catalog,
            lsm: effectiveContext.lsm,
            tables: effectiveContext.tables,
            indexManager: this.indexManager,
            txManager: this.txManager,
            lockManager: this.lockManager,
            ssiManager: this.ssiManager,
            gucs: GucRegistry.ensureSession(session),
            columns: [],
            selectExpressions: [],
            fromClause: null,
            session,
            params
        };
    }

    /**
     * Wraps a streaming physical node with a streaming LIMIT/OFFSET slice.
     * @param {{ execute: (ctx: Object) => AsyncIterable }} childNode
     * @param {Object|null} limitExpr
     * @param {Object|null} offsetExpr
     * @param {Object|null} session
     * @param {Array<*>|null} params
     * @returns {{ execute: (ctx: Object) => AsyncIterable }}
     * @private
     */
    _wrapStreamingLimitOffset(childNode, limitExpr, offsetExpr, session, params) {
        if (!limitExpr && !offsetExpr) {
            return childNode;
        }
        const executor = this;
        return {
            async *execute(ctx) {
                let offsetVal = 0;
                if (offsetExpr) {
                    const rawOffset = evaluateExpression(executor.tables, offsetExpr, {}, [], [], null, false, session, params);
                    if (rawOffset !== null && rawOffset !== undefined) {
                        offsetVal = executor._coerceLimitOffsetInt(rawOffset, 'OFFSET');
                    }
                }
                let limitVal = null;
                if (limitExpr) {
                    const rawLimit = evaluateExpression(executor.tables, limitExpr, {}, [], [], null, false, session, params);
                    if (rawLimit !== null && rawLimit !== undefined) {
                        limitVal = executor._coerceLimitOffsetInt(rawLimit, 'LIMIT');
                    }
                }
                if (limitVal === 0) {
                    return;
                }
                let seen = 0;
                let yielded = 0;
                for await (const row of childNode.execute(ctx)) {
                    if (seen++ < offsetVal) {
                        continue;
                    }
                    yield row;
                    yielded += 1;
                    if (limitVal !== null && yielded >= limitVal) {
                        break;
                    }
                }
            }
        };
    }

    /**
     * Wraps a streaming physical node with ORDER BY (`PhysicalSort`) and LIMIT/OFFSET modifiers.
     * @param {{ execute: (ctx: Object) => AsyncIterable }} node
     * @param {Object} mod
     * @param {Object|null} session
     * @param {Array<*>|null} params
     * @returns {{ execute: (ctx: Object) => AsyncIterable }}
     * @private
     */
    _wrapSingleSetOpModifier(node, mod, session, params) {
        let current = node;
        if (mod.orderBy && mod.orderBy.length > 0) {
            current = new PhysicalSort(current, mod.orderBy);
        }
        if (mod.limit || mod.offset) {
            current = this._wrapStreamingLimitOffset(current, mod.limit, mod.offset, session, params);
        }
        return current;
    }

    /**
     * Builds a streaming physical operator tree (`PhysicalSetOperation` + `PhysicalSort`)
     * for a `BoundSetOperation` or `BoundSelect` node, avoiding full operand array materialization.
     * @param {Object} node - A BoundSelect or BoundSetOperation node.
     * @param {Object|null} [session] - Session context.
     * @param {Object|null} [outerRow] - Optional outer row for correlated subqueries.
     * @param {Array} [outerColumns] - Optional outer columns for correlated subqueries.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @param {{ full: Map, exists: Map }|null} [subqueryCache=null] - Per-query memoization cache.
     * @returns {{ execute: (ctx: Object) => AsyncIterable }}
     * @private
     */
    _buildSetOperationPlanNode(node, session = null, outerRow = null, outerColumns = [], readTs = Infinity, params = null, subqueryCache = null) {
        if (node.type === 'BoundSetOperation') {
            const leftNode = this._buildSetOperationPlanNode(node.left, session, outerRow, outerColumns, readTs, params, subqueryCache);
            const rightNode = this._buildSetOperationPlanNode(node.right, session, outerRow, outerColumns, readTs, params, subqueryCache);
            const leftSelectList = this._getLeftmostSelectList(node);
            let current = new PhysicalSetOperation(leftNode, rightNode, node.operator, node.all, leftSelectList);
            current = this._wrapSingleSetOpModifier(current, node, session, params);
            if (Array.isArray(node.outerModifiers)) {
                for (const mod of node.outerModifiers) {
                    current = this._wrapSingleSetOpModifier(current, mod, session, params);
                }
            }
            return current;
        }

        const executor = this;
        return {
            execute: () => executor._streamSelectAsProjectedRows(node, session, outerRow, outerColumns, readTs, params, subqueryCache)
        };
    }

    /**
     * Streams a BoundSelect as `{ _projected: [...] }` rows without buffering all rows in memory.
     * @param {Object} boundSelect
     * @param {Object|null} [session=null]
     * @param {Object|null} [outerRow=null]
     * @param {Array} [outerColumns=[]]
     * @param {number} [readTs=Infinity]
     * @param {Array<*>|null} [params=null]
     * @param {{ full: Map, exists: Map }|null} [subqueryCache=null]
     * @yields {{ _projected: Array<*> }}
     * @private
     */
    async *_streamSelectAsProjectedRows(boundSelect, session = null, outerRow = null, outerColumns = [], readTs = Infinity, params = null, subqueryCache = null) {
        const effectiveContext = this._resolveEffectiveContext(session);
        const {
            catalog: effectiveCatalog,
            tables: effectiveTables,
            lsm: effectiveLsm,
            optimizer: effectiveOptimizer
        } = effectiveContext;

        if (!boundSelect.from && !boundSelect.hasWindowFunctions) {
            const values = [];
            for (const se of boundSelect.selectList) {
                const expr = se.boundExpression || se.expression;
                // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                const val = await evaluateExpressionAsync(
                    effectiveTables, expr, outerRow || {}, outerColumns, [], boundSelect,
                    (innerBoundSelect, innerRow, innerColumns, innerOptions) =>
                        this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params, innerOptions, subqueryCache),
                    false,
                    session,
                    params
                );
                values.push(val);
            }
            let rows = [values];
            rows = this._applySetOperationLimitOffset(rows, boundSelect.limit, boundSelect.offset, session, params);
            rows = this._applyModifierList(rows, boundSelect.outerModifiers, session, params);
            for (const r of rows) {
                yield { _projected: r };
            }
            return;
        }

        const { columns } = boundSelect.from
            ? await processFromClause(boundSelect.from, effectiveTables, effectiveLsm, null, readTs)
            : { columns: [] };
        const mergedColumns = outerColumns.length > 0 ? [...columns, ...outerColumns] : columns;
        const selectExpressions = boundSelect.selectList;

        let physicalPlan;
        if (!outerRow) {
            physicalPlan = this._getOrBuildPhysicalPlan(boundSelect, effectiveContext, params);
        } else {
            const logicalPlan = this.logicalPlanner.plan(boundSelect);
            const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
            physicalPlan = effectiveOptimizer.optimize(optimizedLogicalPlan, params);
        }

        const ctx = {
            catalog: effectiveCatalog,
            lsm: effectiveLsm,
            tables: effectiveTables,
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
            subqueryExecutor: (innerBoundSelect, innerRow, innerColumns, innerOptions) =>
                this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params, innerOptions, subqueryCache),
            derivedExecutor: (boundSubquery, cteMeta) =>
                this._executeDerived(boundSubquery, cteMeta, session, outerRow, outerColumns, readTs, params, subqueryCache)
        };

        if (boundSelect.from?.type === 'BoundJoin') {
            this.setupJoinContext(ctx, boundSelect.from);
        }

        let rowCount = 0;
        checkCancellation(session);
        for await (const row of physicalPlan.execute(ctx)) {
            if ((++rowCount & 0xff) === 0) {
                await checkCancellationAndYield(session, rowCount);
            }
            if (row._projected) {
                yield row;
            } else {
                const projected = selectExpressions.map(exp =>
                    evaluateExpression(effectiveTables, exp.boundExpression || exp.expression, row, mergedColumns, selectExpressions, boundSelect, false, session, params)
                );
                yield { _projected: projected };
            }
        }
    }

    /**
     * Recursively collects projected row arrays from a BoundSelect or BoundSetOperation,
     * applying set-operation ORDER BY and LIMIT/OFFSET via streaming spill-capable operators.
     * @param {Object} node - A BoundSelect or BoundSetOperation node.
     * @param {Object|null} [session] - Session context.
     * @param {Object|null} [outerRow] - Optional outer row for correlated subqueries.
     * @param {Array} [outerColumns] - Optional outer columns for correlated subqueries.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @param {{ full: Map, exists: Map }|null} [subqueryCache=null] - Per-query memoization cache.
     * @returns {Promise<Array<Array>>} Array of value arrays.
     */
    async _collectSetOperationRows(node, session = null, outerRow = null, outerColumns = [], readTs = Infinity, params = null, subqueryCache = null) {
        if (node.type === 'BoundSetOperation') {
            const planNode = this._buildSetOperationPlanNode(node, session, outerRow, outerColumns, readTs, params, subqueryCache);
            const setOpCtx = this._buildSetOpContext(session, params);
            const rows = [];
            let rowCount = 0;
            checkCancellation(session);
            for await (const row of planNode.execute(setOpCtx)) {
                if ((++rowCount & 0xff) === 0) {
                    await checkCancellationAndYield(session, rowCount);
                }
                rows.push(Array.isArray(row?._projected) ? row._projected : row);
            }
            return rows;
        }

        // BoundSelect — execute as a standalone query and collect projected values
        return this._executeSelectAsProjectedRows(node, session, outerRow, outerColumns, readTs, params, subqueryCache);
    }

    /**
     * Executes a BoundSelect and returns raw projected value arrays.
     * @param {Object} boundSelect - A BoundSelect node.
     * @param {Object|null} [session] - Session context.
     * @param {Object|null} [outerRow] - Optional outer row for correlated subqueries.
     * @param {Array} [outerColumns] - Optional outer columns for correlated subqueries.
     * @param {number} [readTs=Infinity] - MVCC snapshot read timestamp.
     * @param {Array<*>|null} [params=null] - Optional bound query parameters.
     * @param {{ full: Map, exists: Map }|null} [subqueryCache=null] - Per-query memoization cache.
     * @returns {Promise<Array<Array>>} Array of value arrays.
     */
    async _executeSelectAsProjectedRows(boundSelect, session = null, outerRow = null, outerColumns = [], readTs = Infinity, params = null, subqueryCache = null) {
        const effectiveContext = this._resolveEffectiveContext(session);
        const {
            catalog: effectiveCatalog,
            tables: effectiveTables,
            lsm: effectiveLsm,
            optimizer: effectiveOptimizer
        } = effectiveContext;

        if (!boundSelect.from && !boundSelect.hasWindowFunctions) {
            const values = [];
            for (const se of boundSelect.selectList) {
                const expr = se.boundExpression || se.expression;
                // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                const val = await evaluateExpressionAsync(
                    effectiveTables, expr, outerRow || {}, outerColumns, [], boundSelect,
                    (innerBoundSelect, innerRow, innerColumns, innerOptions) =>
                        this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params, innerOptions, subqueryCache),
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

        const { columns } = boundSelect.from
            ? await processFromClause(boundSelect.from, effectiveTables, effectiveLsm, null, readTs)
            : { columns: [] };
        const mergedColumns = outerColumns.length > 0 ? [...columns, ...outerColumns] : columns;
        const selectExpressions = boundSelect.selectList;

        let physicalPlan;
        if (!outerRow) {
            physicalPlan = this._getOrBuildPhysicalPlan(boundSelect, effectiveContext, params);
        } else {
            const logicalPlan = this.logicalPlanner.plan(boundSelect);
            const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
            physicalPlan = effectiveOptimizer.optimize(optimizedLogicalPlan, params);
        }

        const ctx = {
            catalog: effectiveCatalog,
            lsm: effectiveLsm,
            tables: effectiveTables,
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
            subqueryExecutor: (innerBoundSelect, innerRow, innerColumns, innerOptions) =>
                this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params, innerOptions, subqueryCache),
            derivedExecutor: (boundSubquery, cteMeta) =>
                this._executeDerived(boundSubquery, cteMeta, session, outerRow, outerColumns, readTs, params, subqueryCache)
        };

        if (boundSelect.from?.type === 'BoundJoin') {
            this.setupJoinContext(ctx, boundSelect.from);
        }

        const rows = [];
        let rowCount = 0;
        checkCancellation(session);
        for await (const row of physicalPlan.execute(ctx)) {
            if ((++rowCount & 0xff) === 0) {
                checkCancellation(session);
            }
            if (row._projected) {
                rows.push(row._projected);
            } else {
                const projected = selectExpressions.map(exp =>
                    evaluateExpression(effectiveTables, exp.boundExpression || exp.expression, row, mergedColumns, selectExpressions, boundSelect, false, session, params)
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
                const valA = a[item.columnIndex];
                const valB = b[item.columnIndex];
                const aNull = valA === null || valA === undefined;
                const bNull = valB === null || valB === undefined;
                const isDesc = item.direction === 'DESC' || item.order === 'DESC';
                if (aNull || bNull) {
                    if (aNull && bNull) continue;
                    const nullsFirst = item.nullsOrder
                        ? item.nullsOrder === 'FIRST'
                        : isDesc;
                    if (aNull) return nullsFirst ? -1 : 1;
                    return nullsFirst ? 1 : -1;
                }
                const cmp = compareValues(valA, valB);
                if (cmp !== 0) {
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
    formatSetOperationResult(resultRows, selectList, returnObject = false, session = null) {
        const columnNames = selectList.map(exp => resolveSelectColumnName(exp, true));
        const columnTypes = selectList.map(se => {
            try {
                return getExpressionDataType(se.boundExpression || se.expression, [], null, selectList, this.tables);
            } catch {
                return 'unknown';
            }
        });

        if (returnObject) {
            const rows = resultRows.map(row =>
                row.map(value => (value === null || value === undefined) ? null : toOutputValue(value, session))
            );
            return {
                status: 'ok',
                rows,
                column_names: columnNames,
                column_types: columnTypes
            };
        }

        const formattedRows = resultRows.map(row => {
            return '[' + row.map(value =>
                (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value, session))
            ).join(', ') + ']';
        }).join(', ');

        const colNamesStr = columnNames.map(name => JSON.stringify(String(name))).join(', ');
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
    /**
     * Executes a subquery BoundSelect and returns projected rows as value arrays.
     * Supports memoization of uncorrelated subqueries within the enclosing query,
     * early stop (`options.limitOne`) for EXISTS checks, and outer-column literal
     * substitution so correlated `outerLevel === 1` predicates can use index/PK scans.
     * @param {Object} boundSelect - Bound subquery node
     * @param {Object|null} [outerRow=null] - Outer tuple keyed by alias
     * @param {Array} [outerColumns=[]] - Outer column descriptors
     * @param {Object|null} [session=null] - Client session state
     * @param {number} [readTs=Infinity] - MVCC snapshot timestamp
     * @param {Array<*>|null} [params=null] - Query parameters
     * @param {{ limitOne?: boolean }} [options={}] - Execution hints
     * @param {{ full: Map, exists: Map }|null} [subqueryCache=null] - Per-query memoization cache
     * @returns {Promise<Array<Array>>} Array of value tuples, one per result row.
     */
    async executeSubquery(boundSelect, outerRow = null, outerColumns = [], session = null, readTs = Infinity, params = null, options = {}, subqueryCache = null) {
        const limitOne = Boolean(options && options.limitOne);
        const canCache = Boolean(subqueryCache && isSubqueryCacheable(boundSelect));
        const cacheBucket = canCache ? (limitOne ? subqueryCache.exists : subqueryCache.full) : null;
        if (cacheBucket && cacheBucket.has(boundSelect)) {
            return cacheBucket.get(boundSelect);
        }

        if (boundSelect.type === 'BoundSetOperation') {
            const setRows = await this._collectSetOperationRows(boundSelect, session, outerRow, outerColumns, readTs, params, subqueryCache);
            if (cacheBucket) {
                cacheBucket.set(boundSelect, setRows);
            }
            return setRows;
        }

        const {
            catalog: effectiveCatalog,
            tables: effectiveTables,
            lsm: effectiveLsm,
            optimizer: effectiveOptimizer
        } = this._resolveEffectiveContext(session);

        if (!boundSelect.from) {
            // No FROM clause: use async evaluator to support nested subqueries
            // and correlated outer-scope references (e.g. SELECT (SELECT t1.id) FROM t1)
            const values = [];
            for (const se of boundSelect.selectList) {
                const expr = se.boundExpression || se.expression;
                // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
                const val = await evaluateExpressionAsync(
                    effectiveTables, expr, outerRow || {}, outerColumns, [], boundSelect,
                    (innerBoundSelect, innerRow, innerColumns, innerOptions) =>
                        this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params, innerOptions, subqueryCache),
                    false,
                    session,
                    params
                );
                values.push(val);
            }
            const out = [values];
            if (cacheBucket) {
                cacheBucket.set(boundSelect, out);
            }
            return out;
        }

        let effectiveSelect = boundSelect;
        if (outerRow && boundSelect.where) {
            const substitutedWhere = substituteOuterLevelOneRefs(boundSelect.where, (colNode) =>
                evaluateExpression(
                    effectiveTables,
                    { ...colNode, outerLevel: 0 },
                    outerRow,
                    outerColumns,
                    [],
                    null,
                    false,
                    session,
                    params
                )
            );
            if (substitutedWhere !== boundSelect.where) {
                effectiveSelect = { ...boundSelect, where: substitutedWhere };
            }
        }

        const { columns } = effectiveSelect.from
            ? await processFromClause(effectiveSelect.from, effectiveTables, effectiveLsm, null, readTs)
            : { columns: [] };

        // Merge outer-scope columns so BoundColumn resolution finds outer references
        const mergedColumns = [...columns, ...outerColumns];
        const selectExpressions = effectiveSelect.selectList;

        const logicalPlan = this.logicalPlanner.plan(effectiveSelect);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = effectiveOptimizer.optimize(optimizedLogicalPlan, params);

        const ctx = {
            catalog: effectiveCatalog,
            lsm: effectiveLsm,
            tables: effectiveTables,
            indexManager: this.indexManager,
            txManager: this.txManager,
            lockManager: this.lockManager,
            ssiManager: this.ssiManager,
            gucs: GucRegistry.ensureSession(session),
            readTs,
            columns: mergedColumns,
            selectExpressions,
            fromClause: effectiveSelect,
            outerRow,
            session,
            params,
            subqueryExecutor: (innerBoundSelect, innerRow, innerColumns, innerOptions) =>
                this.executeSubquery(innerBoundSelect, innerRow, innerColumns, session, readTs, params, innerOptions, subqueryCache),
            derivedExecutor: (boundSubquery, cteMeta) =>
                this._executeDerived(boundSubquery, cteMeta, session, outerRow, outerColumns, readTs, params, subqueryCache)
        };

        if (effectiveSelect.from?.type === 'BoundJoin') {
            this.setupJoinContext(ctx, effectiveSelect.from);
        }

        const resultRows = [];
        for await (const row of physicalPlan.execute(ctx)) {
            if (row._projected) {
                resultRows.push(row._projected);
            } else {
                // Evaluate the select list against the row
                const projected = selectExpressions.map(exp =>
                    evaluateExpression(effectiveTables, exp.boundExpression || exp.expression, row, mergedColumns, selectExpressions, effectiveSelect, false, session, params)
                );
                resultRows.push(projected);
            }
            if (limitOne && resultRows.length >= 1) {
                break;
            }
        }

        if (cacheBucket) {
            cacheBucket.set(boundSelect, resultRows);
        }
        return resultRows;
    }

    explainStatement(boundNode, params = null, session = null) {
        const effectiveContext = this._resolveEffectiveContext(session);
        const physicalPlan = this._getOrBuildPhysicalPlan(boundNode, effectiveContext, params);
        effectiveContext.optimizer.annotatePlanCosts(physicalPlan);
        const planText = physicalPlan.explain().trimEnd();
        return this.formatExplainResult(planText);
    }

    async explainAnalyzeStatement(boundNode, session = null, readTs = Infinity, params = null) {
        const fromClause = boundNode.from;

        if (!fromClause && !boundNode.hasWindowFunctions) {
            // No FROM: nothing meaningful to analyze, just show the plan
            return this.explainStatement(boundNode, params, session);
        }

        const {
            catalog: effectiveCatalog,
            tables: effectiveTables,
            lsm: effectiveLsm,
            optimizer: effectiveOptimizer
        } = this._resolveEffectiveContext(session);

        const { columns } = fromClause
            ? await processFromClause(fromClause, effectiveTables, effectiveLsm, null, readTs)
            : { columns: [] };
        const selectExpressions = boundNode.selectList;

        const logicalPlan = this.logicalPlanner.plan(boundNode);
        const optimizedLogicalPlan = this.predicatePushdown.optimize(logicalPlan);
        const physicalPlan = effectiveOptimizer.optimize(optimizedLogicalPlan, params);

        const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };
        const ctx = {
            catalog: effectiveCatalog,
            lsm: effectiveLsm,
            tables: effectiveTables,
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
            subqueryExecutor: (boundSelect, outerRow, outerColumns, options) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params, options, subqueryCache),
            derivedExecutor: (boundSubquery, cteMeta) =>
                this._executeDerived(boundSubquery, cteMeta, session, null, [], readTs, params, subqueryCache)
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
        if (!node) return;
        const nodeId = stats.size;
        stats.set(node, { id: nodeId, rows: 0, timeMs: 0 });

        for (const child of node.children || []) {
            if (child) {
                this.instrumentNode(child, stats);
            }
        }

        const originalExecute = node.execute.bind(node);
        const nodeStat = stats.get(node);

        node.execute = async function* (ctx) {
            let totalTime = 0;
            const hrtimeMs = ctx?.session?._env?.clock?.hrtimeMs ?? (() => performance.now());
            const iter = originalExecute(ctx);
            while (true) {
                const start = hrtimeMs();
                // eslint-disable-next-line no-await-in-loop
                const { value, done } = await iter.next();
                totalTime += hrtimeMs() - start;
                nodeStat.timeMs = totalTime;
                if (done) break;
                nodeStat.rows++;
                yield value;
            }
        };
    }

    buildAnalyzeOutput(node, stats, indent = '') {
        if (!node) return '';
        const stat = stats.get(node);
        const timing = `(actual rows=${stat.rows} time=${stat.timeMs.toFixed(3)}ms)`;
        let result = `${indent}${node.toString()} ${timing}\n`;
        for (const child of node.children || []) {
            if (child) {
                result += this.buildAnalyzeOutput(child, stats, indent + '  ');
            }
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
            if (node.type === 'BoundTable' || node.type === 'BoundDerivedTable' || node.type === 'BoundTableFunction') {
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
            if (node.type === 'BoundTable' || node.type === 'BoundDerivedTable' || node.type === 'BoundTableFunction') {
                return node.tableDescriptor?.columns || [];
            }
            return [];
        };
        ctx.leftColumns = getColumns(fromClause.left);
        ctx.rightColumns = getColumns(fromClause.right);
    }

    /**
     * Resolves column names, inferred types, table OIDs, and attribute numbers for a SELECT/RETURNING output schema.
     * @param {Array<Object>} selectExpressions - Bound or unbound projection items
     * @param {Array<Object>} columns - Input column descriptors
     * @param {Object|null} fromClause - FROM clause descriptor
     * @param {boolean} [preserveAlias=true] - Whether unqualified column names preserve aliases via resolveSelectColumnName
     * @param {boolean} [includeOids=true] - Whether to resolve table OIDs and attribute numbers
     * @returns {{ column_names: string[], column_types: string[], table_oids?: number[], column_attr_nums?: number[] }}
     */
    buildSelectColumnMetadata(selectExpressions, columns, fromClause, preserveAlias = true, includeOids = true, effectiveContext = null) {
        const activeCatalog = effectiveContext?.catalog || this.catalog;
        const activeTables = effectiveContext?.tables || this.tables;
        const column_names = selectExpressions.map(exp => resolveSelectColumnName(exp, preserveAlias));
        const column_types = selectExpressions.map(se => {
            try {
                return getExpressionDataType(se.boundExpression || se.expression, columns, fromClause, selectExpressions, activeTables);
            } catch {
                return 'unknown';
            }
        });

        if (!includeOids) {
            return { column_names, column_types };
        }

        const table_oids = [];
        const column_attr_nums = [];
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
                    const tableDesc = activeCatalog.resolveTable(schemaName, colMeta.tableName);
                    table_oids.push(tableDesc?.oid ?? 0);
                    const attrIdx = tableDesc ? tableDesc.columns.findIndex(tc => tc.name === colMeta.name) : -1;
                    column_attr_nums.push(attrIdx >= 0 ? attrIdx + 1 : 0);
                    continue;
                }
            }
            table_oids.push(0);
            column_attr_nums.push(0);
        }

        return { column_names, column_types, table_oids, column_attr_nums };
    }

    /**
     * Projects one execution row into wire-output values without JSON serialization.
     * @param {Object|Array} row - Raw or `_projected` row
     * @param {Array<Object>} selectExpressions - SELECT projection expressions
     * @param {Array<Object>} columns - Input column descriptors
     * @param {Object|null} fromClause - FROM clause descriptor
     * @param {Object|null} [session=null] - Client session state
     * @param {Array<*>|null} [params=null] - Bound query parameters
     * @param {Object|null} [activeTables=null] - Effective catalog tables map
     * @returns {Array<*>}
     */
    projectRowValues(row, selectExpressions, columns, fromClause, session = null, params = null, activeTables = null) {
        const tablesRef = activeTables || this.tables;
        const rawValues = row._projected
            ? row._projected
            : selectExpressions.map(exp =>
                evaluateExpression(tablesRef, exp.boundExpression || exp.expression, row, columns, selectExpressions, { from: fromClause }, false, session, params)
            );
        return rawValues.map(value => (value === null || value === undefined) ? null : toOutputValue(value, session));
    }

    formatResult(resultRows, selectExpressions, columns, fromClause, session = null, command = null, rowCount = null, params = null, returnObject = false) {
        const effectiveCtx = this._resolveEffectiveContext(session);
        const meta = this.buildSelectColumnMetadata(selectExpressions, columns, fromClause, true, true, effectiveCtx);

        if (returnObject) {
            const rows = resultRows.map(row => this.projectRowValues(row, selectExpressions, columns, fromClause, session, params, effectiveCtx.tables));
            const resultObj = { status: 'ok', rows, ...meta };
            if (command) {
                resultObj.command = command;
            }
            if (rowCount !== null) {
                resultObj.rowCount = rowCount;
            }
            return resultObj;
        }

        const formattedRows = resultRows.map(row => {
            const outRow = this.projectRowValues(row, selectExpressions, columns, fromClause, session, params, effectiveCtx.tables);
            return '[' + outRow.map(value => value === null ? 'null' : JSON.stringify(value)).join(', ') + ']';
        }).join(', ');

        const colNamesStr = meta.column_names.map(name => JSON.stringify(String(name))).join(', ');
        const colTypesStr = meta.column_types.map(t => `"${t}"`).join(', ');

        const extraFields = [];
        if (command) {
            extraFields.push(`"command":${JSON.stringify(command)}`);
        }
        if (rowCount !== null) {
            extraFields.push(`"rowCount":${rowCount}`);
        }
        const extraStr = extraFields.length > 0 ? `,${extraFields.join(',')}` : '';

        return `{"status":"ok","rows":[${formattedRows}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}],"table_oids":[${meta.table_oids.join(', ')}],"column_attr_nums":[${meta.column_attr_nums.join(', ')}]${extraStr}}\0`;
    }

    async executeSelectNoFrom(boundNode, session = null, readTs = Infinity, params = null, options = null) {
        const effectiveCtx = this._resolveEffectiveContext(session);
        const selectExpressions = boundNode.selectList;
        const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };

        if (boundNode.hasWindowFunctions) {
            const physicalPlan = this._getOrBuildPhysicalPlan(boundNode, effectiveCtx, params);
            const ctx = {
                catalog: effectiveCtx.catalog,
                lsm: effectiveCtx.lsm,
                tables: effectiveCtx.tables,
                indexManager: this.indexManager,
                txManager: this.txManager,
                lockManager: this.lockManager,
                ssiManager: this.ssiManager,
                gucs: GucRegistry.ensureSession(session),
                readTs,
                columns: [],
                selectExpressions,
                fromClause: boundNode,
                session,
                params,
                subqueryExecutor: (innerBoundSelect, outerRow, outerColumns, opt) =>
                    this.executeSubquery(innerBoundSelect, outerRow, outerColumns, session, readTs, params, opt, subqueryCache),
                derivedExecutor: (boundSubquery, cteMeta) =>
                    this._executeDerived(boundSubquery, cteMeta, session, null, [], readTs, params, subqueryCache)
            };
            const resultRows = [];
            for await (const row of physicalPlan.execute(ctx)) {
                resultRows.push(row);
            }
            return this.formatResult(
                resultRows, selectExpressions, [], null, session, null, null, params,
                Boolean(options?.returnObject)
            );
        }

        const values = [];
        for (const se of selectExpressions) {
            const expr = se.boundExpression || se.expression;
            // eslint-disable-next-line no-await-in-loop -- sequential evaluation for subquery support
            const val = await evaluateExpressionAsync(
                effectiveCtx.tables, expr, {}, [], [], null,
                (boundSelect, outerRow, outerColumns, opt) =>
                    this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params, opt, subqueryCache),
                false,
                session,
                params
            );
            values.push(val);
        }

        const meta = this.buildSelectColumnMetadata(selectExpressions, [], null, false, false, effectiveCtx);
        const outputRow = values.map(value => (value === null || value === undefined) ? null : toOutputValue(value, session));

        if (options?.returnObject) {
            return {
                status: 'ok',
                rows: [outputRow],
                column_names: meta.column_names,
                column_types: meta.column_types
            };
        }

        const colNamesStr = meta.column_names.map(name => JSON.stringify(String(name))).join(', ');
        const result = outputRow.map(value => value === null ? 'null' : JSON.stringify(value)).join(', ');
        const colTypesStr = meta.column_types.map(t => `"${t}"`).join(', ');

        return `{"status":"ok","rows":[[${result}]],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;
    }

    async executeUpdate(boundNode, session, readTs = Infinity, params = null, options = null) {
        const fromClause = boundNode.from;
        const schemaName = boundNode.schema ?? 'public';
        const effectiveContext = this._resolveEffectiveContext(session);
        const {
            catalog: effectiveCatalog,
            tables: effectiveTables,
            lsm: effectiveLsm
        } = effectiveContext;

        const table = boundNode.tableDescriptor || effectiveTables.get(`${schemaName}.${boundNode.table}`);
        let columns = table.columns.map(c => ({ ...c, schemaName, tableName: boundNode.table, tableAlias: boundNode.alias || boundNode.table }));
        if (fromClause) {
            const fromData = await processFromClause(fromClause, effectiveTables, effectiveLsm, null, readTs);
            columns = [...columns, ...fromData.columns];
        }

        const physicalPlan = this._getOrBuildPhysicalPlan(boundNode, effectiveContext, params);

        const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };
        const ctx = {
            catalog: effectiveCatalog,
            lsm: effectiveLsm,
            tables: effectiveTables,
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
            subqueryExecutor: (boundSelect, outerRow, outerColumns, options) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params, options, subqueryCache),
            derivedExecutor: (boundSubquery, cteMeta) =>
                this._executeDerived(boundSubquery, cteMeta, session, null, [], readTs, params, subqueryCache)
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
            return this.formatResult(
                resultRows, boundNode.returning, columns, ctx.fromClause, session,
                `UPDATE ${rowCount}`, rowCount, params, Boolean(options?.returnObject)
            );
        }

        return `{"status":"ok","command":"UPDATE ${rowCount}","rowCount":${rowCount}}\0`;
    }

    async executeDelete(boundNode, session, readTs = Infinity, params = null, options = null) {
        const usingClause = boundNode.using;
        const schemaName = boundNode.schema ?? 'public';
        const effectiveContext = this._resolveEffectiveContext(session);
        const {
            catalog: effectiveCatalog,
            tables: effectiveTables,
            lsm: effectiveLsm
        } = effectiveContext;

        const table = boundNode.tableDescriptor || effectiveTables.get(`${schemaName}.${boundNode.table}`);
        let columns = table.columns.map(c => ({ ...c, schemaName, tableName: boundNode.table, tableAlias: boundNode.alias || boundNode.table }));
        if (usingClause) {
            const usingData = await processFromClause(usingClause, effectiveTables, effectiveLsm, null, readTs);
            columns = [...columns, ...usingData.columns];
        }

        const physicalPlan = this._getOrBuildPhysicalPlan(boundNode, effectiveContext, params);

        const subqueryCache = { full: new Map(), exists: new Map(), cte: new Map() };
        const ctx = {
            catalog: effectiveCatalog,
            lsm: effectiveLsm,
            tables: effectiveTables,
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
            subqueryExecutor: (boundSelect, outerRow, outerColumns, options) =>
                this.executeSubquery(boundSelect, outerRow, outerColumns, session, readTs, params, options, subqueryCache),
            derivedExecutor: (boundSubquery, cteMeta) =>
                this._executeDerived(boundSubquery, cteMeta, session, null, [], readTs, params, subqueryCache)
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
            return this.formatResult(
                resultRows, boundNode.returning, columns, ctx.fromClause, session,
                `DELETE ${rowCount}`, rowCount, params, Boolean(options?.returnObject)
            );
        }

        return `{"status":"ok","command":"DELETE ${rowCount}","rowCount":${rowCount}}\0`;
    }
}
