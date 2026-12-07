import {
    PhysicalSeqScan,
    PhysicalIndexScan,
    PhysicalVirtualScan,
    PhysicalDerivedScan,
    PhysicalTableFunctionScan,
    PhysicalFilter,
    PhysicalProject,
    PhysicalNestedLoopJoin,
    PhysicalHashJoin,
    PhysicalHashSemiJoin,
    PhysicalHashAntiJoin,
    PhysicalMergeJoin,
    PhysicalSort,
    PhysicalLimit,
    PhysicalAggregate,
    PhysicalWindowAgg,
    PhysicalDistinct,
    PhysicalDistinctOn,
    PhysicalLockRows,
    PhysicalUpdate,
    PhysicalDelete,
    PhysicalSetOperation
} from '../physical-plan/index.js';

import { LogicalFilter } from '../planner/LogicalPlan.js';
import { enumerateFilterScanPlans, canUseIndexOnlyScan } from './PlanEnumerator.js';
import { enumerateJoinOrder } from './JoinEnumerator.js';
import { estimatePredicateSelectivity } from './SelectivityEstimator.js';
import {
    annotateCosts,
    estimateIndexScanCost,
    estimateNLJCost,
    estimateHashJoinCost,
    estimateSortMergeJoinCost,
    estimateInputRows
} from './CostModel.js';
import { getIndexColumnOption } from '../../catalog/IndexDescriptor.js';
import {
    analyzeBoundExpression,
    collectSubtreeTableInfo,
    matchesSubtreeTable,
    combineConjuncts,
    containsVolatileFunction,
    splitConjunctsWithFactoring
} from './PredicatePushdown.js';
import { resolveParameterValue } from '../../execution-engine/ParameterUtils.js';
import { canonicalizeExprNode } from '../../execution-engine/AggregateUtils.js';
import { getTemporalType } from '../../execution-engine/ValueUtils.js';
import { areBoundExpressionsEquivalentForTable, doesConditionImplyIndexPredicate } from '../binder/ExpressionBinder.js';
import * as TypeSystem from '../binder/TypeSystem.js';
import { areHashKeyTypesCompatible } from '../binder/TypeSystem.js';

const EQUALITY_OPS = new Set(['=', 'EQUAL']);
const FLATTENABLE_JOIN_TYPES = new Set(['CROSS', 'INNER', 'INNER JOIN']);
const NON_FLATTENABLE_COND_TYPES = new Set(['BoundJoinCondition', 'USING_CONDITION', 'NATURAL_CONDITION']);
const COMPOSITE_PK_ORDER_TYPES = new Set([
    'SMALLINT', 'INTEGER', 'INT', 'BIGINT', 'TEXT', 'VARCHAR', 'CHAR',
    'NUMERIC', 'DECIMAL', 'REAL', 'FLOAT4',
    'DOUBLE PRECISION', 'DOUBLE', 'FLOAT', 'FLOAT8',
    'BOOLEAN', 'BOOL', 'DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ'
]);
const SINGLE_PK_ORDER_TYPES = COMPOSITE_PK_ORDER_TYPES;
const RANGE_OPS = new Map([
    ['>', 'GT'], ['MORE_THAN', 'GT'],
    ['>=', 'GTE'], ['GREATER_THAN_OR_EQUAL', 'GTE'],
    ['<', 'LT'], ['LESS_THAN', 'LT'],
    ['<=', 'LTE'], ['LESS_THAN_OR_EQUAL', 'LTE']
]);
const LIKE_PREFIX_TEXT_TYPES = new Set(['TEXT', 'VARCHAR', 'CHARACTER VARYING']);

/**
 * Extracts a leading literal prefix and its tight exclusive UTF-8 successor `[prefix, nextPrefix)`
 * from a SQL `LIKE` pattern. Returns `null` when the pattern begins with a wildcard (`%`/`_`),
 * is empty, or ends with a dangling escape character.
 *
 * @param {string} pattern - SQL LIKE pattern
 * @param {string|null} [escapeChar=null] - Optional single-character ESCAPE character
 * @returns {{ prefix: string, nextPrefix: string|null, hasWildcard: boolean }|null}
 */
export function extractLikePrefixBounds(pattern, escapeChar = null) {
    if (typeof pattern !== 'string' || pattern.length === 0) {
        return null;
    }

    let prefix = '';
    let hasWildcard = false;
    for (let i = 0; i < pattern.length; i++) {
        const ch = pattern[i];
        if (escapeChar !== null && ch === escapeChar) {
            if (i + 1 >= pattern.length) {
                return null;
            }
            prefix += pattern[++i];
            continue;
        }
        if (ch === '%' || ch === '_') {
            hasWildcard = true;
            break;
        }
        prefix += ch;
    }

    if (prefix.length === 0) {
        return null;
    }

    // Increment the last non-max Unicode code point (skipping UTF-16 surrogates) to obtain
    // the exact exclusive upper bound in UTF-8 byte order.
    const codePoints = Array.from(prefix, c => c.codePointAt(0));
    let nextPrefix = null;
    for (let i = codePoints.length - 1; i >= 0; i--) {
        const cp = codePoints[i];
        if (cp < 0x10FFFF) {
            const nextCp = cp === 0xD7FF ? 0xE000 : cp + 1;
            nextPrefix = String.fromCodePoint(...codePoints.slice(0, i), nextCp);
            break;
        }
    }

    return { prefix, nextPrefix, hasWildcard };
}

/**
 * Checks whether a bound expression is a constant literal, signed numeric literal,
 * or bound query parameter suitable for index bound extraction.
 *
 * @param {Object|null} n
 * @returns {boolean}
 */
function isIndexConstNode(n) {
    if (!n) return false;
    if (n.type === 'BoundLiteral' || n.type === 'BoundParameter') return true;
    if (
        n.type === 'BoundUnaryExpression' &&
        ['-', '+', 'MINUS', 'PLUS'].includes(n.operator) &&
        n.right?.type === 'BoundLiteral' &&
        (typeof n.right.value === 'number' || typeof n.right.value === 'bigint')
    ) {
        return true;
    }
    return false;
}

/**
 * Resolves an index-constant AST node against optional query parameters.
 * Returns `{ isNull: true }` when the node is a NULL literal or resolves to NULL.
 *
 * @param {Object} valueNode
 * @param {Array<*>|null} params
 * @returns {{ value: *, isParameter: boolean, isNull: boolean }}
 */
function resolveIndexConstNode(valueNode, params) {
    if (valueNode.type === 'BoundParameter') {
        if (Array.isArray(params)) {
            const resolvedValue = resolveParameterValue(valueNode, params);
            if (resolvedValue === null || resolvedValue === undefined) {
                return { value: null, isParameter: false, isNull: true };
            }
            return { value: resolvedValue, isParameter: false, isNull: false };
        }
        return { value: valueNode, isParameter: true, isNull: false };
    }
    if (valueNode.type === 'BoundUnaryExpression') {
        const innerVal = valueNode.right.value;
        const resolvedValue = (valueNode.operator === '-' || valueNode.operator === 'MINUS')
            ? -innerVal
            : innerVal;
        return { value: resolvedValue, isParameter: false, isNull: false };
    }
    if (valueNode.value === null || valueNode.value === undefined) {
        return { value: null, isParameter: false, isNull: true };
    }
    return { value: valueNode.value, isParameter: false, isNull: false };
}

/**
 * Collects required column names from a bound expression into `target` (or returns `false`
 * when an unexpanded star, correlated subquery, or unrecognized node forces full-row fetches).
 *
 * @param {Object|null} expr
 * @param {(colNode: Object) => void} onColumn
 * @param {boolean} [insideCountAgg=false]
 * @returns {boolean} True when all column dependencies were captured cleanly
 */
export function collectExpressionColumns(expr, onColumn, insideCountAgg = false) {
    if (!expr || typeof expr !== 'object') return true;
    switch (expr.type) {
        case 'BoundLiteral':
        case 'BoundParameter':
            return true;
        case 'BoundStar':
            return insideCountAgg;
        case 'BoundColumn':
            if ((expr.outerLevel || 0) === 0) {
                onColumn(expr);
            }
            return true;
        case 'BoundBinaryExpression':
            return collectExpressionColumns(expr.left, onColumn, false) &&
                collectExpressionColumns(expr.right, onColumn, false);
        case 'BoundUnaryExpression':
            return collectExpressionColumns(expr.operand || expr.right, onColumn, false);
        case 'BoundFunction':
        case 'BoundFunctionCall': {
            const fnName = (expr.name || expr.functionName || '').toUpperCase();
            const args = expr.args || expr.arguments || [];
            const argsOk = (fnName === 'COUNT' && args.length === 1 && args[0]?.type === 'BoundStar')
                ? true
                : args.every(arg => collectExpressionColumns(arg, onColumn, false));
            if (!argsOk) return false;
            if (Array.isArray(expr.orderBy) && !expr.orderBy.every(o => collectExpressionColumns(o?.expression, onColumn, false))) {
                return false;
            }
            if (expr.filter && !collectExpressionColumns(expr.filter, onColumn, false)) {
                return false;
            }
            return true;
        }
        case 'BoundWindowFunction': {
            const fnName = (expr.name || expr.functionName || '').toUpperCase();
            const args = expr.args || expr.arguments || [];
            const argsOk = (fnName === 'COUNT' && args.length === 1 && args[0]?.type === 'BoundStar')
                ? true
                : args.every(arg => collectExpressionColumns(arg, onColumn, false));
            return argsOk &&
                (!expr.filter || collectExpressionColumns(expr.filter, onColumn, false)) &&
                (expr.partitionBy || []).every(p => collectExpressionColumns(p, onColumn, false)) &&
                (expr.orderBy || []).every(o => collectExpressionColumns(o.expression, onColumn, false));
        }
        case 'BoundCastExpression':
            return collectExpressionColumns(expr.expression, onColumn, false);
        case 'BoundAtTimeZoneExpression':
            return collectExpressionColumns(expr.expression, onColumn, false) &&
                collectExpressionColumns(expr.timezone, onColumn, false);
        case 'BoundCoalesceExpression':
            return (expr.arguments || []).every(arg => collectExpressionColumns(arg, onColumn, false));
        case 'BoundNullIfExpression':
            return collectExpressionColumns(expr.left, onColumn, false) &&
                collectExpressionColumns(expr.right, onColumn, false);
        case 'BoundCaseExpression':
            return collectExpressionColumns(expr.baseExpression, onColumn, false) &&
                (expr.cases || []).every(c =>
                    collectExpressionColumns(c.condition, onColumn, false) &&
                    collectExpressionColumns(c.result, onColumn, false)
                ) &&
                collectExpressionColumns(expr.elseResult, onColumn, false);
        case 'BoundBetweenExpression':
            return collectExpressionColumns(expr.left, onColumn, false) &&
                collectExpressionColumns(expr.lowerBound, onColumn, false) &&
                collectExpressionColumns(expr.upperBound, onColumn, false);
        case 'BoundIsNullExpression':
        case 'BoundIsBooleanTestExpression':
            return collectExpressionColumns(expr.left, onColumn, false);
        case 'BoundIsDistinctFromExpression':
            return collectExpressionColumns(expr.left, onColumn, false) &&
                collectExpressionColumns(expr.right, onColumn, false);
        case 'BoundInListExpression':
            return collectExpressionColumns(expr.left, onColumn, false) &&
                (expr.values || []).every(v => collectExpressionColumns(v, onColumn, false));
        case 'BoundArrayQuantifiedExpression':
            return collectExpressionColumns(expr.left, onColumn, false) &&
                collectExpressionColumns(expr.arrayExpr, onColumn, false);
        case 'BoundArrayLiteral':
            return (expr.elements || []).every(el => collectExpressionColumns(el, onColumn, false));
        case 'BoundSubscriptExpression':
            return collectExpressionColumns(expr.target, onColumn, false) &&
                collectExpressionColumns(expr.index, onColumn, false);
        case 'BoundLikeExpression':
            return collectExpressionColumns(expr.left || expr.expression, onColumn, false) &&
                collectExpressionColumns(expr.right || expr.pattern, onColumn, false);
        default:
            // Subqueries or unknown nodes conservatively disable Index-Only Scan on enclosing scans.
            return false;
    }
}

/**
 * Analyzes a logical SELECT query block to compute the exact set of required column names
 * for each `LogicalScan` leaf, enabling Index-Only Scans when all required columns are covered.
 * Scans under UPDATE/DELETE/LockRows or without an enclosing projection are mapped to `null`.
 *
 * @param {Object} rootNode - Root logical plan node of a query block
 * @param {Array<Object>} [extraExprs=[]] - Extra outer-bound expressions (e.g. semi/anti-join right keys)
 * @returns {Map<Object, Set<string>|null>}
 */
function analyzeRequiredColumnsByScan(rootNode, extraExprs = []) {
    const reqMap = new Map();
    if (!rootNode) return reqMap;

    const scans = [];
    let hasProject = false;
    let hasUnsafeRoot = false;

    const discoverScans = (node) => {
        if (!node) return;
        if (
            node.type === 'LogicalUpdate' ||
            node.type === 'LogicalDelete' ||
            node.type === 'LogicalLockRows' ||
            node.type === 'LogicalSetOperation'
        ) {
            hasUnsafeRoot = true;
            return;
        }
        if (node.type === 'LogicalProject') {
            hasProject = true;
        }
        if (node.type === 'LogicalScan') {
            scans.push(node);
            reqMap.set(node, new Set());
            return;
        }
        if (node.type === 'LogicalHashSemiJoin' || node.type === 'LogicalHashAntiJoin') {
            discoverScans(node.children?.[0]);
            return;
        }
        // Do not cross into derived subqueries; each subquery optimizes its own block.
        if (node.type === 'LogicalDerivedScan') {
            return;
        }
        for (const child of node.children || []) {
            discoverScans(child);
        }
    };

    discoverScans(rootNode);
    if (hasUnsafeRoot || !hasProject || scans.length === 0) {
        reqMap.clear();
        return reqMap;
    }

    const markAllUnsafe = () => {
        for (const s of scans) {
            reqMap.set(s, null);
        }
    };

    const recordColumn = (colNode) => {
        if (!colNode?.column) return;
        const colLower = colNode.column.toLowerCase();
        const tblLower = colNode.table ? colNode.table.toLowerCase() : null;
        const schemaLower = colNode.schema ? colNode.schema.toLowerCase() : null;

        for (const scan of scans) {
            const set = reqMap.get(scan);
            if (!set) continue;
            if (tblLower) {
                const scanSchema = (scan.tableDescriptor?.schema ?? 'public').toLowerCase();
                if (schemaLower && scanSchema !== schemaLower) continue;
                const aliasLower = scan.alias?.toLowerCase();
                const nameLower = scan.tableName?.toLowerCase();
                if (aliasLower === tblLower || nameLower === tblLower) {
                    set.add(colLower);
                }
            } else {
                const cols = scan.tableDescriptor?.columns;
                if (Array.isArray(cols) && cols.some(c => c.name?.toLowerCase() === colLower)) {
                    set.add(colLower);
                }
            }
        }
    };

    const collectExpr = (expr) => {
        if (!expr) return;
        if (!collectExpressionColumns(expr, recordColumn, false)) {
            markAllUnsafe();
        }
    };

    const walkOps = (node) => {
        if (!node || node.type === 'LogicalScan' || node.type === 'LogicalDerivedScan') return;
        switch (node.type) {
            case 'LogicalProject':
                for (const proj of node.projections || []) {
                    collectExpr(proj?.boundExpression || proj?.expression || proj);
                }
                break;
            case 'LogicalAggregate':
                for (const g of node.groupByExprs || []) {
                    collectExpr(g);
                }
                collectExpr(node.havingExpr);
                break;
            case 'LogicalWindow':
                for (const w of node.windowSpecs || []) {
                    collectExpr(w.expr || w);
                }
                break;
            case 'LogicalSort':
                for (const s of node.sortExpressions || []) {
                    collectExpr(s?.expression || s);
                }
                break;
            case 'LogicalDistinctOn':
                for (const d of node.distinctOnExpressions || []) {
                    collectExpr(d);
                }
                break;
            case 'LogicalLimit':
                collectExpr(node.limit);
                collectExpr(node.offset);
                break;
            case 'LogicalJoin':
                if (node.condition && NON_FLATTENABLE_COND_TYPES.has(node.condition.type)) {
                    markAllUnsafe();
                } else {
                    collectExpr(node.condition);
                }
                break;
            case 'LogicalFilter':
                // Filters directly atop a LogicalScan have their residual columns checked in PlanEnumerator.
                if (node.children?.[0]?.type !== 'LogicalScan') {
                    collectExpr(node.condition);
                }
                break;
            case 'LogicalHashSemiJoin':
            case 'LogicalHashAntiJoin':
                for (const keyExpr of node.leftKeys || []) {
                    collectExpr(keyExpr);
                }
                collectExpr(node.residualCondition);
                walkOps(node.children?.[0]);
                return;
            default:
                break;
        }
        for (const child of node.children || []) {
            walkOps(child);
        }
    };

    walkOps(rootNode);
    for (const extra of extraExprs) {
        collectExpr(extra);
    }
    return reqMap;
}

/**
 * Normalizes either a structured subtree table-info object or a plain Set/Array
 * of table names into the format expected by `matchesSubtreeTable`.
 *
 * @param {Object|Set<string>|Array<string>} tables
 * @returns {{ qualified: Set<string>, bare: Set<string>, untypedBare: Set<string>, hasSchemas: boolean }}
 */
function normalizeTableInfo(tables) {
    if (tables && tables.bare instanceof Set && tables.qualified instanceof Set) {
        return tables;
    }
    const bare = new Set(Array.from(tables || [], t => String(t).toLowerCase()));
    return {
        qualified: new Set(),
        bare,
        untypedBare: bare,
        hasSchemas: false
    };
}

/**
 * Flattens top-level AND conjuncts from a bound condition expression.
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
 * The Optimizer transforms a LogicalPlan into a PhysicalPlan.
 * Uses cost-based selection when histogram statistics are available,
 * falling back to heuristic index selection otherwise.
 */
export class Optimizer {
    constructor(catalog) {
        this.catalog = catalog;
    }

    /**
     * Transform a logical plan tree into an optimized physical plan tree.
     *
     * @param {import('../planner/LogicalPlan.js').LogicalNode} logicalNode
     * @param {Array<*>|null} [params=null] - Optional bound query parameters for index bound extraction
     * @param {Map<string, import('../physical-plan/index.js').PhysicalNode>} [ctePhysCache] - Per-query CTE physical plan cache
     * @param {Map<Object, Set<string>|null>|null} [requiredColsByScan=null] - Internal required-column map for Index-Only Scan detection
     * @returns {import('../physical-plan/index.js').PhysicalNode}
     */
    optimize(logicalNode, params = null, ctePhysCache = new Map(), requiredColsByScan = null, desiredOrder = null) {
        if (!logicalNode) return null;

        const effectiveReqCols = requiredColsByScan !== null
            ? requiredColsByScan
            : analyzeRequiredColumnsByScan(logicalNode);

        if (logicalNode.type === 'LogicalJoin') {
            const flattened = this._flattenFlattenableJoinTree(logicalNode);
            if (flattened && flattened.leaves.length >= 3) {
                return this._optimizeMultiWayJoin(flattened.leaves, flattened.joinPreds, params, ctePhysCache, effectiveReqCols);
            }
        }

        const isSemiAnti = logicalNode.type === 'LogicalHashSemiJoin' || logicalNode.type === 'LogicalHashAntiJoin';
        const optimizedChildren = (logicalNode.children || []).map((child, idx) => {
            let childReqCols = effectiveReqCols;
            if (logicalNode.type === 'LogicalSetOperation') {
                // Reset required-column analysis per SetOperation operand so each branch analyzes independently
                childReqCols = null;
            } else if (isSemiAnti && idx === 1) {
                const extraExprs = [
                    ...(logicalNode.rightKeys || []),
                    ...(logicalNode.residualCondition ? [logicalNode.residualCondition] : [])
                ];
                childReqCols = analyzeRequiredColumnsByScan(child, extraExprs);
            }
            let childDesiredOrder = null;
            if (logicalNode.type === 'LogicalSort' && idx === 0) {
                childDesiredOrder = logicalNode.sortExpressions;
            } else if (logicalNode.type === 'LogicalProject' && idx === 0) {
                childDesiredOrder = desiredOrder;
            }
            return this.optimize(child, params, ctePhysCache, childReqCols, childDesiredOrder);
        });

        switch (logicalNode.type) {
            case 'LogicalUpdate':
                return new PhysicalUpdate(
                    optimizedChildren[0],
                    logicalNode.table,
                    logicalNode.updates,
                    logicalNode.returning,
                    logicalNode.schema,
                    logicalNode.filterPredicate
                );
            case 'LogicalDelete':
                return new PhysicalDelete(
                    optimizedChildren[0],
                    logicalNode.table,
                    logicalNode.returning,
                    logicalNode.schema,
                    logicalNode.filterPredicate
                );
            case 'LogicalLockRows':
                return new PhysicalLockRows(
                    optimizedChildren[0],
                    logicalNode.lockMode,
                    logicalNode.option,
                    logicalNode.filterPredicate
                );
            case 'LogicalScan':
                return this.optimizeScan(logicalNode, desiredOrder, effectiveReqCols.get(logicalNode) ?? null);

            case 'LogicalVirtualScan':
                return new PhysicalVirtualScan(logicalNode.tableName, logicalNode.alias, logicalNode.tableDescriptor);

            case 'LogicalDerivedScan': {
                let subPhysPlan = null;
                if (logicalNode.subqueryPlan) {
                    if (logicalNode.cteId && ctePhysCache.has(logicalNode.cteId)) {
                        subPhysPlan = ctePhysCache.get(logicalNode.cteId);
                    } else {
                        subPhysPlan = this.optimize(logicalNode.subqueryPlan, params, ctePhysCache, null);
                        if (logicalNode.cteId) {
                            ctePhysCache.set(logicalNode.cteId, subPhysPlan);
                        }
                    }
                }
                return new PhysicalDerivedScan(
                    logicalNode.alias,
                    logicalNode.tableDescriptor,
                    logicalNode.boundSubquery,
                    subPhysPlan,
                    logicalNode.cteId || null,
                    logicalNode.cteName || null,
                    logicalNode.materialized ?? null
                );
            }

            case 'LogicalTableFunctionScan':
                return new PhysicalTableFunctionScan(
                    logicalNode.functionName,
                    logicalNode.args,
                    logicalNode.alias,
                    logicalNode.tableDescriptor
                );

            case 'LogicalFilter': {
                const child = logicalNode.children[0];
                if (child.type === 'LogicalScan') {
                    const reqCols = effectiveReqCols.has(child) ? effectiveReqCols.get(child) : null;
                    return this._costBasedFilterScan(logicalNode.condition, child, params, reqCols, desiredOrder);
                }
                if (child.type === 'LogicalVirtualScan') {
                    return this._optimizeVirtualFilterScan(logicalNode.condition, child, params);
                }
                return new PhysicalFilter(optimizedChildren[0], logicalNode.condition);
            }

            case 'LogicalProject':
                return new PhysicalProject(optimizedChildren[0], logicalNode.projections);

            case 'LogicalJoin':
                return this.optimizeJoin(logicalNode, optimizedChildren);

            case 'LogicalHashSemiJoin':
                return new PhysicalHashSemiJoin(
                    optimizedChildren[0],
                    optimizedChildren[1],
                    logicalNode.leftKeys,
                    logicalNode.rightKeys,
                    logicalNode.residualCondition,
                    logicalNode.rightBoundQuery,
                    logicalNode.useProjectedRightKey
                );

            case 'LogicalHashAntiJoin':
                return new PhysicalHashAntiJoin(
                    optimizedChildren[0],
                    optimizedChildren[1],
                    logicalNode.leftKeys,
                    logicalNode.rightKeys,
                    logicalNode.antiJoinMode,
                    logicalNode.residualCondition,
                    logicalNode.rightBoundQuery,
                    logicalNode.useProjectedRightKey
                );

            case 'LogicalSort': {
                const physicalChild = optimizedChildren[0];
                if (this.canEliminateSort(physicalChild, logicalNode.sortExpressions)) {
                    return physicalChild;
                }
                if (this._tryEnableReverseIndexScan(physicalChild, logicalNode.sortExpressions)) {
                    return physicalChild;
                }
                return new PhysicalSort(physicalChild, logicalNode.sortExpressions);
            }

            case 'LogicalLimit': {
                const physicalChild = optimizedChildren[0];
                this.pushLimitDown(physicalChild, logicalNode.limit, logicalNode.offset);
                return new PhysicalLimit(physicalChild, logicalNode.limit, logicalNode.offset);
            }

            case 'LogicalAggregate':
                return new PhysicalAggregate(
                    optimizedChildren[0],
                    logicalNode.groupByExprs,
                    logicalNode.havingExpr,
                    logicalNode.hasAggregates
                );

            case 'LogicalWindow':
                return new PhysicalWindowAgg(
                    optimizedChildren[0] ?? null,
                    logicalNode.windowSpecs,
                    logicalNode.partitionBy,
                    logicalNode.maxOrderBy
                );

            case 'LogicalDistinct':
                return new PhysicalDistinct(optimizedChildren[0]);

            case 'LogicalDistinctOn':
                return new PhysicalDistinctOn(optimizedChildren[0], logicalNode.distinctOnExpressions);

            case 'LogicalSetOperation':
                return new PhysicalSetOperation(
                    optimizedChildren[0],
                    optimizedChildren[1],
                    logicalNode.operator,
                    logicalNode.all,
                    logicalNode.selectList
                );

            default:
                return logicalNode;
        }
    }

    /**
     * Annotate the physical plan tree with estimated costs for EXPLAIN display.
     *
     * @param {import('../physical-plan/index.js').PhysicalNode} physicalPlan
     */
    annotatePlanCosts(physicalPlan) {
        annotateCosts(physicalPlan, this.catalog, this.classifyPredicate.bind(this));
    }

    /**
     * @param {import('../planner/LogicalPlan.js').LogicalScan} node
     * @param {Array<Object>|null} [desiredOrder=null] - Enclosing ORDER BY specification
     * @param {Set<string>|null} [requiredColumns=null] - Required column names for Index-Only Scan
     * @returns {PhysicalSeqScan|PhysicalIndexScan}
     */
    optimizeScan(node, desiredOrder = null, requiredColumns = null) {
        if (Array.isArray(desiredOrder) && desiredOrder.length > 0 && this.catalog) {
            const schemaName = node.tableDescriptor?.schema ?? 'public';
            const indexes = (this.catalog.getIndexesForTable(node.tableName, schemaName) || [])
                .filter(idx => !idx.isUncommitted);
            const rowCount = this.catalog.getRowCount(`${schemaName}.${node.tableName}`);
            const fullBounds = {
                startValues: [],
                endValues: [],
                startColumnDefs: [],
                endColumnDefs: [],
                exactMatch: false,
                eqCount: 0,
                startInclusive: true,
                endInclusive: true,
                excludeNulls: false,
                hasIsNull: false
            };

            let bestCandidate = null;
            let bestScore = Infinity;

            for (const idx of indexes) {
                const indexOnly = canUseIndexOnlyScan(idx, node.tableDescriptor, requiredColumns, null);
                const probeScan = new PhysicalIndexScan(
                    node.tableName, node.alias, node.tableDescriptor, idx, fullBounds, indexOnly, false
                );
                const match = this._matchIndexSortOrder(probeScan, desiredOrder, { allowReverse: true });
                if (!match.matched) {
                    continue;
                }
                const score = estimateIndexScanCost(rowCount, 1.0, indexOnly) + (match.reverse ? 0.0001 : 0);
                if (score < bestScore) {
                    bestScore = score;
                    probeScan.reverse = match.reverse;
                    probeScan.estimatedSelectivity = 1.0;
                    bestCandidate = probeScan;
                }
            }

            if (bestCandidate) {
                return bestCandidate;
            }
        }
        return new PhysicalSeqScan(node.tableName, node.alias, node.tableDescriptor);
    }

    /**
     * Extracts equi-join key pairs (`leftExpr = rightExpr` or `rightExpr = leftExpr`)
     * from a join condition where each side references only its respective subtree
     * (at least one table column per side). All non-equi conjuncts are returned
     * combined into `residualCondition`.
     *
     * @param {Object|null} condition - Bound join condition expression
     * @param {Object|Set<string>|Array<string>} leftTables - Left subtree table metadata or table name set
     * @param {Object|Set<string>|Array<string>} rightTables - Right subtree table metadata or table name set
     * @returns {{ leftKeys: Array<Object>, rightKeys: Array<Object>, residualCondition: Object|null }}
     */
    extractEquiJoinKeys(condition, leftTables, rightTables) {
        if (!condition) {
            return { leftKeys: [], rightKeys: [], residualCondition: null };
        }
        if (
            condition.type === 'BoundJoinCondition' ||
            condition.type === 'USING_CONDITION' ||
            condition.type === 'NATURAL_CONDITION'
        ) {
            return { leftKeys: [], rightKeys: [], residualCondition: condition };
        }

        const leftInfo = normalizeTableInfo(leftTables);
        const rightInfo = normalizeTableInfo(rightTables);
        const conjuncts = splitAndConjuncts(condition);
        const leftKeys = [];
        const rightKeys = [];
        const residuals = [];

        for (const conj of conjuncts) {
            if (conj.type === 'BoundBinaryExpression' && EQUALITY_OPS.has(conj.operator)) {
                const lhs = analyzeBoundExpression(conj.left);
                const rhs = analyzeBoundExpression(conj.right);

                const safe = !lhs.hasSubquery && !lhs.hasOuterRef && !lhs.unpushable &&
                    !rhs.hasSubquery && !rhs.hasOuterRef && !rhs.unpushable &&
                    lhs.tableRefs.length > 0 && rhs.tableRefs.length > 0 &&
                    areHashKeyTypesCompatible(conj.left?.dataType, conj.right?.dataType);

                if (safe) {
                    const lhsOnlyLeft = lhs.tableRefs.every(
                        r => matchesSubtreeTable(r, leftInfo) && !matchesSubtreeTable(r, rightInfo)
                    );
                    const lhsOnlyRight = lhs.tableRefs.every(
                        r => matchesSubtreeTable(r, rightInfo) && !matchesSubtreeTable(r, leftInfo)
                    );
                    const rhsOnlyLeft = rhs.tableRefs.every(
                        r => matchesSubtreeTable(r, leftInfo) && !matchesSubtreeTable(r, rightInfo)
                    );
                    const rhsOnlyRight = rhs.tableRefs.every(
                        r => matchesSubtreeTable(r, rightInfo) && !matchesSubtreeTable(r, leftInfo)
                    );

                    if (lhsOnlyLeft && rhsOnlyRight) {
                        leftKeys.push(conj.left);
                        rightKeys.push(conj.right);
                        continue;
                    }
                    if (lhsOnlyRight && rhsOnlyLeft) {
                        leftKeys.push(conj.right);
                        rightKeys.push(conj.left);
                        continue;
                    }
                }
            }
            residuals.push(conj);
        }

        return {
            leftKeys,
            rightKeys,
            residualCondition: combineConjuncts(residuals)
        };
    }

    /**
     * Checks whether `physicalNode` naturally produces rows in ascending order of `keyExprs`
     * (all non-null values ascending), allowing MergeJoin without an extra Sort.
     *
     * @param {import('../physical-plan/index.js').PhysicalNode} physicalNode
     * @param {Array<Object>} keyExprs
     * @returns {boolean}
     */
    isNodeOrderedByKeys(physicalNode, keyExprs) {
        if (!physicalNode || !Array.isArray(keyExprs) || keyExprs.length === 0) {
            return false;
        }
        for (const expr of keyExprs) {
            if (!expr || expr.type !== 'BoundColumn' || !expr.column) {
                return false;
            }
            const exprType = expr.dataType ? String(expr.dataType).toUpperCase() : null;
            if (exprType && !COMPOSITE_PK_ORDER_TYPES.has(exprType)) {
                return false;
            }
        }

        let currentNode = physicalNode;
        while (currentNode && (currentNode.type === 'PhysicalFilter' || currentNode.type === 'PhysicalLimit')) {
            currentNode = currentNode.children[0];
        }
        if (!currentNode) {
            return false;
        }

        const matchesTableTarget = (expr, node) => {
            if (!expr.table) return true;
            const target = expr.table.toLowerCase();
            const schema = node.tableDescriptor?.schema ?? 'public';
            const allowed = new Set([
                node.tableName?.toLowerCase(),
                node.alias?.toLowerCase(),
                node.tableName ? `${schema}.${node.tableName}`.toLowerCase() : null
            ].filter(Boolean));
            return allowed.has(target);
        };

        const matchOrderedColumns = (orderedCols, eqCount, tableDescriptor) => {
            if (!orderedCols || orderedCols.length === 0) return false;
            const lowerCols = orderedCols.map(c => c.toLowerCase());
            const constCols = new Set(lowerCols.slice(0, eqCount));
            const tableCols = tableDescriptor?.columns || [];
            let nextIdx = eqCount;
            const seenNonConst = new Set();

            for (const expr of keyExprs) {
                const colName = expr.column.toLowerCase();
                if (constCols.has(colName) || seenNonConst.has(colName)) {
                    continue;
                }
                if (nextIdx >= lowerCols.length || colName !== lowerCols[nextIdx]) {
                    return false;
                }
                const colDef = tableCols.find(c => c.name.toLowerCase() === colName);
                const colType = (colDef?.dataType || expr.dataType || 'TEXT').toUpperCase();
                if (!COMPOSITE_PK_ORDER_TYPES.has(colType)) {
                    return false;
                }
                seenNonConst.add(colName);
                nextIdx++;
            }
            return true;
        };

        if (currentNode.type === 'PhysicalSeqScan') {
            if (currentNode.tableDescriptor?.hasUncommittedPk) return false;
            if (!keyExprs.every(e => matchesTableTarget(e, currentNode))) return false;
            const pkCols = typeof currentNode.tableDescriptor?.getPrimaryKeyColumns === 'function'
                ? currentNode.tableDescriptor.getPrimaryKeyColumns()
                : (currentNode.tableDescriptor?.primaryKey ? [currentNode.tableDescriptor.primaryKey] : []);
            return matchOrderedColumns(pkCols, 0, currentNode.tableDescriptor);
        }

        if (currentNode.type === 'PhysicalPkScan') {
            if (!keyExprs.every(e => matchesTableTarget(e, currentNode))) return false;
            const pkColDefs = Array.isArray(currentNode.pkColDefs) && currentNode.pkColDefs.length > 0
                ? currentNode.pkColDefs
                : (currentNode.pkColDef ? [currentNode.pkColDef] : []);
            const eqCount = currentNode.scanBounds?.eqCount ?? (currentNode.scanBounds?.exactMatch ? pkColDefs.length : 0);
            return matchOrderedColumns(pkColDefs.map(c => c.name), eqCount, currentNode.tableDescriptor);
        }

        if (currentNode.type === 'PhysicalIndexScan') {
            if (!keyExprs.every(e => matchesTableTarget(e, currentNode))) return false;
            const indexCols = currentNode.indexDescriptor?.columns || [];
            const eqCount = currentNode.scanBounds?.eqCount ?? 0;
            if (!matchOrderedColumns(indexCols, eqCount, currentNode.tableDescriptor)) {
                return false;
            }
            const isReverse = Boolean(currentNode.reverse);
            const constCols = new Set(indexCols.slice(0, eqCount).map(c => c.toLowerCase()));
            let nextIdx = eqCount;
            const seenNonConst = new Set();
            for (const expr of keyExprs) {
                const colName = expr.column.toLowerCase();
                if (constCols.has(colName) || seenNonConst.has(colName)) {
                    continue;
                }
                const colOpt = getIndexColumnOption(currentNode.indexDescriptor, nextIdx);
                const effectiveDir = isReverse
                    ? (colOpt.direction === 'ASC' ? 'DESC' : 'ASC')
                    : colOpt.direction;
                if (effectiveDir !== 'ASC') {
                    return false;
                }
                seenNonConst.add(colName);
                nextIdx++;
            }
            return true;
        }

        if (currentNode.type === 'PhysicalSort') {
            const sortExprs = currentNode.sortExpressions || [];
            if (keyExprs.length > sortExprs.length) return false;
            for (let i = 0; i < keyExprs.length; i++) {
                const s = sortExprs[i];
                if (!s || s.order === 'DESC' || s.direction === 'DESC' || s.nullsOrder === 'FIRST') return false;
                const sExpr = s.expression;
                if (!sExpr || sExpr.type !== 'BoundColumn' || !sExpr.column) return false;
                if (sExpr.column.toLowerCase() !== keyExprs[i].column.toLowerCase()) return false;
                if (sExpr.table && keyExprs[i].table && sExpr.table.toLowerCase() !== keyExprs[i].table.toLowerCase()) {
                    return false;
                }
            }
            return true;
        }

        if (currentNode.type === 'PhysicalMergeJoin' && currentNode.joinType === 'INNER') {
            const matchesKeyList = (joinKeys) => {
                if (!Array.isArray(joinKeys) || keyExprs.length > joinKeys.length) return false;
                for (let i = 0; i < keyExprs.length; i++) {
                    const jk = joinKeys[i];
                    const ke = keyExprs[i];
                    if (!jk || jk.type !== 'BoundColumn' || !jk.column) return false;
                    if (jk.column.toLowerCase() !== ke.column.toLowerCase()) return false;
                    if (jk.table && ke.table && jk.table.toLowerCase() !== ke.table.toLowerCase()) {
                        return false;
                    }
                }
                return true;
            };
            return matchesKeyList(currentNode.leftKeys) || matchesKeyList(currentNode.rightKeys);
        }

        return false;
    }

    /**
     * Checks whether a LogicalJoin node can participate in flat INNER/CROSS join
     * reordering without crossing outer-join or USING/NATURAL column-binding boundaries.
     *
     * @param {Object} node - Logical plan node
     * @returns {boolean}
     */
    _isFlattenableJoin(node) {
        if (!node || node.type !== 'LogicalJoin') return false;
        const joinType = node.joinType ? node.joinType.toUpperCase() : 'INNER';
        if (!FLATTENABLE_JOIN_TYPES.has(joinType)) return false;
        if (node.condition && NON_FLATTENABLE_COND_TYPES.has(node.condition.type)) return false;
        return true;
    }

    /**
     * Flattens a contiguous INNER/CROSS join tree into atomic leaves (base scans or outer
     * join subtrees) and collected conjunctive predicates for DP/greedy join enumeration.
     *
     * @param {import('../planner/LogicalPlan.js').LogicalNode} node - Root LogicalJoin
     * @returns {{ leaves: Array<Object>, joinPreds: Array<Object> }|null}
     */
    _flattenFlattenableJoinTree(node) {
        if (!this._isFlattenableJoin(node)) return null;

        const leaves = [];
        const joinPreds = [];

        const walk = (cur) => {
            if (this._isFlattenableJoin(cur)) {
                if (cur.condition) {
                    joinPreds.push(...splitConjunctsWithFactoring(cur.condition));
                }
                walk(cur.children[0]);
                walk(cur.children[1]);
                return;
            }
            if (cur.type === 'LogicalFilter' && this._isFlattenableJoin(cur.children[0])) {
                joinPreds.push(...splitConjunctsWithFactoring(cur.condition));
                walk(cur.children[0]);
                return;
            }
            leaves.push(cur);
        };

        walk(node);
        return { leaves, joinPreds };
    }

    /**
     * Estimates filtered row count for a leaf physical subtree used during join enumeration.
     *
     * @param {import('../physical-plan/index.js').PhysicalNode} physNode
     * @param {Array<*>|null} params
     * @returns {number}
     */
    _estimateLeafRows(physNode, params = null) {
        if (!physNode || !this.catalog) return 0;

        if (physNode.type === 'PhysicalIndexScan') {
            const schemaName = physNode.tableDescriptor?.schema ?? 'public';
            const rowCount = this.catalog.getRowCount(`${schemaName}.${physNode.tableName}`);
            return rowCount > 0 ? Math.max(1, rowCount * (physNode.estimatedSelectivity ?? 0.1)) : 0;
        }

        if (physNode.type === 'PhysicalFilter') {
            const child = physNode.children[0];
            const baseRows = this._estimateLeafRows(child, params);
            if (baseRows <= 0) return 0;

            let colStatsMap = null;
            let baseScan = child;
            while (baseScan && !baseScan.tableDescriptor && baseScan.children?.length === 1) {
                baseScan = baseScan.children[0];
            }
            if (baseScan?.tableName) {
                const schemaName = baseScan.tableDescriptor?.schema ?? 'public';
                colStatsMap = this.catalog.getColumnStats(`${schemaName}.${baseScan.tableName}`);
            }

            const simplePreds = this.extractPredicates(physNode.condition, params);
            if (simplePreds.length > 0 && colStatsMap) {
                let sel = 1.0;
                for (const pred of simplePreds) {
                    sel *= estimatePredicateSelectivity(pred, colStatsMap);
                }
                return Math.max(1, baseRows * Math.min(1.0, sel));
            }
            return Math.max(1, baseRows * 0.33);
        }

        return estimateInputRows(physNode, this.catalog);
    }

    /**
     * Optimizes a multi-way (>= 3 tables) INNER/CROSS join tree using cost-based
     * dynamic programming / greedy join ordering via `JoinEnumerator`.
     *
     * @param {Array<Object>} leaves - Atomic logical subtrees
     * @param {Array<Object>} joinPreds - Collected conjunctive predicates
     * @param {Array<*>|null} params - Optional bound query parameters
     * @returns {import('../physical-plan/index.js').PhysicalNode}
     */
    _optimizeMultiWayJoin(leaves, joinPreds, params = null, ctePhysCache = new Map(), requiredColsByScan = null) {
        const leafCount = leaves.length;
        const leafInfos = leaves.map(leaf => collectSubtreeTableInfo(leaf));
        const leafSinglePreds = Array.from({ length: leafCount }, () => []);
        const multiLeafPreds = [];
        const abovePreds = [];

        for (const condition of joinPreds) {
            const { tableRefs, hasSubquery, hasOuterRef, unpushable } = analyzeBoundExpression(condition);
            if (
                hasSubquery ||
                hasOuterRef ||
                unpushable ||
                containsVolatileFunction(condition) ||
                tableRefs.length === 0
            ) {
                abovePreds.push(condition);
                continue;
            }

            const matchedLeafIndices = new Set();
            let allRefsCovered = true;
            for (const ref of tableRefs) {
                let refMatched = false;
                for (let j = 0; j < leafCount; j++) {
                    if (matchesSubtreeTable(ref, leafInfos[j])) {
                        matchedLeafIndices.add(j);
                        refMatched = true;
                    }
                }
                if (!refMatched) {
                    allRefsCovered = false;
                    break;
                }
            }

            if (!allRefsCovered || matchedLeafIndices.size === 0) {
                abovePreds.push(condition);
            } else if (matchedLeafIndices.size === 1) {
                const [onlyLeaf] = matchedLeafIndices;
                leafSinglePreds[onlyLeaf].push(condition);
            } else {
                multiLeafPreds.push(condition);
            }
        }

        const physicalLeafDescriptors = leaves.map((leaf, idx) => {
            let logicalLeaf = leaf;
            if (leafSinglePreds[idx].length > 0) {
                if (logicalLeaf.type === 'LogicalFilter') {
                    const merged = combineConjuncts([logicalLeaf.condition, ...leafSinglePreds[idx]]);
                    logicalLeaf = new LogicalFilter(logicalLeaf.children[0], merged);
                } else {
                    logicalLeaf = new LogicalFilter(logicalLeaf, combineConjuncts(leafSinglePreds[idx]));
                }
            }

            const physLeaf = this.optimize(logicalLeaf, params, ctePhysCache, requiredColsByScan);
            this.annotatePlanCosts(physLeaf);
            const rows = this._estimateLeafRows(physLeaf, params);

            return {
                node: physLeaf,
                tableInfo: leafInfos[idx],
                rows,
                cost: physLeaf.estimatedCost || 0
            };
        });

        const { node: joinRoot, abovePreds: unplacedPreds } = enumerateJoinOrder({
            leaves: physicalLeafDescriptors,
            predicates: multiLeafPreds,
            optimizer: this,
            catalog: this.catalog
        });

        const allAbove = [...abovePreds, ...unplacedPreds];
        if (allAbove.length > 0) {
            return new PhysicalFilter(joinRoot, combineConjuncts(allAbove));
        }
        return joinRoot;
    }

    /**
     * Chooses between PhysicalMergeJoin, PhysicalHashJoin, and PhysicalNestedLoopJoin
     * using the cost model when equi-join keys are available, falling back to NestedLoopJoin
     * for non-equi joins or tiny inputs where join startup overhead exceeds nested-loop cost.
     *
     * @param {import('../planner/LogicalPlan.js').LogicalJoin} node
     * @param {import('../physical-plan/index.js').PhysicalNode[]} optimizedChildren
     * @returns {PhysicalMergeJoin|PhysicalHashJoin|PhysicalNestedLoopJoin}
     */
    optimizeJoin(node, optimizedChildren) {
        const [leftChild, rightChild] = optimizedChildren;
        const normalizedJoinType = (!node.joinType || node.joinType === 'INNER JOIN') ? 'INNER' : node.joinType;

        if (node.condition && normalizedJoinType !== 'CROSS') {
            const leftInfo = collectSubtreeTableInfo(leftChild);
            const rightInfo = collectSubtreeTableInfo(rightChild);
            const { leftKeys, rightKeys, residualCondition } = this.extractEquiJoinKeys(
                node.condition,
                leftInfo,
                rightInfo
            );

            if (leftKeys.length > 0) {
                const leftRows = estimateInputRows(leftChild, this.catalog);
                const rightRows = estimateInputRows(rightChild, this.catalog);
                const swapBuildSide = normalizedJoinType === 'INNER' && leftRows < rightRows;
                const nlCost = estimateNLJCost(leftRows, rightRows);
                const hashCost = estimateHashJoinCost(leftRows, rightRows, swapBuildSide);

                const leftOrdered = this.isNodeOrderedByKeys(leftChild, leftKeys);
                const rightOrdered = this.isNodeOrderedByKeys(rightChild, rightKeys);
                const sortMergeCost = estimateSortMergeJoinCost(leftRows, rightRows, leftOrdered, rightOrdered);

                if (sortMergeCost < nlCost && sortMergeCost <= hashCost) {
                    const mergeLeft = leftOrdered
                        ? leftChild
                        : new PhysicalSort(leftChild, leftKeys.map(k => ({ expression: k, order: 'ASC' })));
                    const mergeRight = rightOrdered
                        ? rightChild
                        : new PhysicalSort(rightChild, rightKeys.map(k => ({ expression: k, order: 'ASC' })));
                    return new PhysicalMergeJoin(
                        mergeLeft,
                        mergeRight,
                        leftKeys,
                        rightKeys,
                        normalizedJoinType,
                        residualCondition
                    );
                }

                if (hashCost < nlCost) {
                    return new PhysicalHashJoin(
                        leftChild,
                        rightChild,
                        leftKeys,
                        rightKeys,
                        normalizedJoinType,
                        residualCondition,
                        swapBuildSide
                    );
                }
            }
        }

        return new PhysicalNestedLoopJoin(
            leftChild,
            rightChild,
            node.condition,
            node.joinType
        );
    }

    /**
     * Build a PhysicalFilter over PhysicalVirtualScan, extracting equality
     * predicate hints for O(1) schema/table/OID pruning when possible.
     *
     * @param {Object} condition - Filter condition
     * @param {Object} scanNode - LogicalVirtualScan node
     * @param {Array<*>|null} [params=null] - Optional bound query parameters
     * @returns {PhysicalFilter}
     */
    _optimizeVirtualFilterScan(condition, scanNode, params = null) {
        const hints = {};
        if (!this.hasTopLevelOr(condition)) {
            const predicates = this.extractPredicates(condition, params);
            for (const pred of predicates) {
                if (pred.operator === 'EQ' && pred.column && !pred.isParameter && pred.value !== undefined) {
                    hints[pred.column.toLowerCase()] = pred.value;
                }
            }
        }
        const virtualScan = new PhysicalVirtualScan(scanNode.tableName, scanNode.alias, scanNode.tableDescriptor, hints);
        return new PhysicalFilter(virtualScan, condition);
    }

    /**
     * Cost-based filter+scan optimization. Enumerates SeqScan and IndexScan
     * alternatives and picks the lowest-cost candidate.
     *
     * @param {Object} condition - Filter condition
     * @param {Object} scanNode - LogicalScan node
     * @param {Array<*>|null} [params=null] - Optional bound query parameters
     * @returns {import('../physical-plan/index.js').PhysicalNode}
     */
    _costBasedFilterScan(condition, scanNode, params = null, requiredColumns = null, desiredOrder = null) {
        const candidates = enumerateFilterScanPlans(
            condition, scanNode, this.catalog,
            (idxDesc, preds, tblDesc, cond) => this.matchIndexToPredicates(idxDesc, preds, tblDesc, cond, params),
            (cond) => this.extractPredicates(cond, params),
            this.buildResidualCondition.bind(this),
            this.hasTopLevelOr.bind(this),
            (expr) => this.classifyPredicate(expr, params),
            0,
            requiredColumns,
            desiredOrder,
            (candNode, sortExprs) => this._canSatisfySortForwardOrReverse(candNode, sortExprs)
        );

        // First candidate is the lowest cost (array is pre-sorted)
        return candidates[0].node;
    }

    /**
     * Build the effective output ordering specification for an index scan descriptor,
     * accounting for forward vs reverse scan direction, leading constant columns, and
     * legacy v1 vs v2 null storage ordering.
     *
     * @param {Object} indexDescriptor - Catalog IndexDescriptor
     * @param {Object} [options={}]
     * @param {boolean} [options.reverse=false] - Whether the index is scanned in reverse
     * @param {number} [options.eqCount=0] - Number of leading equality-bound columns
     * @param {number} [options.boundColCount=0] - Number of leading equality/range/IN-bound columns
     * @param {Object|null} [options.tableDescriptor=null] - Owning TableDescriptor
     * @returns {{ columns: Array<{ columnName: string, direction: 'ASC'|'DESC', nullsOrder: 'FIRST'|'LAST', isConstant: boolean, nullsGuaranteedAbsent: boolean }> }}
     */
    getScanOrderSpec(indexDescriptor, options = {}) {
        const {
            reverse = false,
            eqCount = 0,
            boundColCount = 0,
            tableDescriptor = null
        } = options;
        const tableCols = tableDescriptor?.columns || [];
        const indexColumns = indexDescriptor?.columns || [];
        const columns = indexColumns.map((colName, i) => {
            const colOpt = getIndexColumnOption(indexDescriptor, i);
            const direction = reverse
                ? (colOpt.direction === 'ASC' ? 'DESC' : 'ASC')
                : colOpt.direction;
            const nullsOrder = reverse
                ? (colOpt.effectiveStorageNullsOrder === 'FIRST' ? 'LAST' : 'FIRST')
                : colOpt.effectiveStorageNullsOrder;
            const colDef = colName ? tableCols.find(c => c.name.toLowerCase() === colName.toLowerCase()) : null;
            return {
                columnName: colName,
                direction,
                nullsOrder,
                isConstant: i < eqCount,
                nullsGuaranteedAbsent: i < boundColCount || Boolean(colDef?.notNull || colDef?.primaryKey)
            };
        });
        return { columns };
    }

    /**
     * Collect lowercase column names guaranteed to be non-null by top-level AND conjuncts
     * (e.g. `col IS NOT NULL` or non-null comparison predicates) in `condition`.
     *
     * @param {Object|null} condition
     * @param {Set<string>} outCols
     */
    _collectNonNullFilterCols(condition, outCols) {
        if (!condition) return;
        for (const conj of splitAndConjuncts(condition)) {
            if (conj.type === 'BoundIsNullExpression' && conj.isNot && conj.left?.type === 'BoundColumn' && conj.left.column) {
                outCols.add(conj.left.column.toLowerCase());
                continue;
            }
            const pred = this.classifyPredicate(conj, null);
            if (pred && pred.operator !== 'IS_NULL' && pred.column) {
                outCols.add(pred.column.toLowerCase());
            }
        }
    }

    /**
     * Check whether `physicalIndexScan` matches `sortExpressions` in its current scan direction
     * or (when `allowReverse` is true) by reversing the index scan.
     *
     * @param {PhysicalIndexScan} physicalIndexScan
     * @param {Array<Object>} sortExpressions
     * @param {Object} [options={}]
     * @param {boolean} [options.allowReverse=false]
     * @param {Set<string>|null} [options.extraNonNullCols=null]
     * @returns {{ matched: boolean, reverse: boolean }}
     */
    _matchIndexSortOrder(physicalIndexScan, sortExpressions, options = {}) {
        const { allowReverse = false, extraNonNullCols = null } = options;
        const indexDescriptor = physicalIndexScan?.indexDescriptor;
        const indexColumns = indexDescriptor?.columns || [];
        if (!indexDescriptor || !Array.isArray(sortExpressions) || sortExpressions.length === 0) {
            return { matched: false, reverse: false };
        }

        const schema = physicalIndexScan.tableDescriptor?.schema ?? 'public';
        const allowedTables = new Set([
            physicalIndexScan.tableName?.toLowerCase(),
            physicalIndexScan.alias?.toLowerCase(),
            physicalIndexScan.tableName ? `${schema}.${physicalIndexScan.tableName}`.toLowerCase() : null
        ].filter(Boolean));

        for (const sortExpr of sortExpressions) {
            if (!sortExpr.expression || sortExpr.expression.type !== 'BoundColumn' || !sortExpr.expression.column) {
                return { matched: false, reverse: false };
            }
            if (sortExpr.expression.table && !allowedTables.has(sortExpr.expression.table.toLowerCase())) {
                return { matched: false, reverse: false };
            }
        }

        const scanBounds = physicalIndexScan.scanBounds || {};
        const eqCount = scanBounds.eqCount ?? 0;
        const boundColCount = scanBounds.isInScan
            ? (eqCount + 1)
            : Math.max(
                scanBounds.startValues?.length || 0,
                scanBounds.endValues?.length || 0
            );

        const tryDirection = (reverseFlag) => {
            const spec = this.getScanOrderSpec(indexDescriptor, {
                reverse: reverseFlag,
                eqCount,
                boundColCount,
                tableDescriptor: physicalIndexScan.tableDescriptor
            });
            const constCols = new Set(
                spec.columns.filter(c => c.isConstant && c.columnName).map(c => c.columnName.toLowerCase())
            );
            let nextIdx = eqCount;
            const seenNonConst = new Set();

            for (const sortExpr of sortExpressions) {
                const colName = sortExpr.expression.column.toLowerCase();
                if (constCols.has(colName) || seenNonConst.has(colName)) {
                    continue;
                }
                if (nextIdx >= indexColumns.length || !spec.columns[nextIdx]?.columnName || colName !== spec.columns[nextIdx].columnName.toLowerCase()) {
                    return false;
                }
                const reqDir = (sortExpr.direction || sortExpr.order || 'ASC').toUpperCase();
                const reqNulls = sortExpr.nullsOrder
                    ? sortExpr.nullsOrder.toUpperCase()
                    : (reqDir === 'DESC' ? 'FIRST' : 'LAST');

                const specCol = spec.columns[nextIdx];
                if (specCol.direction !== reqDir) {
                    return false;
                }
                const noNulls = specCol.nullsGuaranteedAbsent || Boolean(extraNonNullCols?.has(colName));
                if (!noNulls && specCol.nullsOrder !== reqNulls) {
                    return false;
                }
                seenNonConst.add(colName);
                nextIdx++;
            }
            return true;
        };

        const curReverse = Boolean(physicalIndexScan.reverse);
        if (tryDirection(curReverse)) {
            return { matched: true, reverse: curReverse };
        }
        if (allowReverse && !curReverse && tryDirection(true)) {
            return { matched: true, reverse: true };
        }
        return { matched: false, reverse: false };
    }

    _canSatisfySortForwardOrReverse(physicalNode, sortExpressions) {
        if (this.canEliminateSort(physicalNode, sortExpressions)) {
            return true;
        }
        let currentNode = physicalNode;
        const extraNonNullCols = new Set();
        while (currentNode && (currentNode.type === 'PhysicalProject' || currentNode.type === 'PhysicalFilter')) {
            if (currentNode.type === 'PhysicalFilter') {
                this._collectNonNullFilterCols(currentNode.condition, extraNonNullCols);
            }
            currentNode = currentNode.children[0];
        }
        if (currentNode?.type === 'PhysicalIndexScan') {
            return this._matchIndexSortOrder(currentNode, sortExpressions, {
                allowReverse: true,
                extraNonNullCols
            }).matched;
        }
        return false;
    }

    _tryEnableReverseIndexScan(physicalNode, sortExpressions) {
        if (!physicalNode || !Array.isArray(sortExpressions) || sortExpressions.length === 0) {
            return false;
        }
        let currentNode = physicalNode;
        const extraNonNullCols = new Set();
        // Never flip scan direction across PhysicalLimit or PhysicalDistinctOn, since those depend on the prefix rows.
        while (currentNode && (currentNode.type === 'PhysicalProject' || currentNode.type === 'PhysicalFilter')) {
            if (currentNode.type === 'PhysicalFilter') {
                this._collectNonNullFilterCols(currentNode.condition, extraNonNullCols);
            }
            currentNode = currentNode.children[0];
        }
        if (currentNode?.type === 'PhysicalIndexScan' && !currentNode.reverse) {
            const match = this._matchIndexSortOrder(currentNode, sortExpressions, {
                allowReverse: true,
                extraNonNullCols
            });
            if (match.matched && match.reverse) {
                currentNode.reverse = true;
                return true;
            }
        }
        return false;
    }

    /**
     * Checks if a sort operation can be eliminated because the underlying index scan
     * already provides the requested ordering.
     *
     * @param {import('../physical-plan/index.js').PhysicalNode} physicalNode
     * @param {Array} sortExpressions
     * @returns {boolean}
     */
    canEliminateSort(physicalNode, sortExpressions) {
        if (!physicalNode || !Array.isArray(sortExpressions) || sortExpressions.length === 0) {
            return false;
        }

        // Traverse down through operations that don't change row ordering
        let currentNode = physicalNode;
        const extraNonNullCols = new Set();
        while (currentNode && ['PhysicalProject', 'PhysicalFilter', 'PhysicalLimit', 'PhysicalDistinctOn', 'PhysicalWindowAgg'].includes(currentNode.type)) {
            if (currentNode.type === 'PhysicalFilter') {
                this._collectNonNullFilterCols(currentNode.condition, extraNonNullCols);
            }
            currentNode = currentNode.children[0];
        }

        if (!currentNode) {
            return false;
        }

        if (currentNode.type === 'PhysicalSort') {
            const provided = currentNode.sortExpressions || [];
            if (sortExpressions.length > provided.length) {
                return false;
            }
            for (let i = 0; i < sortExpressions.length; i++) {
                const req = sortExpressions[i];
                const prov = provided[i];
                if (!req || !prov) return false;
                if (typeof req.columnIndex === 'number' || typeof prov.columnIndex === 'number') {
                    return false;
                }
                if (!req.isResolvedExpression && (req.expression?.type === 'LITERAL' || req.expression?.type === 'BoundLiteral') && typeof req.expression?.value === 'number') {
                    return false;
                }
                const reqDir = (req.direction || req.order || 'ASC').toUpperCase();
                const provDir = (prov.direction || prov.order || 'ASC').toUpperCase();
                if (reqDir !== provDir) return false;
                const reqNulls = (req.nullsOrder || (reqDir === 'DESC' ? 'FIRST' : 'LAST')).toUpperCase();
                const provNulls = (prov.nullsOrder || (provDir === 'DESC' ? 'FIRST' : 'LAST')).toUpperCase();
                if (reqNulls !== provNulls) return false;
                if (canonicalizeExprNode(req.expression) !== canonicalizeExprNode(prov.expression)) {
                    return false;
                }
            }
            return true;
        }

        if (currentNode.type === 'PhysicalPkScan') {
            for (const sortExpr of sortExpressions) {
                if (sortExpr.order === 'DESC' || sortExpr.direction === 'DESC') {
                    return false;
                }
                if (!sortExpr.expression || sortExpr.expression.type !== 'BoundColumn' || !sortExpr.expression.column) {
                    return false;
                }
            }

            const pkColDefs = Array.isArray(currentNode.pkColDefs) && currentNode.pkColDefs.length > 0
                ? currentNode.pkColDefs
                : (currentNode.pkColDef ? [currentNode.pkColDef] : []);
            if (pkColDefs.length === 0) {
                return false;
            }

            const pkColNames = pkColDefs.map(c => c.name.toLowerCase());
            const eqCount = currentNode.scanBounds?.eqCount ?? (currentNode.scanBounds?.exactMatch ? pkColDefs.length : 0);
            const constCols = new Set(pkColNames.slice(0, eqCount));
            const allowedOrderTypes = pkColDefs.length === 1 ? SINGLE_PK_ORDER_TYPES : COMPOSITE_PK_ORDER_TYPES;

            // Leading PK columns pinned by equality predicates have a single value across all
            // output rows, so remaining output rows are already ordered by pkCols[eqCount..].
            let nextPkIdx = eqCount;
            const seenNonConst = new Set();
            for (const sortExpr of sortExpressions) {
                const colName = sortExpr.expression.column.toLowerCase();
                if (constCols.has(colName) || seenNonConst.has(colName)) {
                    continue;
                }
                if (nextPkIdx >= pkColNames.length || colName !== pkColNames[nextPkIdx]) {
                    return false;
                }
                const pkType = (pkColDefs[nextPkIdx].dataType || 'TEXT').toUpperCase();
                if (!allowedOrderTypes.has(pkType)) {
                    return false;
                }
                seenNonConst.add(colName);
                nextPkIdx++;
            }

            return true;
        }

        if (currentNode.type === 'PhysicalMergeJoin' && currentNode.joinType === 'INNER') {
            for (const sortExpr of sortExpressions) {
                if (sortExpr.order === 'DESC' || sortExpr.direction === 'DESC') {
                    return false;
                }
                if (!sortExpr.expression || sortExpr.expression.type !== 'BoundColumn' || !sortExpr.expression.column) {
                    return false;
                }
            }
            const matchesJoinKeys = (joinKeys) => {
                if (!Array.isArray(joinKeys) || sortExpressions.length > joinKeys.length) return false;
                for (let i = 0; i < sortExpressions.length; i++) {
                    const se = sortExpressions[i].expression;
                    const jk = joinKeys[i];
                    if (!jk || jk.type !== 'BoundColumn' || !jk.column) return false;
                    if (se.column.toLowerCase() !== jk.column.toLowerCase()) return false;
                    if (se.table && jk.table && se.table.toLowerCase() !== jk.table.toLowerCase()) return false;
                }
                return true;
            };
            return matchesJoinKeys(currentNode.leftKeys) || matchesJoinKeys(currentNode.rightKeys);
        }

        if (currentNode.type !== 'PhysicalIndexScan') {
            return false;
        }

        return this._matchIndexSortOrder(currentNode, sortExpressions, {
            allowReverse: false,
            extraNonNullCols
        }).matched;
    }

    /**
     * Attempts to push down LIMIT and OFFSET values to the underlying scan nodes.
     *
     * @param {import('../physical-plan/index.js').PhysicalNode} physicalNode
     * @param {*} limitExpr
     * @param {*} offsetExpr
     */
    pushLimitDown(physicalNode, limitExpr, offsetExpr) {
        if (!physicalNode) return;

        let currentNode = physicalNode;
        while (currentNode && ['PhysicalProject'].includes(currentNode.type)) {
            currentNode = currentNode.children[0];
        }

        // Never push LIMIT/OFFSET past LockRows so SKIP LOCKED and EvalPlanQual
        // can continue scanning past skipped rows to satisfy the requested limit.
        if (!currentNode || currentNode.type === 'PhysicalLockRows') {
            return;
        }

        if (
            currentNode.type === 'PhysicalSeqScan' ||
            currentNode.type === 'PhysicalIndexScan' ||
            currentNode.type === 'PhysicalBitmapOrScan' ||
            currentNode.type === 'PhysicalPkScan' ||
            currentNode.type === 'PhysicalVirtualScan'
        ) {
            currentNode.limitExpr = limitExpr;
            currentNode.offsetExpr = offsetExpr;
        }
    }

    /**
     * Flattens AND-conjunctions into a list of simple comparison predicates.
     * Each predicate: { column, operator, value, normalizedOp, original }
     *
     * @param {Object} condition
     * @param {Array<*>|null} [params=null] - Optional bound query parameters
     * @returns {Array}
     */
    extractPredicates(condition, params = null) {
        const results = [];
        this._extractPredicatesRecursive(condition, results, params);
        return results;
    }

    _extractPredicatesRecursive(expr, results, params = null) {
        if (!expr) return;

        if (expr.type === 'BoundBinaryExpression' &&
            (expr.operator === 'AND')) {
            this._extractPredicatesRecursive(expr.left, results, params);
            this._extractPredicatesRecursive(expr.right, results, params);
            return;
        }

        const pred = this.classifyPredicate(expr, params);
        if (pred) {
            results.push(pred);
        }
    }

    /**
     * Classifies a bound predicate expression into an indexable predicate descriptor.
     * Supports equality (`=`), range (`<`, `<=`, `>`, `>=`), `BETWEEN`, `IN (...)`,
     * prefix `LIKE 'abc%'`, and `IS NULL`.
     *
     * @param {Object} expr
     * @param {Array<*>|null} [params=null] - Optional bound query parameters
     * @returns {Object|null}
     */
    classifyPredicate(expr, params = null) {
        if (!expr) return null;

        if (expr.type === 'BoundIsNullExpression') {
            if (expr.isNot || !expr.left) {
                return null;
            }
            if (expr.left.type === 'BoundColumn') {
                return {
                    column: expr.left.column,
                    table: expr.left.table,
                    operator: 'IS_NULL',
                    value: null,
                    valueNode: null,
                    isParameter: false,
                    original: expr
                };
            }
            if (!containsVolatileFunction(expr.left)) {
                return {
                    column: null,
                    exprNode: expr.left,
                    operator: 'IS_NULL',
                    value: null,
                    valueNode: null,
                    isParameter: false,
                    original: expr
                };
            }
            return null;
        }

        if (expr.type === 'BoundBetweenExpression') {
            if (expr.negated || !expr.left) {
                return null;
            }
            if (!isIndexConstNode(expr.lowerBound) || !isIndexConstNode(expr.upperBound)) {
                return null;
            }
            const low = resolveIndexConstNode(expr.lowerBound, params);
            const high = resolveIndexConstNode(expr.upperBound, params);
            if (low.isNull || high.isNull) {
                return null;
            }
            if (expr.left.type === 'BoundColumn') {
                return {
                    column: expr.left.column,
                    table: expr.left.table,
                    operator: 'BETWEEN',
                    lowerValue: low.value,
                    upperValue: high.value,
                    lowerNode: expr.lowerBound,
                    upperNode: expr.upperBound,
                    isParameter: low.isParameter || high.isParameter,
                    original: expr
                };
            }
            if (!containsVolatileFunction(expr.left)) {
                return {
                    column: null,
                    exprNode: expr.left,
                    operator: 'BETWEEN',
                    lowerValue: low.value,
                    upperValue: high.value,
                    lowerNode: expr.lowerBound,
                    upperNode: expr.upperBound,
                    isParameter: low.isParameter || high.isParameter,
                    original: expr
                };
            }
            return null;
        }

        if (expr.type === 'BoundInListExpression') {
            if (expr.negated || !expr.left) {
                return null;
            }
            if (!Array.isArray(expr.values) || expr.values.length === 0) {
                return null;
            }
            const resolvedValues = [];
            const valueNodes = [];
            let hasParam = false;
            for (const item of expr.values) {
                if (!isIndexConstNode(item)) {
                    return null;
                }
                const res = resolveIndexConstNode(item, params);
                // SQL NULL items inside IN (...) can never evaluate to TRUE and are safely skipped.
                if (res.isNull) {
                    continue;
                }
                resolvedValues.push(res.value);
                valueNodes.push(item);
                if (res.isParameter) {
                    hasParam = true;
                }
            }
            if (resolvedValues.length === 0) {
                return null;
            }
            if (expr.left.type === 'BoundColumn') {
                return {
                    column: expr.left.column,
                    table: expr.left.table,
                    operator: 'IN',
                    values: resolvedValues,
                    valueNodes,
                    isParameter: hasParam,
                    original: expr
                };
            }
            if (!containsVolatileFunction(expr.left)) {
                return {
                    column: null,
                    exprNode: expr.left,
                    operator: 'IN',
                    values: resolvedValues,
                    valueNodes,
                    isParameter: hasParam,
                    original: expr
                };
            }
            return null;
        }

        if (expr.type !== 'BoundBinaryExpression') {
            return null;
        }

        const { left, right, operator } = expr;

        // Prefix LIKE 'abc%' (escape-safe, case-sensitive binary order only; ILIKE/NOT_LIKE excluded)
        if (operator === 'LIKE') {
            if (expr.escape || !left || !isIndexConstNode(right)) {
                return null;
            }
            const resolved = resolveIndexConstNode(right, params);
            if (resolved.isNull || resolved.isParameter || typeof resolved.value !== 'string') {
                return null;
            }
            const bounds = extractLikePrefixBounds(resolved.value, null);
            if (!bounds) {
                return null;
            }
            if (left.type === 'BoundColumn') {
                return {
                    column: left.column,
                    table: left.table,
                    operator: 'LIKE_PREFIX',
                    prefix: bounds.prefix,
                    nextPrefix: bounds.nextPrefix,
                    hasWildcard: bounds.hasWildcard,
                    value: resolved.value,
                    valueNode: right,
                    isParameter: false,
                    original: expr
                };
            }
            if (!containsVolatileFunction(left)) {
                return {
                    column: null,
                    exprNode: left,
                    operator: 'LIKE_PREFIX',
                    prefix: bounds.prefix,
                    nextPrefix: bounds.nextPrefix,
                    hasWildcard: bounds.hasWildcard,
                    value: resolved.value,
                    valueNode: right,
                    isParameter: false,
                    original: expr
                };
            }
            return null;
        }

        let column = null;
        let exprTarget = null;
        let valueNode = null;
        let normalizedOp = operator;
        let flipped = false;

        if (left.type === 'BoundColumn' && isIndexConstNode(right)) {
            column = left;
            valueNode = right;
        } else if (isIndexConstNode(left) && right.type === 'BoundColumn') {
            column = right;
            valueNode = left;
            flipped = true;
        } else if (left && !isIndexConstNode(left) && !containsVolatileFunction(left) && isIndexConstNode(right)) {
            exprTarget = left;
            valueNode = right;
        } else if (isIndexConstNode(left) && right && !isIndexConstNode(right) && !containsVolatileFunction(right)) {
            exprTarget = right;
            valueNode = left;
            flipped = true;
        } else {
            return null;
        }

        const resolved = resolveIndexConstNode(valueNode, params);
        // SQL comparisons with NULL always yield UNKNOWN, so they must not become index scan bounds.
        if (resolved.isNull) {
            return null;
        }

        if (EQUALITY_OPS.has(operator)) {
            normalizedOp = 'EQ';
        } else if (RANGE_OPS.has(operator)) {
            normalizedOp = RANGE_OPS.get(operator);
            // Flip the comparison direction when the literal was on the left
            // e.g. `5 < col` → `col > 5`
            if (flipped) {
                const flipMap = { GT: 'LT', LT: 'GT', GTE: 'LTE', LTE: 'GTE' };
                normalizedOp = flipMap[normalizedOp];
            }
        } else {
            return null;
        }

        return {
            column: column ? column.column : null,
            table: column ? column.table : null,
            ...(exprTarget && { exprNode: exprTarget }),
            operator: normalizedOp,
            value: resolved.value,
            valueNode,
            isParameter: resolved.isParameter,
            original: expr
        };
    }

    /**
     * @param {Object} condition
     * @returns {boolean}
     */
    hasTopLevelOr(condition) {
        if (!condition) return false;
        if (condition.type === 'BoundBinaryExpression' && condition.operator === 'OR') {
            return true;
        }
        return false;
    }

    /**
     * Checks whether a predicate literal can be faithfully encoded for an index column
     * without truncation or overflow (e.g. rejects fractional/out-of-range literals on integer columns).
     *
     * @param {*} value - Literal value from predicate
     * @param {Object} colDef - Column definition with dataType
     * @param {Object|null} [valueNode=null] - Original bound literal/parameter AST node
     * @returns {boolean}
     */
    _isValueIndexableForColumn(value, colDef, valueNode = null) {
        if (value === null || value === undefined) return false;

        if (typeof value === 'object' && value.type === 'BoundParameter') {
            if (!value.dataType || value.dataType === 'UNKNOWN') return true;
            if (TypeSystem.isTemporal(colDef?.dataType)) {
                return colDef.dataType.toUpperCase() === value.dataType.toUpperCase();
            }
            return TypeSystem.isCompatible(colDef?.dataType || 'TEXT', value.dataType);
        }

        const dataType = (colDef?.dataType || 'TEXT').toUpperCase();
        if (TypeSystem.isTemporal(dataType)) {
            const runtimeTemporalType = getTemporalType(value);
            if (runtimeTemporalType && runtimeTemporalType !== dataType) {
                return false;
            }
            const nodeType = valueNode?.dataType ? valueNode.dataType.toUpperCase() : null;
            if (nodeType && TypeSystem.isTemporal(nodeType) && nodeType !== dataType) {
                return false;
            }
        }
        switch (dataType) {
            case 'SMALLINT':
                if (typeof value === 'bigint') return value >= -32768n && value <= 32767n;
                return typeof value === 'number' && Number.isInteger(value) && value >= -32768 && value <= 32767;
            case 'INTEGER':
            case 'INT':
                if (typeof value === 'bigint') return value >= -2147483648n && value <= 2147483647n;
                return typeof value === 'number' && Number.isInteger(value) && value >= -2147483648 && value <= 2147483647;
            case 'BIGINT':
                if (typeof value === 'bigint') {
                    return value >= -9223372036854775808n && value <= 9223372036854775807n;
                }
                return typeof value === 'number' && Number.isSafeInteger(value);
            case 'BOOLEAN':
                return typeof value === 'boolean';
            default:
                return true;
        }
    }

    /**
     * Scores an index against a set of predicates and builds scan bounds.
     * Only considers the leading prefix of index columns that have predicates.
     *
     * @param {Object} indexDesc
     * @param {Array} predicates
     * @param {Object} tableDescriptor
     * @returns {Object|null}
     */
    matchIndexToPredicates(indexDesc, predicates, tableDescriptor, fullCondition = null, params = null) {
        const indexColumns = indexDesc.columns;
        const isPk = indexDesc.name === '__pk__';
        if (!isPk && indexDesc.whereClause?.bound) {
            if (!doesConditionImplyIndexPredicate(fullCondition, indexDesc.whereClause.bound, params)) {
                return null;
            }
        }
        const coveredPredicates = [];
        const exactPredicates = [];
        const pkExactPredicates = [];
        const startValues = [];
        const endValues = [];
        const startColumnDefs = [];
        const endColumnDefs = [];
        let exactMatch = true;
        let eqCount = 0;
        let startInclusive = true;
        let endInclusive = true;
        let excludeNulls = false;
        let hasIsNull = false;

        for (let i = 0; i < indexColumns.length; i++) {
            const rawIdxCol = indexColumns[i];
            let matching;
            let colDef;
            if (rawIdxCol !== null && rawIdxCol !== undefined) {
                const idxCol = rawIdxCol.toLowerCase();
                matching = predicates.filter(p => p.column && p.column.toLowerCase() === idxCol);
                colDef = tableDescriptor?.columns?.find(
                    c => c.name.toLowerCase() === idxCol
                );
            } else {
                const exprSlot = indexDesc.expressions?.[i];
                if (!exprSlot?.bound) break;
                matching = predicates.filter(p => p.exprNode && areBoundExpressionsEquivalentForTable(p.exprNode, exprSlot.bound));
                colDef = {
                    name: exprSlot.sql || `expr_${i}`,
                    dataType: exprSlot.dataType || 'TEXT',
                    ...(Array.isArray(exprSlot.enumLabels) ? { enumLabels: exprSlot.enumLabels, enumOid: exprSlot.enumOid ?? null } : {})
                };
            }

            if (matching.length === 0 || !colDef) break;

            const eqPred = matching.find(p => p.operator === 'EQ' && this._isValueIndexableForColumn(p.value, colDef, p.valueNode));
            if (eqPred) {
                startValues.push(eqPred.value);
                endValues.push(eqPred.value);
                startColumnDefs.push(colDef);
                endColumnDefs.push(colDef);
                coveredPredicates.push(eqPred);
                exactPredicates.push(eqPred);
                pkExactPredicates.push(eqPred);
                eqCount++;
                continue;
            }

            // Secondary indexes encode NULL with NULL_TAG ('!'), enabling exact IS NULL probes.
            if (!isPk) {
                const isNullPred = matching.find(p => p.operator === 'IS_NULL');
                if (isNullPred) {
                    startValues.push(null);
                    endValues.push(null);
                    startColumnDefs.push(colDef);
                    endColumnDefs.push(colDef);
                    coveredPredicates.push(isNullPred);
                    exactPredicates.push(isNullPred);
                    hasIsNull = true;
                    eqCount++;
                    continue;
                }
            }

            // Multi-point IN (...) probe on the next index column
            const inPred = matching.find(p =>
                p.operator === 'IN' &&
                Array.isArray(p.values) &&
                p.values.length > 0 &&
                p.values.every((v, idx) => this._isValueIndexableForColumn(v, colDef, p.valueNodes?.[idx]))
            );
            if (inPred) {
                coveredPredicates.push(inPred);
                pkExactPredicates.push(inPred);
                if (!inPred.isParameter) {
                    exactPredicates.push(inPred);
                }
                const inFullExact = (eqCount + 1) === indexColumns.length;
                return {
                    indexDescriptor: indexDesc,
                    score: coveredPredicates.length,
                    isUnique: false,
                    coveredPredicates,
                    exactPredicates,
                    pkExactPredicates,
                    scanBounds: {
                        isInScan: true,
                        prefixValues: startValues,
                        prefixColumnDefs: startColumnDefs,
                        inValues: inPred.values,
                        inColumnDef: colDef,
                        inFullExact,
                        exactMatch: false,
                        eqCount,
                        hasIsNull
                    }
                };
            }

            // BETWEEN low AND high -> [low, high] inclusive range bounds
            const betweenPred = matching.find(p =>
                p.operator === 'BETWEEN' &&
                this._isValueIndexableForColumn(p.lowerValue, colDef, p.lowerNode) &&
                this._isValueIndexableForColumn(p.upperValue, colDef, p.upperNode)
            );
            if (betweenPred) {
                exactMatch = false;
                excludeNulls = true;
                startValues.push(betweenPred.lowerValue);
                startColumnDefs.push(colDef);
                startInclusive = true;
                endValues.push(betweenPred.upperValue);
                endColumnDefs.push(colDef);
                endInclusive = true;
                coveredPredicates.push(betweenPred);
                pkExactPredicates.push(betweenPred);
                break;
            }

            const gtPred = matching.find(p => (p.operator === 'GT' || p.operator === 'GTE') && this._isValueIndexableForColumn(p.value, colDef, p.valueNode));
            const ltPred = matching.find(p => (p.operator === 'LT' || p.operator === 'LTE') && this._isValueIndexableForColumn(p.value, colDef, p.valueNode));

            if (gtPred || ltPred) {
                exactMatch = false;
                excludeNulls = true;
                if (gtPred) {
                    startValues.push(gtPred.value);
                    startColumnDefs.push(colDef);
                    startInclusive = gtPred.operator === 'GTE';
                    coveredPredicates.push(gtPred);
                    pkExactPredicates.push(gtPred);
                }
                if (ltPred) {
                    endValues.push(ltPred.value);
                    endColumnDefs.push(colDef);
                    endInclusive = ltPred.operator === 'LTE';
                    coveredPredicates.push(ltPred);
                    pkExactPredicates.push(ltPred);
                }
                break;
            }

            // Prefix LIKE 'abc%' -> [prefix, nextPrefix) range bounds (residual LIKE always kept)
            const colTypeUpper = (colDef.dataType || 'TEXT').toUpperCase();
            if (LIKE_PREFIX_TEXT_TYPES.has(colTypeUpper)) {
                const likePred = matching.find(p => p.operator === 'LIKE_PREFIX');
                if (likePred) {
                    exactMatch = false;
                    excludeNulls = true;
                    startValues.push(likePred.prefix);
                    startColumnDefs.push(colDef);
                    startInclusive = true;
                    if (likePred.nextPrefix !== null) {
                        endValues.push(likePred.nextPrefix);
                        endColumnDefs.push(colDef);
                        endInclusive = false;
                    }
                    coveredPredicates.push(likePred);
                    break;
                }
            }

            break;
        }

        if (coveredPredicates.length === 0) return null;

        // A match is exact/unique only when every column in the key has a non-NULL equality predicate
        const isFullExactMatch = exactMatch && eqCount === indexColumns.length;

        return {
            indexDescriptor: indexDesc,
            score: coveredPredicates.length,
            isUnique: Boolean(indexDesc.unique && isFullExactMatch && !hasIsNull),
            coveredPredicates,
            exactPredicates,
            pkExactPredicates,
            scanBounds: {
                startValues,
                endValues,
                startColumnDefs,
                endColumnDefs,
                exactMatch: isFullExactMatch,
                eqCount,
                startInclusive,
                endInclusive,
                excludeNulls,
                hasIsNull
            }
        };
    }

    /**
     * Rebuilds a filter condition from the parts of the original condition
     * that are NOT covered by the index scan (the residual).
     *
     * @param {Object} originalCondition
     * @param {Array} coveredPredicates
     * @returns {Object|null}
     */
    buildResidualCondition(originalCondition, coveredPredicates) {
        const coveredSet = new Set(coveredPredicates.map(p => p.original));
        return this._removePredicates(originalCondition, coveredSet);
    }

    _removePredicates(expr, coveredSet) {
        if (!expr) return null;
        if (coveredSet.has(expr)) return null;

        if (expr.type === 'BoundBinaryExpression' && expr.operator === 'AND') {
            const left = this._removePredicates(expr.left, coveredSet);
            const right = this._removePredicates(expr.right, coveredSet);

            if (!left && !right) return null;
            if (!left) return right;
            if (!right) return left;
            return { ...expr, left, right };
        }

        return expr;
    }
}
