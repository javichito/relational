import {
    PhysicalSeqScan,
    PhysicalVirtualScan,
    PhysicalDerivedScan,
    PhysicalTableFunctionScan,
    PhysicalFilter,
    PhysicalProject,
    PhysicalNestedLoopJoin,
    PhysicalHashJoin,
    PhysicalMergeJoin,
    PhysicalSort,
    PhysicalLimit,
    PhysicalAggregate,
    PhysicalDistinct,
    PhysicalDistinctOn,
    PhysicalLockRows,
    PhysicalUpdate,
    PhysicalDelete,
    PhysicalSetOperation
} from '../physical-plan/index.js';

import { LogicalFilter } from '../planner/LogicalPlan.js';
import { enumerateFilterScanPlans } from './PlanEnumerator.js';
import { enumerateJoinOrder } from './JoinEnumerator.js';
import { estimatePredicateSelectivity } from './SelectivityEstimator.js';
import {
    annotateCosts,
    estimateNLJCost,
    estimateHashJoinCost,
    estimateMergeJoinCost,
    estimateInputRows
} from './CostModel.js';
import {
    analyzeBoundExpression,
    collectSubtreeTableInfo,
    matchesSubtreeTable,
    combineConjuncts,
    containsVolatileFunction,
    splitConjunctsWithFactoring
} from './PredicatePushdown.js';
import { resolveParameterValue } from '../../execution-engine/ParameterUtils.js';
import { getTemporalType } from '../../execution-engine/ValueUtils.js';
import * as TypeSystem from '../binder/TypeSystem.js';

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

/**
 * Checks whether two bound expression data types share the same hash-equality
 * domain so canonical hash keys match runtime `evaluateExpression` semantics.
 *
 * @param {string|undefined} leftType
 * @param {string|undefined} rightType
 * @returns {boolean}
 */
function areHashKeyTypesCompatible(leftType, rightType) {
    if (!leftType || !rightType) return true;
    const l = leftType.toUpperCase();
    const r = rightType.toUpperCase();
    if (l === r) return true;
    if (l === 'ANY' || r === 'ANY' || l === 'UNKNOWN' || r === 'UNKNOWN' || l === 'NULL' || r === 'NULL') {
        return true;
    }
    if (TypeSystem.isNumeric(l) && TypeSystem.isNumeric(r)) return true;
    if (TypeSystem.isText(l) && TypeSystem.isText(r)) return true;
    if (TypeSystem.isBoolean(l) && TypeSystem.isBoolean(r)) return true;
    return false;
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
     * @returns {import('../physical-plan/index.js').PhysicalNode}
     */
    optimize(logicalNode, params = null, ctePhysCache = new Map()) {
        if (!logicalNode) return null;

        if (logicalNode.type === 'LogicalJoin') {
            const flattened = this._flattenFlattenableJoinTree(logicalNode);
            if (flattened && flattened.leaves.length >= 3) {
                return this._optimizeMultiWayJoin(flattened.leaves, flattened.joinPreds, params, ctePhysCache);
            }
        }

        const optimizedChildren = (logicalNode.children || []).map(child => this.optimize(child, params, ctePhysCache));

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
                return this.optimizeScan(logicalNode);

            case 'LogicalVirtualScan':
                return new PhysicalVirtualScan(logicalNode.tableName, logicalNode.alias, logicalNode.tableDescriptor);

            case 'LogicalDerivedScan': {
                let subPhysPlan = null;
                if (logicalNode.subqueryPlan) {
                    if (logicalNode.cteId && ctePhysCache.has(logicalNode.cteId)) {
                        subPhysPlan = ctePhysCache.get(logicalNode.cteId);
                    } else {
                        subPhysPlan = this.optimize(logicalNode.subqueryPlan, params, ctePhysCache);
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
                    return this._costBasedFilterScan(logicalNode.condition, child, params);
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

            case 'LogicalSort': {
                const physicalChild = optimizedChildren[0];
                if (this.canEliminateSort(physicalChild, logicalNode.sortExpressions)) {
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
     * @returns {PhysicalSeqScan}
     */
    optimizeScan(node) {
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
            return matchOrderedColumns(indexCols, eqCount, currentNode.tableDescriptor);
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
    _optimizeMultiWayJoin(leaves, joinPreds, params = null, ctePhysCache = new Map()) {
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

            const physLeaf = this.optimize(logicalLeaf, params, ctePhysCache);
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

                if (this.isNodeOrderedByKeys(leftChild, leftKeys) && this.isNodeOrderedByKeys(rightChild, rightKeys)) {
                    const mergeCost = estimateMergeJoinCost(leftRows, rightRows);
                    if (mergeCost < nlCost && mergeCost <= hashCost) {
                        return new PhysicalMergeJoin(
                            leftChild,
                            rightChild,
                            leftKeys,
                            rightKeys,
                            normalizedJoinType,
                            residualCondition
                        );
                    }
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
    _costBasedFilterScan(condition, scanNode, params = null) {
        const candidates = enumerateFilterScanPlans(
            condition, scanNode, this.catalog,
            this.matchIndexToPredicates.bind(this),
            (cond) => this.extractPredicates(cond, params),
            this.buildResidualCondition.bind(this),
            this.hasTopLevelOr.bind(this),
            (expr) => this.classifyPredicate(expr, params)
        );

        // First candidate is the lowest cost (array is pre-sorted)
        return candidates[0].node;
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
        while (currentNode && ['PhysicalProject', 'PhysicalFilter', 'PhysicalLimit', 'PhysicalDistinctOn'].includes(currentNode.type)) {
            currentNode = currentNode.children[0];
        }

        if (!currentNode) {
            return false;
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

        for (const sortExpr of sortExpressions) {
            if (sortExpr.order === 'DESC' || sortExpr.direction === 'DESC') {
                return false;
            }
            if (!sortExpr.expression || sortExpr.expression.type !== 'BoundColumn' || !sortExpr.expression.column) {
                return false;
            }
        }

        const indexColumns = currentNode.indexDescriptor.columns;
        if (sortExpressions.length > indexColumns.length) {
            return false;
        }

        const scanBounds = currentNode.scanBounds || {};
        const boundColCount = Math.max(
            scanBounds.startValues?.length || 0,
            scanBounds.endValues?.length || 0
        );
        const tableCols = currentNode.tableDescriptor?.columns || [];

        for (let i = 0; i < sortExpressions.length; i++) {
            const sortExpr = sortExpressions[i];
            const colName = sortExpr.expression.column.toLowerCase();
            if (colName !== indexColumns[i].toLowerCase()) {
                return false;
            }

            // SecondaryIndex places NULL first ('!'), whereas SQL ASC places NULL last;
            // only eliminate sort when predicates or NOT NULL guarantee no NULLs in this column.
            if (i >= boundColCount) {
                const colDef = tableCols.find(c => c.name.toLowerCase() === colName);
                if (!colDef || (!colDef.notNull && !colDef.primaryKey)) {
                    return false;
                }
            }
        }

        return true;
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

        if (expr.type === 'BoundBinaryExpression') {
            const pred = this.classifyPredicate(expr, params);
            if (pred) {
                results.push(pred);
            }
        }
    }

    /**
     * Classifies a binary expression as an indexable predicate.
     * Normalizes col-op-val ordering so the column is always on the left.
     *
     * @param {Object} expr
     * @param {Array<*>|null} [params=null] - Optional bound query parameters
     * @returns {Object|null}
     */
    classifyPredicate(expr, params = null) {
        const { left, right, operator } = expr;

        let column = null;
        let valueNode = null;
        let normalizedOp = operator;
        let flipped = false;

        const isConstNode = (n) => {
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
        };

        if (left.type === 'BoundColumn' && isConstNode(right)) {
            column = left;
            valueNode = right;
        } else if (isConstNode(left) && right.type === 'BoundColumn') {
            column = right;
            valueNode = left;
            flipped = true;
        } else {
            return null;
        }

        let resolvedValue;
        let isParameter = false;
        if (valueNode.type === 'BoundParameter') {
            if (Array.isArray(params)) {
                resolvedValue = resolveParameterValue(valueNode, params);
                // SQL comparisons with NULL always yield UNKNOWN, so they must not become index scan bounds.
                if (resolvedValue === null || resolvedValue === undefined) {
                    return null;
                }
            } else {
                // Parameter value not supplied (e.g., standalone EXPLAIN); preserve node for late binding.
                resolvedValue = valueNode;
                isParameter = true;
            }
        } else if (valueNode.type === 'BoundUnaryExpression') {
            const innerVal = valueNode.right.value;
            resolvedValue = (valueNode.operator === '-' || valueNode.operator === 'MINUS')
                ? -innerVal
                : innerVal;
        } else {
            // SQL comparisons with NULL always yield UNKNOWN, so they must not become index scan bounds.
            if (valueNode.value === null || valueNode.value === undefined) {
                return null;
            }
            resolvedValue = valueNode.value;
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
            column: column.column,
            table: column.table,
            operator: normalizedOp,
            value: resolvedValue,
            valueNode,
            isParameter,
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
    matchIndexToPredicates(indexDesc, predicates, tableDescriptor) {
        const indexColumns = indexDesc.columns;
        const coveredPredicates = [];
        const exactPredicates = [];
        const startValues = [];
        const endValues = [];
        const startColumnDefs = [];
        const endColumnDefs = [];
        let exactMatch = true;
        let eqCount = 0;
        let startInclusive = true;
        let endInclusive = true;
        let excludeNulls = false;

        for (let i = 0; i < indexColumns.length; i++) {
            const idxCol = indexColumns[i].toLowerCase();
            const matching = predicates.filter(p => p.column.toLowerCase() === idxCol);

            if (matching.length === 0) break;

            const colDef = tableDescriptor?.columns?.find(
                c => c.name.toLowerCase() === idxCol
            );
            if (!colDef) break;

            const eqPred = matching.find(p => p.operator === 'EQ' && this._isValueIndexableForColumn(p.value, colDef, p.valueNode));
            if (eqPred) {
                startValues.push(eqPred.value);
                endValues.push(eqPred.value);
                startColumnDefs.push(colDef);
                endColumnDefs.push(colDef);
                coveredPredicates.push(eqPred);
                exactPredicates.push(eqPred);
                eqCount++;
                continue;
            }

            const gtPred = matching.find(p => (p.operator === 'GT' || p.operator === 'GTE') && this._isValueIndexableForColumn(p.value, colDef, p.valueNode));
            const ltPred = matching.find(p => (p.operator === 'LT' || p.operator === 'LTE') && this._isValueIndexableForColumn(p.value, colDef, p.valueNode));

            if (gtPred || ltPred) {
                exactMatch = false;
                if (gtPred) {
                    startValues.push(gtPred.value);
                    startColumnDefs.push(colDef);
                    startInclusive = gtPred.operator === 'GTE';
                    coveredPredicates.push(gtPred);
                } else {
                    // Upper-only range (< or <=) has no lower bound; skip NULL entries since NULL < x is UNKNOWN.
                    excludeNulls = true;
                }
                if (ltPred) {
                    endValues.push(ltPred.value);
                    endColumnDefs.push(colDef);
                    endInclusive = ltPred.operator === 'LTE';
                    coveredPredicates.push(ltPred);
                }
                break;
            }

            break;
        }

        if (coveredPredicates.length === 0) return null;

        // A match is exact/unique only when every column in the key has an equality predicate
        const isFullExactMatch = exactMatch && eqCount === indexColumns.length;

        return {
            indexDescriptor: indexDesc,
            score: coveredPredicates.length,
            isUnique: indexDesc.unique && isFullExactMatch,
            coveredPredicates,
            exactPredicates,
            scanBounds: {
                startValues,
                endValues,
                startColumnDefs,
                endColumnDefs,
                exactMatch: isFullExactMatch,
                eqCount,
                startInclusive,
                endInclusive,
                excludeNulls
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
