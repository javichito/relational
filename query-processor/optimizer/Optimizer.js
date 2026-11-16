import {
    PhysicalSeqScan,
    PhysicalVirtualScan,
    PhysicalFilter,
    PhysicalProject,
    PhysicalNestedLoopJoin,
    PhysicalSort,
    PhysicalLimit,
    PhysicalAggregate,
    PhysicalUpdate,
    PhysicalDelete,
    PhysicalSetOperation
} from '../physical-plan/index.js';

import { enumerateFilterScanPlans } from './PlanEnumerator.js';
import { annotateCosts } from './CostModel.js';

const EQUALITY_OPS = new Set(['=', 'EQUAL']);
const RANGE_OPS = new Map([
    ['>', 'GT'], ['MORE_THAN', 'GT'],
    ['>=', 'GTE'], ['GREATER_THAN_OR_EQUAL', 'GTE'],
    ['<', 'LT'], ['LESS_THAN', 'LT'],
    ['<=', 'LTE'], ['LESS_THAN_OR_EQUAL', 'LTE']
]);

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
     * @returns {import('../physical-plan/index.js').PhysicalNode}
     */
    optimize(logicalNode) {
        if (!logicalNode) return null;

        const optimizedChildren = (logicalNode.children || []).map(child => this.optimize(child));

        switch (logicalNode.type) {
            case 'LogicalUpdate':
                return new PhysicalUpdate(
                    optimizedChildren[0],
                    logicalNode.table,
                    logicalNode.updates,
                    logicalNode.returning,
                    logicalNode.schema
                );
            case 'LogicalDelete':
                return new PhysicalDelete(
                    optimizedChildren[0],
                    logicalNode.table,
                    logicalNode.returning,
                    logicalNode.schema
                );
            case 'LogicalScan':
                return this.optimizeScan(logicalNode);

            case 'LogicalVirtualScan':
                return new PhysicalVirtualScan(logicalNode.tableName, logicalNode.alias, logicalNode.tableDescriptor);

            case 'LogicalFilter': {
                const child = logicalNode.children[0];
                if (child.type === 'LogicalScan') {
                    return this._costBasedFilterScan(logicalNode.condition, child);
                }
                if (child.type === 'LogicalVirtualScan') {
                    return this._optimizeVirtualFilterScan(logicalNode.condition, child);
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
     * @param {import('../planner/LogicalPlan.js').LogicalJoin} node
     * @param {import('../physical-plan/index.js').PhysicalNode[]} optimizedChildren
     * @returns {PhysicalNestedLoopJoin}
     */
    optimizeJoin(node, optimizedChildren) {
        return new PhysicalNestedLoopJoin(
            optimizedChildren[0],
            optimizedChildren[1],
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
     * @returns {PhysicalFilter}
     */
    _optimizeVirtualFilterScan(condition, scanNode) {
        const hints = {};
        if (!this.hasTopLevelOr(condition)) {
            const predicates = this.extractPredicates(condition);
            for (const pred of predicates) {
                if (pred.operator === 'EQ' && pred.column && pred.value !== undefined) {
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
     * @returns {import('../physical-plan/index.js').PhysicalNode}
     */
    _costBasedFilterScan(condition, scanNode) {
        const candidates = enumerateFilterScanPlans(
            condition, scanNode, this.catalog,
            this.matchIndexToPredicates.bind(this),
            this.extractPredicates.bind(this),
            this.buildResidualCondition.bind(this),
            this.hasTopLevelOr.bind(this),
            this.classifyPredicate.bind(this)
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
        if (!physicalNode) return false;

        // Traverse down through operations that don't change row ordering
        let currentNode = physicalNode;
        while (currentNode && ['PhysicalProject', 'PhysicalFilter', 'PhysicalLimit'].includes(currentNode.type)) {
            currentNode = currentNode.children[0];
        }

        if (!currentNode || currentNode.type !== 'PhysicalIndexScan') {
            return false;
        }

        for (const sortExpr of sortExpressions) {
            if (sortExpr.order === 'DESC' || sortExpr.direction === 'DESC') {
                return false;
            }
        }

        const indexColumns = currentNode.indexDescriptor.columns;
        if (sortExpressions.length > indexColumns.length) {
            return false;
        }

        for (let i = 0; i < sortExpressions.length; i++) {
            const sortExpr = sortExpressions[i];
            const colName = sortExpr.expression.column.toLowerCase();
            if (colName !== indexColumns[i].toLowerCase()) {
                return false;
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

        if (currentNode && (currentNode.type === 'PhysicalSeqScan' || currentNode.type === 'PhysicalIndexScan' || currentNode.type === 'PhysicalVirtualScan')) {
            currentNode.limitExpr = limitExpr;
            currentNode.offsetExpr = offsetExpr;
        }
    }

    /**
     * Flattens AND-conjunctions into a list of simple comparison predicates.
     * Each predicate: { column, operator, value, normalizedOp, original }
     *
     * @param {Object} condition
     * @returns {Array}
     */
    extractPredicates(condition) {
        const results = [];
        this._extractPredicatesRecursive(condition, results);
        return results;
    }

    _extractPredicatesRecursive(expr, results) {
        if (!expr) return;

        if (expr.type === 'BoundBinaryExpression' &&
            (expr.operator === 'AND')) {
            this._extractPredicatesRecursive(expr.left, results);
            this._extractPredicatesRecursive(expr.right, results);
            return;
        }

        if (expr.type === 'BoundBinaryExpression') {
            const pred = this.classifyPredicate(expr);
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
     * @returns {Object|null}
     */
    classifyPredicate(expr) {
        const { left, right, operator } = expr;

        let column = null;
        let value = null;
        let normalizedOp = operator;
        let flipped = false;

        if (left.type === 'BoundColumn' && right.type === 'BoundLiteral') {
            column = left;
            value = right;
        } else if (left.type === 'BoundLiteral' && right.type === 'BoundColumn') {
            column = right;
            value = left;
            flipped = true;
        } else {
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
            column: column.column,
            table: column.table,
            operator: normalizedOp,
            value: value.value,
            valueNode: value,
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

        for (let i = 0; i < indexColumns.length; i++) {
            const idxCol = indexColumns[i].toLowerCase();
            const matching = predicates.filter(p => p.column.toLowerCase() === idxCol);

            if (matching.length === 0) break;

            const colDef = tableDescriptor?.columns?.find(
                c => c.name.toLowerCase() === idxCol
            );
            if (!colDef) break;

            const eqPred = matching.find(p => p.operator === 'EQ');
            if (eqPred) {
                startValues.push(eqPred.value);
                endValues.push(eqPred.value);
                startColumnDefs.push(colDef);
                endColumnDefs.push(colDef);
                coveredPredicates.push(eqPred);
                exactPredicates.push(eqPred);
                continue;
            }

            const gtPred = matching.find(p => p.operator === 'GT' || p.operator === 'GTE');
            const ltPred = matching.find(p => p.operator === 'LT' || p.operator === 'LTE');

            if (gtPred || ltPred) {
                exactMatch = false;
                if (gtPred) {
                    startValues.push(gtPred.value);
                    startColumnDefs.push(colDef);
                    coveredPredicates.push(gtPred);
                }
                if (ltPred) {
                    endValues.push(ltPred.value);
                    endColumnDefs.push(colDef);
                    coveredPredicates.push(ltPred);
                }
                break;
            }

            break;
        }

        if (coveredPredicates.length === 0) return null;

        return {
            indexDescriptor: indexDesc,
            score: coveredPredicates.length,
            isUnique: indexDesc.unique && coveredPredicates.every(p => p.operator === 'EQ'),
            coveredPredicates,
            exactPredicates,
            scanBounds: { startValues, endValues, startColumnDefs, endColumnDefs, exactMatch }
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
