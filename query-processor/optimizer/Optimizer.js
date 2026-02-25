import {
    PhysicalSeqScan,
    PhysicalFilter,
    PhysicalProject,
    PhysicalNestedLoopJoin,
    PhysicalSort,
    PhysicalLimit,
    PhysicalAggregate,
    PhysicalIndexScan,
    PhysicalUpdate,
    PhysicalDelete
} from '../physical_plan/PhysicalPlan.js';

const EQUALITY_OPS = new Set(['=', 'EQUAL']);
const RANGE_OPS = new Map([
    ['>', 'GT'], ['MORE_THAN', 'GT'],
    ['>=', 'GTE'], ['GREATER_THAN_OR_EQUAL', 'GTE'],
    ['<', 'LT'], ['LESS_THAN', 'LT'],
    ['<=', 'LTE'], ['LESS_THAN_OR_EQUAL', 'LTE']
]);

/**
 * The Optimizer transforms a LogicalPlan into a PhysicalPlan.
 * Uses heuristic-based index selection when applicable indexes exist.
 */
export class Optimizer {
    constructor(catalog) {
        this.catalog = catalog;
    }

    optimize(logicalNode) {
        if (!logicalNode) return null;

        const optimizedChildren = (logicalNode.children || []).map(child => this.optimize(child));

        switch (logicalNode.type) {
            case 'LogicalUpdate':
                return new PhysicalUpdate(
                    optimizedChildren[0],
                    logicalNode.table,
                    logicalNode.updates,
                    logicalNode.returning
                );
            case 'LogicalDelete':
                return new PhysicalDelete(
                    optimizedChildren[0],
                    logicalNode.table,
                    logicalNode.returning
                );
            case 'LogicalScan':
                return this.optimizeScan(logicalNode);

            case 'LogicalFilter': {
                const child = logicalNode.children[0];
                // Filter-pushdown: if the filter sits directly above a scan,
                // try to convert it into an index scan with optional residual filter
                if (child.type === 'LogicalScan') {
                    const result = this.tryIndexScan(logicalNode.condition, child);
                    if (result) {
                        const indexScan = new PhysicalIndexScan(
                            child.tableName, child.alias, child.tableDescriptor,
                            result.indexDescriptor, result.scanBounds
                        );
                        return result.residualCondition
                            ? new PhysicalFilter(indexScan, result.residualCondition)
                            : indexScan;
                    }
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

            default:
                return logicalNode;
        }
    }

    optimizeScan(node) {
        return new PhysicalSeqScan(node.tableName, node.alias, node.tableDescriptor);
    }

    optimizeJoin(node, optimizedChildren) {
        return new PhysicalNestedLoopJoin(
            optimizedChildren[0],
            optimizedChildren[1],
            node.condition,
            node.joinType
        );
    }

    /**
     * Checks if a sort operation can be eliminated because the underlying index scan
     * already provides the requested ordering.
     */
    canEliminateSort(physicalNode, sortExpressions) {
        if (!physicalNode) return false;

        // Traverse down through operations that don't change row ordering
        let currentNode = physicalNode;
        while (currentNode && ['PhysicalProject', 'PhysicalFilter', 'PhysicalLimit'].includes(currentNode.type)) {
            currentNode = currentNode.children[0];
        }

        // If we didn't end up at an IndexScan, we can't guarantee ordering
        if (!currentNode || currentNode.type !== 'PhysicalIndexScan') {
            return false;
        }

        // Check if all sort expressions are ASC
        for (const sortExpr of sortExpressions) {
            if (sortExpr.order === 'DESC' || sortExpr.direction === 'DESC') {
                return false;
            }
        }

        // Check if the sort columns match the index columns in order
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
     */
    pushLimitDown(physicalNode, limitExpr, offsetExpr) {
        if (!physicalNode) return;

        // Traverse down through operations that don't change row counts
        let currentNode = physicalNode;
        while (currentNode && ['PhysicalProject'].includes(currentNode.type)) {
            currentNode = currentNode.children[0];
        }

        if (currentNode && (currentNode.type === 'PhysicalSeqScan' || currentNode.type === 'PhysicalIndexScan')) {
            currentNode.limitExpr = limitExpr;
            currentNode.offsetExpr = offsetExpr;
        }
    }

    /**
     * Attempts to convert a filter + scan into an index scan.
     * Returns null when no index is applicable, preserving SeqScan + Filter.
     */
    tryIndexScan(condition, scanNode) {
        const predicates = this.extractPredicates(condition);
        if (predicates.length === 0) return null;

        // OR across different columns → conservative: no index scan
        if (this.hasTopLevelOr(condition)) return null;

        const indexes = this.catalog.getIndexesForTable(scanNode.tableName);
        if (!indexes || indexes.length === 0) return null;

        let bestMatch = null;

        for (const indexDesc of indexes) {
            const match = this.matchIndexToPredicates(indexDesc, predicates, scanNode.tableDescriptor);
            if (!match) continue;

            if (!bestMatch ||
                match.score > bestMatch.score ||
                (match.score === bestMatch.score && match.isUnique && !bestMatch.isUnique)) {
                bestMatch = match;
            }
        }

        if (!bestMatch) return null;

        // Build residual condition from predicates not fully covered by the index
        const residualCondition = this.buildResidualCondition(
            condition, bestMatch.exactPredicates
        );

        return {
            indexDescriptor: bestMatch.indexDescriptor,
            scanBounds: bestMatch.scanBounds,
            residualCondition
        };
    }

    /**
     * Flattens AND-conjunctions into a list of simple comparison predicates.
     * Each predicate: { column, operator, value, normalizedOp, original }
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
     */
    matchIndexToPredicates(indexDesc, predicates, tableDescriptor) {
        const indexColumns = indexDesc.columns;
        const coveredPredicates = []; // Used for scoring and index selection
        const exactPredicates = [];   // Satisifed completely by the index, can be removed from residual
        const startValues = [];
        const endValues = [];
        const startColumnDefs = [];
        const endColumnDefs = [];
        let exactMatch = true;

        // Match predicates to the leading prefix of index columns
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

            // Range predicates on the last matched column.
            const gtPred = matching.find(p => p.operator === 'GT' || p.operator === 'GTE');
            const ltPred = matching.find(p => p.operator === 'LT' || p.operator === 'LTE');

            if (gtPred || ltPred) {
                exactMatch = false;
                if (gtPred) {
                    startValues.push(gtPred.value);
                    startColumnDefs.push(colDef);
                    coveredPredicates.push(gtPred);
                    // Do not add to exactPredicates to preserve strict vs inclusive inequality
                }
                if (ltPred) {
                    endValues.push(ltPred.value);
                    endColumnDefs.push(colDef);
                    coveredPredicates.push(ltPred);
                    // Do not add to exactPredicates to preserve strict vs inclusive inequality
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
            exactPredicates,
            scanBounds: { startValues, endValues, startColumnDefs, endColumnDefs, exactMatch }
        };
    }

    /**
     * Rebuilds a filter condition from the parts of the original condition
     * that are NOT covered by the index scan (the residual).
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
