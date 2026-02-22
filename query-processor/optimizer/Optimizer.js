import {
    PhysicalSeqScan,
    PhysicalFilter,
    PhysicalProject,
    PhysicalNestedLoopJoin,
    PhysicalSort,
    PhysicalLimit,
    PhysicalAggregate,
    PhysicalIndexScan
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

            case 'LogicalSort':
                return new PhysicalSort(optimizedChildren[0], logicalNode.sortExpressions);

            case 'LogicalLimit':
                return new PhysicalLimit(optimizedChildren[0], logicalNode.limit, logicalNode.offset);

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

        // Build residual condition from predicates not covered by the index
        const residualCondition = this.buildResidualCondition(
            condition, bestMatch.coveredPredicates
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
        const coveredPredicates = [];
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
                continue;
            }

            // Range predicates on the last matched column.
            // Only include values in the bound arrays when the bound exists;
            // an omitted bound causes SecondaryIndex.scan() to default to
            // the start/end of the keyspace.
            const gtPred = matching.find(p => p.operator === 'GT' || p.operator === 'GTE');
            const ltPred = matching.find(p => p.operator === 'LT' || p.operator === 'LTE');

            if (gtPred || ltPred) {
                exactMatch = false;
                if (gtPred) {
                    startValues.push(gtPred.value);
                    startColumnDefs.push(colDef);
                    // Do not add to coveredPredicates: keep it in residual filter
                    // to properly evaluate strict vs inclusive inequality (>, >=)
                }
                if (ltPred) {
                    endValues.push(ltPred.value);
                    endColumnDefs.push(colDef);
                    // Do not add to coveredPredicates: keep it in residual filter
                    // to properly evaluate strict vs inclusive inequality (<, <=)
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
