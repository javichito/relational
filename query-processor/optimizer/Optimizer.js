import {
    PhysicalSeqScan,
    PhysicalFilter,
    PhysicalProject,
    PhysicalNestedLoopJoin,
    PhysicalSort,
    PhysicalLimit,
    PhysicalAggregate
} from '../physical_plan/PhysicalPlan.js';

/**
 * The Optimizer transforms a LogicalPlan into a PhysicalPlan.
 * Initially, it uses a simple heuristic-based approach.
 */
export class Optimizer {
    constructor(catalog) {
        this.catalog = catalog;
    }

    optimize(logicalNode) {
        if (!logicalNode) return null;

        // Recursively optimize children
        const optimizedChildren = (logicalNode.children || []).map(child => this.optimize(child));

        switch (logicalNode.type) {
            case 'LogicalScan':
                return this.optimizeScan(logicalNode);

            case 'LogicalFilter':
                return new PhysicalFilter(optimizedChildren[0], logicalNode.condition);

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
                // For nodes without physical equivalents (like DDL/Insert/etc), just pass through
                return logicalNode;
        }
    }

    optimizeScan(node) {
        // Simple heuristic: If there's a filter that could use an index, we'd pick IndexScan.
        // For now, always pick SeqScan unless we implement Index selection.
        return new PhysicalSeqScan(node.tableName, node.alias, node.tableDescriptor);
    }

    optimizeJoin(node, optimizedChildren) {
        // Default to NestedLoopJoin for now.
        return new PhysicalNestedLoopJoin(
            optimizedChildren[0],
            optimizedChildren[1],
            node.condition,
            node.joinType
        );
    }
}
