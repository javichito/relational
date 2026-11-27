
import {
    LogicalProject,
    LogicalFilter,
    LogicalScan,
    LogicalVirtualScan,
    LogicalDerivedScan,
    LogicalTableFunctionScan,
    LogicalJoin,
    LogicalLimit,
    LogicalSort,
    LogicalAggregate,
    LogicalLockRows,
    LogicalInsert,
    LogicalUpdate,
    LogicalDelete,
    LogicalSetOperation
} from './LogicalPlan.js';

/**
 * The LogicalPlanner converts a Bound Statement (from the Binder) 
 * into a tree of LogicalNode objects.
 */
export class LogicalPlanner {
    plan(boundNode) {
        if (!boundNode) return null;

        switch (boundNode.type) {
            case 'BoundSelect':
                return this.planSelect(boundNode);
            case 'BoundInsert':
                return new LogicalInsert(boundNode.table, boundNode.values);
            case 'BoundUpdate':
                return this.planUpdate(boundNode);
            case 'BoundDelete':
                return this.planDelete(boundNode);
            case 'BoundSetOperation':
                return this.planSetOperation(boundNode);
            default:
                // Pass-through for nodes that don't need planning yet (DDL, etc.)
                return boundNode;
        }
    }

    planSelect(node) {
        // 1. Base: FROM clause (Scan or Join)
        let root = this.planFrom(node.from);

        // 2. Filter: WHERE clause
        if (node.where) {
            root = new LogicalFilter(root, node.where);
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

        // 4. Project: SELECT list
        if (node.selectList && node.selectList.length > 0) {
            root = new LogicalProject(root, node.selectList);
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

    planFrom(node) {
        if (!node) return null;

        if (node.type === 'BoundTable') {
            if (node.tableDescriptor?.isVirtual) {
                return new LogicalVirtualScan(node.table, node.alias, node.tableDescriptor);
            }
            return new LogicalScan(node.table, node.alias, node.tableDescriptor);
        }

        if (node.type === 'BoundDerivedTable') {
            const subqueryPlan = this.plan(node.subquery);
            return new LogicalDerivedScan(subqueryPlan, node.alias, node.tableDescriptor, node.subquery);
        }

        if (node.type === 'BoundTableFunction') {
            return new LogicalTableFunctionScan(node.functionName, node.args, node.alias, node.tableDescriptor);
        }

        if (node.type === 'BoundJoin') {
            const left = this.planFrom(node.left);
            const right = this.planFrom(node.right);
            return new LogicalJoin(left, right, node.joinType, node.condition);
        }

        throw new Error(`Unsupported bound FROM node type: ${node.type}`);
    }

    planUpdate(node) {
        let root = new LogicalScan(node.table, node.alias, node.tableDescriptor);

        if (node.from) {
            root = new LogicalJoin(root, this.planFrom(node.from), 'INNER JOIN', null);
        }

        if (node.where) {
            root = new LogicalFilter(root, node.where);
        }

        return new LogicalUpdate(root, node.table, node.updates, node.returning, node.schema, node.where);
    }

    planDelete(node) {
        let root = new LogicalScan(node.table, node.alias, node.tableDescriptor);

        if (node.using) {
            root = new LogicalJoin(root, this.planFrom(node.using), 'INNER JOIN', null);
        }

        if (node.where) {
            root = new LogicalFilter(root, node.where);
        }

        return new LogicalDelete(root, node.table, node.returning, node.schema, node.where);
    }

    /**
     * Plans a bound set operation by recursively planning both operands and
     * applying any trailing ORDER BY / LIMIT / OFFSET clauses.
     * @param {Object} node - BoundSetOperation node.
     * @returns {import('./LogicalPlan.js').LogicalNode}
     */
    planSetOperation(node) {
        const left = this.plan(node.left);
        const right = this.plan(node.right);
        const root = new LogicalSetOperation(left, right, node.operator, node.all, node.selectList);
        return this._applySortLimitModifiers(root, node);
    }
}
