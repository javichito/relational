import { LogicalFilter } from '../planner/LogicalPlan.js';

export class PredicatePushdown {
    optimize(logicalNode) {
        if (!logicalNode) return null;

        // Recursively optimize children first (bottom-up approach)
        // Actually, for pushdown, top-down might be easier: we take filters and push them down.
        // Let's do top-down for filters.
        return this._pushdownFilters(logicalNode);
    }

    _pushdownFilters(node) {
        if (!node) return null;

        // First, apply pushdown to children recursively.
        const optimizedChildren = node.children.map(child => this._pushdownFilters(child));
        const newNode = this._cloneNodeWithChildren(node, optimizedChildren);

        // If the current node is a Filter, see if we can push it down.
        if (newNode.type === 'LogicalFilter') {
            return this._tryPushFilterDown(newNode);
        }

        return newNode;
    }

    _cloneNodeWithChildren(node, children) {
        // Clone the node with new children
        const clone = Object.assign(Object.create(Object.getPrototypeOf(node)), node);
        clone.children = children;
        return clone;
    }

    _tryPushFilterDown(filterNode) {
        const currentFilter = filterNode;
        const child = currentFilter.children[0];

        // 1. Split conjunctive predicates (AND) into consecutive filters.
        const splitFilters = this._splitConjunctivePredicates(currentFilter.condition);

        let root = child;
        // Apply each split filter separately, trying to push it down as far as possible.
        for (const condition of splitFilters) {
            root = this._pushSingleFilterDown(condition, root);
        }

        // 2. Merge adjacent filters back together
        return this._mergeAdjacentFilters(root);
    }

    _splitConjunctivePredicates(condition) {
        const predicates = [];
        this._splitRecursive(condition, predicates);
        return predicates;
    }

    _splitRecursive(expr, predicates) {
        if (expr && expr.type === 'BoundBinaryExpression' && expr.operator === 'AND') {
            this._splitRecursive(expr.left, predicates);
            this._splitRecursive(expr.right, predicates);
        } else {
            predicates.push(expr);
        }
    }

    _pushSingleFilterDown(condition, node) {
        if (!node) return new LogicalFilter(node, condition);

        if (node.type === 'LogicalJoin') {
            const leftTables = this._getTablesInSubtree(node.children[0]);
            const rightTables = this._getTablesInSubtree(node.children[1]);
            const conditionTables = this._getTablesInCondition(condition);

            const dependsOnLeft = conditionTables.some(t => leftTables.has(t));
            const dependsOnRight = conditionTables.some(t => rightTables.has(t));

            // If it only depends on left side, push it to left child
            if (dependsOnLeft && !dependsOnRight) {
                const newLeft = this._pushSingleFilterDown(condition, node.children[0]);
                return this._cloneNodeWithChildren(node, [newLeft, node.children[1]]);
            }

            // If it only depends on right side, push it to right child
            if (dependsOnRight && !dependsOnLeft) {
                const newRight = this._pushSingleFilterDown(condition, node.children[1]);
                return this._cloneNodeWithChildren(node, [node.children[0], newRight]);
            }

            // If it depends on neither (e.g., constant expr like 1=1), or both, it stays here.
            // (Assuming outer joins might complicate things, but currently we support INNER/LEFT)
            // Note: For LEFT JOIN, we cannot push down predicates to the right side strictly from the WHERE clause
            // unless we handle NULL filtering correctly (or if it's an inner join).
            // For now, let's keep it simple: if it depends on both, keep it above.
            // If it's a LEFT JOIN and we push a condition about the right table to the right side, 
            // the join will filter the right table BEFORE the join. Is that safe?
            // "WHERE right.a = 1" on a LEFT JOIN actually acts like an INNER JOIN.
            // Pushing it to the right side makes it evaluate BEFORE the join, so rows failing it
            // wouldn't be part of the right side, producing NULLs from the LEFT JOIN, which would then
            // be evaluated against...? Wait, if the WHERE clause is AFTER the join, rows with NULL in right.a
            // would fail "NULL = 1". So if we filter the right table to ONLY have a=1, the join produces
            // matched rows with a=1, and unmatched rows with NULL. Then the WHERE is gone, so the unmatched rows
            // with NULL are KEPT! That's WRONG! "WHERE right.a = 1" should eliminate rows that didn't match.
            // Therefore, for LEFT JOIN, pushing a WHERE condition to the RIGHT table is UNSAFE unless it's part of the ON clause.
            // Let's refine:
            if (node.joinType === 'INNER') {
                // Safe to push either side
                if (!dependsOnRight && conditionTables.length > 0) {
                    return this._cloneNodeWithChildren(node, [this._pushSingleFilterDown(condition, node.children[0]), node.children[1]]);
                }
                if (!dependsOnLeft && conditionTables.length > 0) {
                    return this._cloneNodeWithChildren(node, [node.children[0], this._pushSingleFilterDown(condition, node.children[1])]);
                }
            } else if (node.joinType === 'LEFT') {
                // Safe to push to LEFT side only from WHERE clause.
                if (!dependsOnRight && conditionTables.length > 0) {
                    return this._cloneNodeWithChildren(node, [this._pushSingleFilterDown(condition, node.children[0]), node.children[1]]);
                }
            }
            // If we can't push it, it stays above the join
            return new LogicalFilter(node, condition);
        }

        if (node.type === 'LogicalProject') {
            // Can we push through Project?
            // Only if the condition doesn't use aliased columns computed in the project,
            // or if we map the condition to the underlying columns.
            // For simplicity, let's just stop at Project unless we want to map expressions.
            return new LogicalFilter(node, condition);
        }

        if (node.type === 'LogicalAggregate' || node.type === 'LogicalLimit' || node.type === 'LogicalSort') {
            // Stop pushing down at these nodes for safety, unless we do complex analysis
            // (e.g. pushing through Sort is safe, pushing through Limit is NOT safe,
            // pushing through Aggregate is NOT safe for HAVING, but safe for WHERE if columns are grouped...
            // the LogicalPlanner already puts WHERE before GROUP BY).
            if (node.type === 'LogicalSort') {
                // Safe to push through sort
                const newChild = this._pushSingleFilterDown(condition, node.children[0]);
                return this._cloneNodeWithChildren(node, [newChild]);
            }
            return new LogicalFilter(node, condition);
        }

        // LogicalFilter: Just put it above the child
        if (node.type === 'LogicalFilter') {
            const newChild = this._pushSingleFilterDown(condition, node.children[0]);
            return new LogicalFilter(newChild, node.condition);
        }

        // Base cases (LogicalScan, etc.) stay here
        return new LogicalFilter(node, condition);
    }

    _mergeAdjacentFilters(node) {
        if (!node) return null;

        // Apply recursively to children
        const optimizedChildren = node.children.map(child => this._mergeAdjacentFilters(child));
        let newNode = this._cloneNodeWithChildren(node, optimizedChildren);

        // If this node is a filter and its child is also a filter, merge them
        if (newNode.type === 'LogicalFilter' && newNode.children[0].type === 'LogicalFilter') {
            const childFilter = newNode.children[0];
            const combinedCondition = {
                type: 'BoundBinaryExpression',
                operator: 'AND',
                left: newNode.condition,
                right: childFilter.condition
            };
            newNode = new LogicalFilter(childFilter.children[0], combinedCondition);

            // Loop in case there are more than 2 adjacent filters (handled recursively mostly, 
            // but if we just created one, the child's child could be a filter... wait, child was already optimized.
            // So at most one level of merging per visit because children are fully merged.
        }

        return newNode;
    }

    _getTablesInSubtree(node) {
        const tables = new Set();
        this._collectTables(node, tables);
        return tables;
    }

    _collectTables(node, tables) {
        if (!node) return;
        if (node.type === 'LogicalScan') {
            // Use alias if available, otherwise table name
            tables.add((node.alias || node.tableName).toLowerCase());
        }
        for (const child of node.children) {
            this._collectTables(child, tables);
        }
    }

    _getTablesInCondition(expr) {
        const tables = new Set();
        this._collectTablesFromExpr(expr, tables);
        return Array.from(tables).map(t => t.toLowerCase());
    }

    _collectTablesFromExpr(expr, tables) {
        if (!expr) return;
        if (expr.type === 'BoundColumn') {
            if (expr.table) {
                tables.add(expr.table);
            }
        } else if (expr.type === 'BoundBinaryExpression') {
            this._collectTablesFromExpr(expr.left, tables);
            this._collectTablesFromExpr(expr.right, tables);
        } else if (expr.type === 'BoundUnaryExpression') {
            this._collectTablesFromExpr(expr.operand, tables);
        } else if (expr.type === 'BoundFunctionCall') {
            for (const arg of expr.args) {
                this._collectTablesFromExpr(arg, tables);
            }
        }
    }
}
