import { LogicalFilter } from '../planner/LogicalPlan.js';

export class PredicatePushdown {
    optimize(logicalNode) {
        if (!logicalNode) return null;
        return this._pushdownFilters(logicalNode);
    }

    _pushdownFilters(node) {
        if (!node) return null;

        const optimizedChildren = node.children.map(child => this._pushdownFilters(child));
        const newNode = this._cloneNodeWithChildren(node, optimizedChildren);

        if (newNode.type === 'LogicalFilter') {
            return this._tryPushFilterDown(newNode);
        }

        return newNode;
    }

    _cloneNodeWithChildren(node, children) {
        const clone = Object.assign(Object.create(Object.getPrototypeOf(node)), node);
        clone.children = children;
        return clone;
    }

    _tryPushFilterDown(filterNode) {
        const currentFilter = filterNode;
        const child = currentFilter.children[0];

        const splitFilters = this._splitConjunctivePredicates(currentFilter.condition);

        let root = child;
        for (const condition of splitFilters) {
            root = this._pushSingleFilterDown(condition, root);
        }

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

            if (dependsOnLeft && !dependsOnRight && node.joinType !== 'RIGHT' && node.joinType !== 'FULL') {
                const newLeft = this._pushSingleFilterDown(condition, node.children[0]);
                return this._cloneNodeWithChildren(node, [newLeft, node.children[1]]);
            }

            if (dependsOnRight && !dependsOnLeft && node.joinType !== 'LEFT' && node.joinType !== 'FULL') {
                const newRight = this._pushSingleFilterDown(condition, node.children[1]);
                return this._cloneNodeWithChildren(node, [node.children[0], newRight]);
            }

            // Pushing WHERE clauses to the right side of a LEFT JOIN is unsafe. Unmatched 
            // rows from the left table generate NULLs for the right side, so a filter evaluated
            // prior to the join would incorrectly omit evaluation on these unmatched rows.
            if (node.joinType === 'INNER') {
                if (!dependsOnRight && conditionTables.length > 0) {
                    return this._cloneNodeWithChildren(node, [this._pushSingleFilterDown(condition, node.children[0]), node.children[1]]);
                }
                if (!dependsOnLeft && conditionTables.length > 0) {
                    return this._cloneNodeWithChildren(node, [node.children[0], this._pushSingleFilterDown(condition, node.children[1])]);
                }
            } else if (node.joinType === 'LEFT') {
                if (!dependsOnRight && conditionTables.length > 0) {
                    return this._cloneNodeWithChildren(node, [this._pushSingleFilterDown(condition, node.children[0]), node.children[1]]);
                }
            }
            return new LogicalFilter(node, condition);
        }

        if (node.type === 'LogicalProject') {
            // Pushdown through projections requires expression mapping since target conditions
            // may depend on aliased columns dynamically computed in the projection itself.
            return new LogicalFilter(node, condition);
        }

        if (node.type === 'LogicalAggregate' || node.type === 'LogicalLimit' || node.type === 'LogicalSort') {
            if (node.type === 'LogicalSort') {
                const newChild = this._pushSingleFilterDown(condition, node.children[0]);
                return this._cloneNodeWithChildren(node, [newChild]);
            }
            return new LogicalFilter(node, condition);
        }

        if (node.type === 'LogicalFilter') {
            const newChild = this._pushSingleFilterDown(condition, node.children[0]);
            return new LogicalFilter(newChild, node.condition);
        }

        return new LogicalFilter(node, condition);
    }

    _mergeAdjacentFilters(node) {
        if (!node) return null;

        const optimizedChildren = node.children.map(child => this._mergeAdjacentFilters(child));
        let newNode = this._cloneNodeWithChildren(node, optimizedChildren);

        if (newNode.type === 'LogicalFilter' && newNode.children[0].type === 'LogicalFilter') {
            const childFilter = newNode.children[0];
            const combinedCondition = {
                type: 'BoundBinaryExpression',
                operator: 'AND',
                left: newNode.condition,
                right: childFilter.condition
            };
            newNode = new LogicalFilter(childFilter.children[0], combinedCondition);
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
        if (node.type === 'LogicalScan' || node.type === 'LogicalVirtualScan') {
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
            this._collectTablesFromExpr(expr.operand || expr.right, tables);
        } else if (expr.type === 'BoundInListExpression') {
            this._collectTablesFromExpr(expr.left, tables);
            for (const val of expr.values || []) {
                this._collectTablesFromExpr(val, tables);
            }
        } else if (expr.type === 'BoundFunctionCall' || expr.type === 'BoundFunction') {
            for (const arg of expr.args || []) {
                this._collectTablesFromExpr(arg, tables);
            }
        }
    }
}
