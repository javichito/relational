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
            const { tables: conditionTables, hasSubquery, hasOuterRef, unpushable } = this._analyzeCondition(condition);

            // Never push subqueries, outer-correlated predicates, or unrecognized expressions below a join:
            // pre-join scans yield flat single-table rows that break correlated outer-row keying,
            // and pushing an unrecognized node risks misclassifying cross-table dependencies.
            if (hasSubquery || hasOuterRef || unpushable || conditionTables.length === 0) {
                return new LogicalFilter(node, condition);
            }

            const allInLeft = conditionTables.every(t => leftTables.has(t));
            const allInRight = conditionTables.every(t => rightTables.has(t));

            // Pushing a filter to the nullable side of an outer join changes unmatched-row NULL semantics.
            if (allInLeft && !allInRight && node.joinType !== 'RIGHT' && node.joinType !== 'FULL') {
                const newLeft = this._pushSingleFilterDown(condition, node.children[0]);
                return this._cloneNodeWithChildren(node, [newLeft, node.children[1]]);
            }

            if (allInRight && !allInLeft && node.joinType !== 'LEFT' && node.joinType !== 'FULL') {
                const newRight = this._pushSingleFilterDown(condition, node.children[1]);
                return this._cloneNodeWithChildren(node, [node.children[0], newRight]);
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

    _analyzeCondition(expr) {
        const tables = new Set();
        const flags = { hasSubquery: false, hasOuterRef: false, unpushable: false };
        this._collectTablesFromExpr(expr, tables, 0, flags);
        return {
            tables: Array.from(tables).map(t => t.toLowerCase()),
            ...flags
        };
    }

    _getTablesInCondition(expr) {
        return this._analyzeCondition(expr).tables;
    }

    _collectTablesFromExpr(expr, tables, subqueryDepth = 0, flags = null) {
        if (!expr) return;

        switch (expr.type) {
            case 'BoundLiteral':
            case 'BoundStar':
            case 'BoundParameter':
                return;

            case 'BoundColumn': {
                const level = expr.outerLevel || 0;
                if (subqueryDepth === 0) {
                    if (level > 0) {
                        if (flags) flags.hasOuterRef = true;
                    } else if (expr.table) {
                        tables.add(expr.table);
                    }
                } else if (level === subqueryDepth) {
                    if (expr.table) {
                        tables.add(expr.table);
                    }
                } else if (level > subqueryDepth) {
                    if (flags) flags.hasOuterRef = true;
                }
                return;
            }

            case 'BoundBinaryExpression':
                this._collectTablesFromExpr(expr.left, tables, subqueryDepth, flags);
                this._collectTablesFromExpr(expr.right, tables, subqueryDepth, flags);
                return;

            case 'BoundUnaryExpression':
                this._collectTablesFromExpr(expr.operand || expr.right, tables, subqueryDepth, flags);
                return;

            case 'BoundInListExpression':
                this._collectTablesFromExpr(expr.left, tables, subqueryDepth, flags);
                for (const val of expr.values || []) {
                    this._collectTablesFromExpr(val, tables, subqueryDepth, flags);
                }
                return;

            case 'BoundFunctionCall':
            case 'BoundFunction':
                for (const arg of expr.args || expr.arguments || []) {
                    this._collectTablesFromExpr(arg, tables, subqueryDepth, flags);
                }
                return;

            case 'BoundCastExpression':
                this._collectTablesFromExpr(expr.expression, tables, subqueryDepth, flags);
                return;

            case 'BoundCoalesceExpression':
                for (const arg of expr.arguments || []) {
                    this._collectTablesFromExpr(arg, tables, subqueryDepth, flags);
                }
                return;

            case 'BoundNullIfExpression':
                this._collectTablesFromExpr(expr.left, tables, subqueryDepth, flags);
                this._collectTablesFromExpr(expr.right, tables, subqueryDepth, flags);
                return;

            case 'BoundCaseExpression':
                if (expr.baseExpression) {
                    this._collectTablesFromExpr(expr.baseExpression, tables, subqueryDepth, flags);
                }
                for (const c of expr.cases || []) {
                    this._collectTablesFromExpr(c.condition, tables, subqueryDepth, flags);
                    this._collectTablesFromExpr(c.result, tables, subqueryDepth, flags);
                }
                if (expr.elseResult) {
                    this._collectTablesFromExpr(expr.elseResult, tables, subqueryDepth, flags);
                }
                return;

            case 'BoundBetweenExpression':
                this._collectTablesFromExpr(expr.left, tables, subqueryDepth, flags);
                this._collectTablesFromExpr(expr.lowerBound, tables, subqueryDepth, flags);
                this._collectTablesFromExpr(expr.upperBound, tables, subqueryDepth, flags);
                return;

            case 'BoundIsNullExpression':
                this._collectTablesFromExpr(expr.left, tables, subqueryDepth, flags);
                return;

            case 'BoundLikeExpression':
                this._collectTablesFromExpr(expr.left || expr.expression, tables, subqueryDepth, flags);
                this._collectTablesFromExpr(expr.right || expr.pattern, tables, subqueryDepth, flags);
                return;

            case 'BoundScalarSubquery':
            case 'BoundSubqueryExists':
                if (flags) flags.hasSubquery = true;
                this._collectTablesFromSubquery(expr.subquery, tables, subqueryDepth + 1, flags);
                return;

            case 'BoundSubqueryIn':
            case 'BoundSubqueryAny':
            case 'BoundSubqueryAll':
                if (flags) flags.hasSubquery = true;
                this._collectTablesFromExpr(expr.left, tables, subqueryDepth, flags);
                this._collectTablesFromSubquery(expr.subquery, tables, subqueryDepth + 1, flags);
                return;

            default:
                // Conservatively block pushdown on unknown node types rather than risking missed table references.
                if (flags) flags.unpushable = true;
        }
    }

    _collectTablesFromSubquery(boundNode, tables, subqueryDepth, flags) {
        if (!boundNode) return;

        if (boundNode.type === 'BoundSetOperation') {
            this._collectTablesFromSubquery(boundNode.left, tables, subqueryDepth, flags);
            this._collectTablesFromSubquery(boundNode.right, tables, subqueryDepth, flags);
            return;
        }

        if (boundNode.from) {
            this._collectTablesFromBoundFrom(boundNode.from, tables, subqueryDepth, flags);
        }

        for (const se of boundNode.selectList || []) {
            this._collectTablesFromExpr(se.boundExpression || se.expression, tables, subqueryDepth, flags);
        }
        if (boundNode.where) {
            this._collectTablesFromExpr(boundNode.where, tables, subqueryDepth, flags);
        }
        for (const gb of boundNode.groupBy || []) {
            this._collectTablesFromExpr(gb, tables, subqueryDepth, flags);
        }
        if (boundNode.having) {
            this._collectTablesFromExpr(boundNode.having, tables, subqueryDepth, flags);
        }
        for (const ob of boundNode.orderBy || []) {
            this._collectTablesFromExpr(ob.expression, tables, subqueryDepth, flags);
        }
        if (boundNode.limit) {
            this._collectTablesFromExpr(boundNode.limit, tables, subqueryDepth, flags);
        }
        if (boundNode.offset) {
            this._collectTablesFromExpr(boundNode.offset, tables, subqueryDepth, flags);
        }
    }

    _collectTablesFromBoundFrom(fromNode, tables, subqueryDepth, flags) {
        if (!fromNode) return;
        if (fromNode.type === 'BoundJoin') {
            this._collectTablesFromBoundFrom(fromNode.left, tables, subqueryDepth, flags);
            this._collectTablesFromBoundFrom(fromNode.right, tables, subqueryDepth, flags);
            if (fromNode.condition) {
                this._collectTablesFromExpr(fromNode.condition, tables, subqueryDepth, flags);
            }
        }
    }
}
