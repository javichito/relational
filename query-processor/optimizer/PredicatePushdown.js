import { LogicalFilter } from '../planner/LogicalPlan.js';

const SCAN_NODE_TYPES = new Set([
    'LogicalScan',
    'LogicalVirtualScan',
    'PhysicalSeqScan',
    'PhysicalIndexScan',
    'PhysicalPkScan',
    'PhysicalVirtualScan'
]);

/**
 * Combines a non-empty array of bound predicates with left-associative AND nodes.
 * Returns null if the list is empty.
 *
 * @param {Array<Object>} conjuncts - Bound boolean expressions
 * @returns {Object|null}
 */
export function combineConjuncts(conjuncts) {
    if (!conjuncts || conjuncts.length === 0) return null;
    let combined = conjuncts[0];
    for (let i = 1; i < conjuncts.length; i++) {
        combined = {
            type: 'BoundBinaryExpression',
            operator: 'AND',
            left: combined,
            right: conjuncts[i],
            dataType: 'BOOLEAN'
        };
    }
    return combined;
}

/**
 * Collects schema-aware table reference metadata from all leaf scan nodes in a
 * logical or physical plan subtree.
 *
 * @param {Object} node - Root of the logical or physical subtree
 * @returns {{ qualified: Set<string>, bare: Set<string>, untypedBare: Set<string>, hasSchemas: boolean }}
 */
export function collectSubtreeTableInfo(node) {
    const info = {
        qualified: new Set(),
        bare: new Set(),
        untypedBare: new Set(),
        hasSchemas: false
    };
    const walk = (cur) => {
        if (!cur) return;
        if (SCAN_NODE_TYPES.has(cur.type)) {
            const refName = (cur.alias || cur.tableName).toLowerCase();
            const schema = cur.tableDescriptor?.schema ? cur.tableDescriptor.schema.toLowerCase() : null;
            info.bare.add(refName);
            if (schema) {
                info.qualified.add(`${schema}.${refName}`);
                info.hasSchemas = true;
            } else {
                info.untypedBare.add(refName);
            }
            return;
        }
        for (const child of cur.children || []) {
            walk(child);
        }
    };
    walk(node);
    return info;
}

/**
 * Checks whether a bound column's table/schema reference belongs to a plan subtree.
 * Uses schema-qualified matching when both the column and subtree carry schemas so
 * cross-schema joins on identically named unaliased tables stay disambiguated.
 *
 * @param {{ table: string, schema: string|null }} ref - Lowercased table/schema reference
 * @param {{ qualified: Set<string>, bare: Set<string>, untypedBare: Set<string>, hasSchemas: boolean }} subtreeInfo
 * @returns {boolean}
 */
export function matchesSubtreeTable(ref, subtreeInfo) {
    if (ref.schema && subtreeInfo.hasSchemas) {
        return subtreeInfo.qualified.has(`${ref.schema}.${ref.table}`) || subtreeInfo.untypedBare.has(ref.table);
    }
    return subtreeInfo.bare.has(ref.table);
}

/**
 * Recursively collects referenced tables, schemas, and pushdown-safety flags
 * from a bound expression AST.
 *
 * @param {Object} expr - Bound expression node
 * @param {Map<string, { table: string, schema: string|null }>} tableRefMap
 * @param {number} subqueryDepth
 * @param {{ hasSubquery: boolean, hasOuterRef: boolean, unpushable: boolean }} flags
 */
function collectTablesFromExpr(expr, tableRefMap, subqueryDepth = 0, flags = null) {
    if (!expr) return;

    const recordColumnRef = (colExpr) => {
        if (!colExpr.table) return;
        const table = colExpr.table.toLowerCase();
        const schema = colExpr.schema ? colExpr.schema.toLowerCase() : null;
        const mapKey = schema ? `${schema}.${table}` : table;
        if (!tableRefMap.has(mapKey)) {
            tableRefMap.set(mapKey, { table, schema });
        }
    };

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
                } else {
                    recordColumnRef(expr);
                }
            } else if (level === subqueryDepth) {
                recordColumnRef(expr);
            } else if (level > subqueryDepth) {
                if (flags) flags.hasOuterRef = true;
            }
            return;
        }

        case 'BoundBinaryExpression':
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.right, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundUnaryExpression':
            collectTablesFromExpr(expr.operand || expr.right, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundInListExpression':
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            for (const val of expr.values || []) {
                collectTablesFromExpr(val, tableRefMap, subqueryDepth, flags);
            }
            return;

        case 'BoundFunctionCall':
        case 'BoundFunction':
            for (const arg of expr.args || expr.arguments || []) {
                collectTablesFromExpr(arg, tableRefMap, subqueryDepth, flags);
            }
            return;

        case 'BoundCastExpression':
            collectTablesFromExpr(expr.expression, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundCoalesceExpression':
            for (const arg of expr.arguments || []) {
                collectTablesFromExpr(arg, tableRefMap, subqueryDepth, flags);
            }
            return;

        case 'BoundNullIfExpression':
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.right, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundCaseExpression':
            if (expr.baseExpression) {
                collectTablesFromExpr(expr.baseExpression, tableRefMap, subqueryDepth, flags);
            }
            for (const c of expr.cases || []) {
                collectTablesFromExpr(c.condition, tableRefMap, subqueryDepth, flags);
                collectTablesFromExpr(c.result, tableRefMap, subqueryDepth, flags);
            }
            if (expr.elseResult) {
                collectTablesFromExpr(expr.elseResult, tableRefMap, subqueryDepth, flags);
            }
            return;

        case 'BoundBetweenExpression':
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.lowerBound, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.upperBound, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundIsNullExpression':
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundLikeExpression':
            collectTablesFromExpr(expr.left || expr.expression, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.right || expr.pattern, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundScalarSubquery':
        case 'BoundSubqueryExists':
            if (flags) flags.hasSubquery = true;
            collectTablesFromSubquery(expr.subquery, tableRefMap, subqueryDepth + 1, flags);
            return;

        case 'BoundSubqueryIn':
        case 'BoundSubqueryAny':
        case 'BoundSubqueryAll':
            if (flags) flags.hasSubquery = true;
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            collectTablesFromSubquery(expr.subquery, tableRefMap, subqueryDepth + 1, flags);
            return;

        default:
            // Conservatively block pushdown on unknown node types rather than risking missed table references.
            if (flags) flags.unpushable = true;
    }
}

/**
 * Walks a bound subquery AST to collect outer-correlated table references.
 *
 * @param {Object} boundNode
 * @param {Map<string, { table: string, schema: string|null }>} tableRefMap
 * @param {number} subqueryDepth
 * @param {{ hasSubquery: boolean, hasOuterRef: boolean, unpushable: boolean }} flags
 */
function collectTablesFromSubquery(boundNode, tableRefMap, subqueryDepth, flags) {
    if (!boundNode) return;

    if (boundNode.type === 'BoundSetOperation') {
        collectTablesFromSubquery(boundNode.left, tableRefMap, subqueryDepth, flags);
        collectTablesFromSubquery(boundNode.right, tableRefMap, subqueryDepth, flags);
        return;
    }

    if (boundNode.from) {
        collectTablesFromBoundFrom(boundNode.from, tableRefMap, subqueryDepth, flags);
    }

    for (const se of boundNode.selectList || []) {
        collectTablesFromExpr(se.boundExpression || se.expression, tableRefMap, subqueryDepth, flags);
    }
    if (boundNode.where) {
        collectTablesFromExpr(boundNode.where, tableRefMap, subqueryDepth, flags);
    }
    for (const gb of boundNode.groupBy || []) {
        collectTablesFromExpr(gb, tableRefMap, subqueryDepth, flags);
    }
    if (boundNode.having) {
        collectTablesFromExpr(boundNode.having, tableRefMap, subqueryDepth, flags);
    }
    for (const ob of boundNode.orderBy || []) {
        collectTablesFromExpr(ob.expression, tableRefMap, subqueryDepth, flags);
    }
    if (boundNode.limit) {
        collectTablesFromExpr(boundNode.limit, tableRefMap, subqueryDepth, flags);
    }
    if (boundNode.offset) {
        collectTablesFromExpr(boundNode.offset, tableRefMap, subqueryDepth, flags);
    }
}

/**
 * Walks bound FROM/JOIN trees inside a subquery to collect correlated references in ON clauses.
 *
 * @param {Object} fromNode
 * @param {Map<string, { table: string, schema: string|null }>} tableRefMap
 * @param {number} subqueryDepth
 * @param {{ hasSubquery: boolean, hasOuterRef: boolean, unpushable: boolean }} flags
 */
function collectTablesFromBoundFrom(fromNode, tableRefMap, subqueryDepth, flags) {
    if (!fromNode) return;
    if (fromNode.type === 'BoundJoin') {
        collectTablesFromBoundFrom(fromNode.left, tableRefMap, subqueryDepth, flags);
        collectTablesFromBoundFrom(fromNode.right, tableRefMap, subqueryDepth, flags);
        if (fromNode.condition) {
            collectTablesFromExpr(fromNode.condition, tableRefMap, subqueryDepth, flags);
        }
    }
}

/**
 * Analyzes a bound expression to extract referenced tables, schema-qualified
 * table refs, and safety flags for predicate pushdown / equi-join extraction.
 *
 * @param {Object} expr - Bound expression node
 * @returns {{ tables: string[], tableRefs: Array<{ table: string, schema: string|null }>, hasSubquery: boolean, hasOuterRef: boolean, unpushable: boolean }}
 */
export function analyzeBoundExpression(expr) {
    const tableRefMap = new Map();
    const flags = { hasSubquery: false, hasOuterRef: false, unpushable: false };
    collectTablesFromExpr(expr, tableRefMap, 0, flags);
    const tableRefs = Array.from(tableRefMap.values());
    const tableNames = Array.from(new Set(tableRefs.map(r => r.table)));
    return {
        tables: tableNames,
        tableRefs,
        ...flags
    };
}

/**
 * Logical optimization pass that pushes filter predicates as close to base scans
 * as possible and promotes cross-join WHERE join predicates into INNER joins.
 */
export class PredicatePushdown {
    /**
     * Optimizes a logical plan tree via predicate pushdown and cross-join promotion.
     *
     * @param {import('../planner/LogicalPlan.js').LogicalNode} logicalNode
     * @returns {import('../planner/LogicalPlan.js').LogicalNode|null}
     */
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
        const child = filterNode.children[0];
        const splitFilters = this._splitConjunctivePredicates(filterNode.condition);
        const root = this._pushPredicatesDown(splitFilters, child);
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

    /**
     * Pushes a batch of conjunctive predicates down through a logical subtree.
     * Batching ensures multiple two-side predicates over a CROSS join are all
     * promoted together into a single INNER join condition (enabling multi-column
     * hash joins even across nested CROSS join chains).
     *
     * @param {Array<Object>} predicates - Split AND conjuncts
     * @param {import('../planner/LogicalPlan.js').LogicalNode} node - Target child node
     * @returns {import('../planner/LogicalPlan.js').LogicalNode}
     */
    _pushPredicatesDown(predicates, node) {
        if (!predicates || predicates.length === 0) return node;
        if (!node) return new LogicalFilter(node, combineConjuncts(predicates));

        if (node.type === 'LogicalJoin') {
            const leftInfo = collectSubtreeTableInfo(node.children[0]);
            const rightInfo = collectSubtreeTableInfo(node.children[1]);

            const leftPreds = [];
            const rightPreds = [];
            const joinPreds = [];
            const abovePreds = [];

            for (const condition of predicates) {
                const { tableRefs, hasSubquery, hasOuterRef, unpushable } = this._analyzeCondition(condition);

                // Never push subqueries, outer-correlated predicates, or unrecognized expressions below a join:
                // pre-join scans yield flat single-table rows that break correlated outer-row keying,
                // and pushing an unrecognized node risks misclassifying cross-table dependencies.
                if (hasSubquery || hasOuterRef || unpushable || tableRefs.length === 0) {
                    abovePreds.push(condition);
                    continue;
                }

                const allInLeft = tableRefs.every(ref => matchesSubtreeTable(ref, leftInfo));
                const allInRight = tableRefs.every(ref => matchesSubtreeTable(ref, rightInfo));

                // Pushing a filter to the nullable side of an outer join changes unmatched-row NULL semantics.
                if (allInLeft && !allInRight && node.joinType !== 'RIGHT' && node.joinType !== 'FULL') {
                    leftPreds.push(condition);
                    continue;
                }

                if (allInRight && !allInLeft && node.joinType !== 'LEFT' && node.joinType !== 'FULL') {
                    rightPreds.push(condition);
                    continue;
                }

                if (node.joinType === 'CROSS') {
                    const refsLeft = tableRefs.some(ref => matchesSubtreeTable(ref, leftInfo));
                    const refsRight = tableRefs.some(ref => matchesSubtreeTable(ref, rightInfo));
                    const allInUnion = tableRefs.every(
                        ref => matchesSubtreeTable(ref, leftInfo) || matchesSubtreeTable(ref, rightInfo)
                    );
                    if (refsLeft && refsRight && allInUnion) {
                        joinPreds.push(condition);
                        continue;
                    }
                }

                abovePreds.push(condition);
            }

            const newLeft = leftPreds.length > 0
                ? this._pushPredicatesDown(leftPreds, node.children[0])
                : node.children[0];
            const newRight = rightPreds.length > 0
                ? this._pushPredicatesDown(rightPreds, node.children[1])
                : node.children[1];

            const newJoin = this._cloneNodeWithChildren(node, [newLeft, newRight]);

            if (node.joinType === 'CROSS' && joinPreds.length > 0) {
                const allJoinConds = newJoin.condition ? [newJoin.condition, ...joinPreds] : joinPreds;
                newJoin.condition = combineConjuncts(allJoinConds);
                newJoin.joinType = 'INNER';
            }

            if (abovePreds.length > 0) {
                return new LogicalFilter(newJoin, combineConjuncts(abovePreds));
            }
            return newJoin;
        }

        if (node.type === 'LogicalProject') {
            // Pushdown through projections requires expression mapping since target conditions
            // may depend on aliased columns dynamically computed in the projection itself.
            return new LogicalFilter(node, combineConjuncts(predicates));
        }

        if (node.type === 'LogicalSort') {
            const newChild = this._pushPredicatesDown(predicates, node.children[0]);
            return this._cloneNodeWithChildren(node, [newChild]);
        }

        if (node.type === 'LogicalFilter') {
            const combinedPreds = [...predicates, ...this._splitConjunctivePredicates(node.condition)];
            return this._pushPredicatesDown(combinedPreds, node.children[0]);
        }

        return new LogicalFilter(node, combineConjuncts(predicates));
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
                right: childFilter.condition,
                dataType: 'BOOLEAN'
            };
            newNode = new LogicalFilter(childFilter.children[0], combinedCondition);
        }

        return newNode;
    }

    _getTablesInSubtree(node) {
        return collectSubtreeTableInfo(node).bare;
    }

    _analyzeCondition(expr) {
        return analyzeBoundExpression(expr);
    }

    _getTablesInCondition(expr) {
        return analyzeBoundExpression(expr).tables;
    }
}
