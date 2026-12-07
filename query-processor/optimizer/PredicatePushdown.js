import { LogicalFilter, LogicalJoin } from '../planner/LogicalPlan.js';

const SCAN_NODE_TYPES = new Set([
    'LogicalScan',
    'LogicalVirtualScan',
    'LogicalDerivedScan',
    'LogicalTableFunctionScan',
    'PhysicalSeqScan',
    'PhysicalIndexScan',
    'PhysicalBitmapOrScan',
    'PhysicalPkScan',
    'PhysicalVirtualScan',
    'PhysicalDerivedScan',
    'PhysicalTableFunctionScan'
]);

const VOLATILE_FUNCTIONS = new Set([
    'RANDOM', 'NEXTVAL', 'SETVAL', 'CURRVAL', 'SLEEP', 'PG_SLEEP',
    'CLOCK_TIMESTAMP', 'TIMEOFDAY', 'NOW', 'CURRENT_TIMESTAMP', 'CURRENT_DATE', 'CURRENT_TIME'
]);
const SYMMETRIC_COMPARISON_OPS = new Set(['=', 'EQUAL', '<>', '!=']);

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
 * Combines a non-empty array of bound predicates with left-associative OR nodes.
 * Returns null if the list is empty.
 *
 * @param {Array<Object>} disjuncts - Bound boolean expressions
 * @returns {Object|null}
 */
export function combineDisjuncts(disjuncts) {
    if (!disjuncts || disjuncts.length === 0) return null;
    let combined = disjuncts[0];
    for (let i = 1; i < disjuncts.length; i++) {
        combined = {
            type: 'BoundBinaryExpression',
            operator: 'OR',
            left: combined,
            right: disjuncts[i],
            dataType: 'BOOLEAN'
        };
    }
    return combined;
}

/**
 * Checks whether a bound expression invokes a volatile/side-effecting function
 * or contains an unrecognized/subquery node that must not be reordered out of OR branches.
 *
 * @param {Object|null} expr - Bound expression node
 * @returns {boolean}
 */
export function containsVolatileFunction(expr) {
    if (!expr || typeof expr !== 'object') return false;
    switch (expr.type) {
        case 'BoundColumn':
        case 'BoundLiteral':
        case 'BoundStar':
        case 'BoundParameter':
            return false;
        case 'BoundBinaryExpression':
            return containsVolatileFunction(expr.left) || containsVolatileFunction(expr.right);
        case 'BoundUnaryExpression':
            return containsVolatileFunction(expr.operand || expr.right);
        case 'BoundInListExpression':
            return containsVolatileFunction(expr.left) || (expr.values || []).some(v => containsVolatileFunction(v));
        case 'BoundFunction':
        case 'BoundFunctionCall': {
            const fnName = (expr.name || expr.functionName || '').toUpperCase();
            if (VOLATILE_FUNCTIONS.has(fnName)) return true;
            return (expr.args || expr.arguments || []).some(arg => containsVolatileFunction(arg)) ||
                Boolean(expr.filter && containsVolatileFunction(expr.filter));
        }
        case 'BoundWindowFunction': {
            const fnName = (expr.name || expr.functionName || '').toUpperCase();
            if (VOLATILE_FUNCTIONS.has(fnName)) return true;
            return (expr.args || expr.arguments || []).some(arg => containsVolatileFunction(arg)) ||
                Boolean(expr.filter && containsVolatileFunction(expr.filter)) ||
                (expr.partitionBy || []).some(p => containsVolatileFunction(p)) ||
                (expr.orderBy || []).some(o => containsVolatileFunction(o.expression));
        }
        case 'BoundCastExpression':
            return containsVolatileFunction(expr.expression);
        case 'BoundAtTimeZoneExpression':
            return containsVolatileFunction(expr.expression) || containsVolatileFunction(expr.timezone);
        case 'BoundCoalesceExpression':
            return (expr.arguments || []).some(arg => containsVolatileFunction(arg));
        case 'BoundNullIfExpression':
            return containsVolatileFunction(expr.left) || containsVolatileFunction(expr.right);
        case 'BoundCaseExpression':
            return containsVolatileFunction(expr.baseExpression) ||
                (expr.cases || []).some(c => containsVolatileFunction(c.condition) || containsVolatileFunction(c.result)) ||
                containsVolatileFunction(expr.elseResult);
        case 'BoundBetweenExpression':
            return containsVolatileFunction(expr.left) ||
                containsVolatileFunction(expr.lowerBound) ||
                containsVolatileFunction(expr.upperBound);
        case 'BoundIsNullExpression':
        case 'BoundIsBooleanTestExpression':
            return containsVolatileFunction(expr.left);
        case 'BoundIsDistinctFromExpression':
            return containsVolatileFunction(expr.left) || containsVolatileFunction(expr.right);
        case 'BoundArrayQuantifiedExpression':
            return containsVolatileFunction(expr.left) || containsVolatileFunction(expr.arrayExpr);
        case 'BoundArrayLiteral':
            return (expr.elements || []).some(el => containsVolatileFunction(el));
        case 'BoundSubscriptExpression':
            return containsVolatileFunction(expr.target) || containsVolatileFunction(expr.index);
        case 'BoundLikeExpression':
            return containsVolatileFunction(expr.left || expr.expression) ||
                containsVolatileFunction(expr.right || expr.pattern);
        default:
            // Conservative bailout on subqueries or unknown nodes preserves short-circuit / evaluation count semantics.
            return true;
    }
}

/**
 * Checks structural equivalence of two bound predicates, allowing commutative operand swaps
 * for symmetric equality/inequality operators so `a = b` and `b = a` match across OR branches.
 *
 * @param {Object|null} a - First bound expression
 * @param {Object|null} b - Second bound expression
 * @returns {boolean}
 */
function arePredicatesEquivalent(a, b) {
    if (a === b) return true;
    if (!a || !b || a.type !== b.type) return false;

    switch (a.type) {
        case 'BoundStar':
            return true;
        case 'BoundColumn':
            return a.column?.toLowerCase() === b.column?.toLowerCase() &&
                a.table?.toLowerCase() === b.table?.toLowerCase() &&
                (a.schema?.toLowerCase() ?? null) === (b.schema?.toLowerCase() ?? null) &&
                (a.outerLevel || 0) === (b.outerLevel || 0);
        case 'BoundLiteral': {
            if (a.dataType !== b.dataType) return false;
            if (a.value === b.value) return true;
            if (
                a.value !== null && b.value !== null &&
                typeof a.value === 'object' && typeof b.value === 'object' &&
                a.value.constructor === b.value.constructor
            ) {
                return String(a.value) === String(b.value);
            }
            return false;
        }
        case 'BoundParameter':
            return a.index === b.index;
        case 'BoundBinaryExpression': {
            if (a.operator !== b.operator) return false;
            if (arePredicatesEquivalent(a.left, b.left) && arePredicatesEquivalent(a.right, b.right)) {
                return true;
            }
            return SYMMETRIC_COMPARISON_OPS.has(a.operator) &&
                arePredicatesEquivalent(a.left, b.right) &&
                arePredicatesEquivalent(a.right, b.left);
        }
        case 'BoundUnaryExpression':
            return a.operator === b.operator &&
                arePredicatesEquivalent(a.operand || a.right, b.operand || b.right);
        case 'BoundFunction':
        case 'BoundFunctionCall': {
            const aArgs = a.args || a.arguments || [];
            const bArgs = b.args || b.arguments || [];
            return (a.name || a.functionName)?.toUpperCase() === (b.name || b.functionName)?.toUpperCase() &&
                Boolean(a.distinct) === Boolean(b.distinct) &&
                aArgs.length === bArgs.length &&
                aArgs.every((arg, i) => arePredicatesEquivalent(arg, bArgs[i]));
        }
        case 'BoundCastExpression':
            return a.targetType?.dataType === b.targetType?.dataType &&
                a.targetType?.maxLength === b.targetType?.maxLength &&
                a.targetType?.precision === b.targetType?.precision &&
                a.targetType?.scale === b.targetType?.scale &&
                arePredicatesEquivalent(a.expression, b.expression);
        case 'BoundAtTimeZoneExpression':
            return arePredicatesEquivalent(a.expression, b.expression) &&
                arePredicatesEquivalent(a.timezone, b.timezone);
        case 'BoundCoalesceExpression': {
            const aArgs = a.arguments || [];
            const bArgs = b.arguments || [];
            return aArgs.length === bArgs.length &&
                aArgs.every((arg, i) => arePredicatesEquivalent(arg, bArgs[i]));
        }
        case 'BoundNullIfExpression':
            return arePredicatesEquivalent(a.left, b.left) &&
                arePredicatesEquivalent(a.right, b.right);
        case 'BoundBetweenExpression':
            return Boolean(a.negated) === Boolean(b.negated) &&
                arePredicatesEquivalent(a.left, b.left) &&
                arePredicatesEquivalent(a.lowerBound, b.lowerBound) &&
                arePredicatesEquivalent(a.upperBound, b.upperBound);
        case 'BoundIsNullExpression':
            return Boolean(a.isNot) === Boolean(b.isNot) &&
                arePredicatesEquivalent(a.left, b.left);
        case 'BoundIsBooleanTestExpression':
            return a.target === b.target &&
                Boolean(a.isNot) === Boolean(b.isNot) &&
                arePredicatesEquivalent(a.left, b.left);
        case 'BoundIsDistinctFromExpression':
            return Boolean(a.isNot) === Boolean(b.isNot) && (
                (arePredicatesEquivalent(a.left, b.left) && arePredicatesEquivalent(a.right, b.right)) ||
                (arePredicatesEquivalent(a.left, b.right) && arePredicatesEquivalent(a.right, b.left))
            );
        case 'BoundArrayQuantifiedExpression':
            return a.operator === b.operator &&
                a.quantifier === b.quantifier &&
                arePredicatesEquivalent(a.left, b.left) &&
                arePredicatesEquivalent(a.arrayExpr, b.arrayExpr);
        case 'BoundArrayLiteral': {
            const aElems = a.elements || [];
            const bElems = b.elements || [];
            return a.elementType === b.elementType &&
                aElems.length === bElems.length &&
                aElems.every((el, i) => arePredicatesEquivalent(el, bElems[i]));
        }
        case 'BoundSubscriptExpression':
            return arePredicatesEquivalent(a.target, b.target) &&
                arePredicatesEquivalent(a.index, b.index);
        case 'BoundInListExpression': {
            const aVals = a.values || [];
            const bVals = b.values || [];
            return Boolean(a.negated) === Boolean(b.negated) &&
                arePredicatesEquivalent(a.left, b.left) &&
                aVals.length === bVals.length &&
                aVals.every((v, i) => arePredicatesEquivalent(v, bVals[i]));
        }
        case 'BoundCaseExpression': {
            const aCases = a.cases || [];
            const bCases = b.cases || [];
            return arePredicatesEquivalent(a.baseExpression, b.baseExpression) &&
                aCases.length === bCases.length &&
                aCases.every((c, i) =>
                    arePredicatesEquivalent(c.condition, bCases[i].condition) &&
                    arePredicatesEquivalent(c.result, bCases[i].result)
                ) &&
                arePredicatesEquivalent(a.elseResult, b.elseResult);
        }
        case 'BoundLikeExpression':
            return arePredicatesEquivalent(a.left || a.expression, b.left || b.expression) &&
                arePredicatesEquivalent(a.right || a.pattern, b.right || b.pattern);
        default:
            return false;
    }
}

/**
 * Recursively flattens a disjunction tree (`OR`) into its branch expressions.
 *
 * @param {Object} expr - Bound expression node
 * @param {Array<Object>} [out=[]] - Accumulator
 * @returns {Array<Object>}
 */
function splitOrDisjuncts(expr, out = []) {
    if (expr && expr.type === 'BoundBinaryExpression' && expr.operator === 'OR') {
        splitOrDisjuncts(expr.left, out);
        splitOrDisjuncts(expr.right, out);
    } else if (expr) {
        out.push(expr);
    }
    return out;
}

/**
 * Returns true if a conjunct can be safely hoisted out of every branch of an OR disjunction
 * without changing side effects, correlation scope, or evaluation error semantics.
 *
 * @param {Object} expr - Candidate bound conjunct
 * @returns {boolean}
 */
function isFactorableConjunct(expr) {
    if (!expr || containsVolatileFunction(expr)) return false;
    const { hasSubquery, hasOuterRef, unpushable } = analyzeBoundExpression(expr);
    return !hasSubquery && !hasOuterRef && !unpushable;
}

/**
 * Splits conjunctive (`AND`) predicates while factoring common conjuncts out of `OR` disjunctions.
 *
 * @param {Object} expr - Bound predicate expression
 * @param {Array<Object>} [out=[]] - Accumulator
 * @returns {Array<Object>}
 */
export function splitConjunctsWithFactoring(expr, out = []) {
    if (!expr) return out;
    if (expr.type === 'BoundBinaryExpression' && expr.operator === 'AND') {
        splitConjunctsWithFactoring(expr.left, out);
        splitConjunctsWithFactoring(expr.right, out);
    } else if (expr.type === 'BoundBinaryExpression' && expr.operator === 'OR') {
        out.push(...factorCommonConjunctsFromOr(expr));
    } else {
        out.push(expr);
    }
    return out;
}

/**
 * Factors deterministic conjuncts that appear in every branch of an `OR` disjunction
 * out into top-level conjunctive predicates (`(C AND A) OR (C AND B) -> C AND (A OR B)`),
 * allowing single-table filters and equi-join keys (such as TPC-H Q19) to be pushed down
 * and planned as HashJoins.
 *
 * @param {Object} orExpr - Bound `OR` expression
 * @returns {Array<Object>} Array of factored top-level conjuncts (ending with residual OR if needed)
 */
export function factorCommonConjunctsFromOr(orExpr) {
    const branches = splitOrDisjuncts(orExpr);
    if (branches.length < 2 || branches.length > 128) {
        return [orExpr];
    }

    const branchConjuncts = branches.map(b => splitConjunctsWithFactoring(b));
    const common = [];

    for (const cand of branchConjuncts[0]) {
        if (!isFactorableConjunct(cand)) continue;
        if (common.some(c => arePredicatesEquivalent(c, cand))) continue;
        if (branchConjuncts.slice(1).every(conjs => conjs.some(c => arePredicatesEquivalent(c, cand)))) {
            common.push(cand);
        }
    }

    if (common.length === 0) {
        return [orExpr];
    }

    const residualBranches = [];
    for (const conjs of branchConjuncts) {
        const remaining = conjs.filter(c => !common.some(cm => arePredicatesEquivalent(cm, c)));
        // SQL 3VL absorption (P OR (P AND Q) <=> P) holds for all truth values including UNKNOWN.
        if (remaining.length === 0) {
            return common;
        }
        residualBranches.push(combineConjuncts(remaining));
    }

    return [...common, combineDisjuncts(residualBranches)];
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
        if (
            cur.type === 'LogicalHashSemiJoin' ||
            cur.type === 'LogicalHashAntiJoin' ||
            cur.type === 'PhysicalHashSemiJoin' ||
            cur.type === 'PhysicalHashAntiJoin'
        ) {
            walk(cur.children?.[0]);
            return;
        }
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
            if (expr.filter) {
                collectTablesFromExpr(expr.filter, tableRefMap, subqueryDepth, flags);
            }
            return;

        case 'BoundWindowFunction':
            for (const arg of expr.args || expr.arguments || []) {
                collectTablesFromExpr(arg, tableRefMap, subqueryDepth, flags);
            }
            if (expr.filter) {
                collectTablesFromExpr(expr.filter, tableRefMap, subqueryDepth, flags);
            }
            for (const p of expr.partitionBy || []) {
                collectTablesFromExpr(p, tableRefMap, subqueryDepth, flags);
            }
            for (const o of expr.orderBy || []) {
                collectTablesFromExpr(o.expression, tableRefMap, subqueryDepth, flags);
            }
            return;

        case 'BoundCastExpression':
            collectTablesFromExpr(expr.expression, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundAtTimeZoneExpression':
            collectTablesFromExpr(expr.expression, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.timezone, tableRefMap, subqueryDepth, flags);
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
        case 'BoundIsBooleanTestExpression':
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundIsDistinctFromExpression':
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.right, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundArrayQuantifiedExpression':
            collectTablesFromExpr(expr.left, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.arrayExpr, tableRefMap, subqueryDepth, flags);
            return;

        case 'BoundArrayLiteral':
            for (const el of expr.elements || []) {
                collectTablesFromExpr(el, tableRefMap, subqueryDepth, flags);
            }
            return;

        case 'BoundSubscriptExpression':
            collectTablesFromExpr(expr.target, tableRefMap, subqueryDepth, flags);
            collectTablesFromExpr(expr.index, tableRefMap, subqueryDepth, flags);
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

    for (const d of boundNode.distinctOn || []) {
        collectTablesFromExpr(d, tableRefMap, subqueryDepth, flags);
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

const EQUALITY_OPERATORS = new Set(['=', 'EQUAL']);
const FLATTENABLE_JOIN_TYPES = new Set(['CROSS', 'INNER', 'INNER JOIN']);
const NON_FLATTENABLE_COND_TYPES = new Set(['BoundJoinCondition', 'USING_CONDITION', 'NATURAL_CONDITION']);

/**
 * Checks whether a bound predicate is a top-level equality comparison (`=`).
 * @param {Object} expr - Bound expression node
 * @returns {boolean}
 */
function isEqualityPredicate(expr) {
    return Boolean(
        expr &&
        expr.type === 'BoundBinaryExpression' &&
        EQUALITY_OPERATORS.has(expr.operator)
    );
}

/**
 * Checks whether a single-table equality predicate directly constrains a leaf scan's
 * primary key column (allowing O(1) PhysicalPkScan anchor selection).
 * @param {Object} expr - Single-table bound predicate
 * @param {Object} leafNode - Leaf logical node
 * @returns {boolean}
 */
function isPrimaryKeyEquality(expr, leafNode) {
    if (!isEqualityPredicate(expr)) return false;
    const pkCol = leafNode?.tableDescriptor?.primaryKey;
    if (!pkCol) return false;
    const pkLower = pkCol.toLowerCase();
    const isPkCol = (n) => n?.type === 'BoundColumn' && n.column?.toLowerCase() === pkLower;
    const isConst = (n) => n?.type === 'BoundLiteral' || n?.type === 'BoundParameter';
    return (isPkCol(expr.left) && isConst(expr.right)) || (isConst(expr.left) && isPkCol(expr.right));
}

/**
 * Scores a leaf relation's selectivity as a join-ordering anchor based on its
 * pushed single-table predicates: PK equality (3) > column equality (2) > other filter (1) > unfiltered (0).
 * @param {Object} leafNode - Leaf logical node
 * @param {Array<Object>} singlePreds - Single-table predicates targeting this leaf
 * @returns {number}
 */
function computeLeafAnchorScore(leafNode, singlePreds) {
    let score = leafNode?.type === 'LogicalFilter' ? 1 : 0;
    for (const pred of singlePreds) {
        if (isPrimaryKeyEquality(pred, leafNode)) {
            return 3;
        }
        if (isEqualityPredicate(pred)) {
            score = Math.max(score, 2);
        } else {
            score = Math.max(score, 1);
        }
    }
    return score;
}

/**
 * Logical optimization pass that pushes filter predicates as close to base scans
 * as possible, promotes cross-join WHERE join predicates into INNER joins, and
 * applies connected greedy join ordering to multi-way CROSS/INNER join chains.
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
        return this._pushdownFilters(logicalNode, new Map());
    }

    _pushdownFilters(node, cteOptimized = new Map()) {
        if (!node) return null;

        const optimizedChildren = node.children.map(child => this._pushdownFilters(child, cteOptimized));
        const newNode = this._cloneNodeWithChildren(node, optimizedChildren);

        if (newNode.type === 'LogicalDerivedScan' && newNode.subqueryPlan) {
            if (newNode.cteId && cteOptimized.has(newNode.cteId)) {
                newNode.subqueryPlan = cteOptimized.get(newNode.cteId);
            } else {
                const optimizedSub = this._pushdownFilters(newNode.subqueryPlan, cteOptimized);
                newNode.subqueryPlan = optimizedSub;
                if (newNode.cteId) {
                    cteOptimized.set(newNode.cteId, optimizedSub);
                }
            }
        }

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
        splitConjunctsWithFactoring(expr, predicates);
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
            const flattened = this._flattenInnerCrossJoinTree(node);
            if (flattened && flattened.leaves.length >= 3) {
                return this._reorderMultiWayJoin(flattened.leaves, [...predicates, ...flattened.joinPreds]);
            }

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

        if (node.type === 'LogicalHashSemiJoin' || node.type === 'LogicalHashAntiJoin') {
            const leftInfo = collectSubtreeTableInfo(node.children[0]);
            const leftPreds = [];
            const abovePreds = [];

            for (const condition of predicates) {
                const { tableRefs, hasSubquery, hasOuterRef, unpushable } = this._analyzeCondition(condition);
                if (
                    !hasSubquery &&
                    !hasOuterRef &&
                    !unpushable &&
                    !containsVolatileFunction(condition) &&
                    tableRefs.length > 0 &&
                    tableRefs.every(ref => matchesSubtreeTable(ref, leftInfo))
                ) {
                    leftPreds.push(condition);
                } else {
                    abovePreds.push(condition);
                }
            }

            const newLeft = leftPreds.length > 0
                ? this._pushPredicatesDown(leftPreds, node.children[0])
                : node.children[0];
            const newSemiAnti = this._cloneNodeWithChildren(node, [newLeft, node.children[1]]);
            if (abovePreds.length > 0) {
                return new LogicalFilter(newSemiAnti, combineConjuncts(abovePreds));
            }
            return newSemiAnti;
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

        if (node.type === 'LogicalDerivedScan') {
            return this._tryPushIntoDerivedScan(predicates, node);
        }

        if (node.type === 'LogicalFilter') {
            const combinedPreds = [...predicates, ...this._splitConjunctivePredicates(node.condition)];
            return this._pushPredicatesDown(combinedPreds, node.children[0]);
        }

        return new LogicalFilter(node, combineConjuncts(predicates));
    }

    /**
     * Checks whether an inner projection expression contains aggregates, window clauses,
     * subqueries, outer references, volatile functions, or unknown AST nodes that prohibit
     * rewriting outer predicates into the derived query.
     *
     * @param {Object|null} expr
     * @returns {boolean}
     */
    _isPushableDerivedProjectionExpr(expr) {
        if (!expr || typeof expr !== 'object') return false;
        if (expr.type === 'BoundStar') return false;
        if (containsVolatileFunction(expr)) return false;

        const hasForbidden = (e) => {
            if (!e || typeof e !== 'object') return false;
            if (e.isAggregate || e.isWindow || e.over || e.windowSpec) return true;
            if (typeof e.type === 'string' && e.type.includes('Window')) return true;
            switch (e.type) {
                case 'BoundColumn':
                case 'BoundLiteral':
                case 'BoundParameter':
                    return false;
                case 'BoundBinaryExpression':
                    return hasForbidden(e.left) || hasForbidden(e.right);
                case 'BoundUnaryExpression':
                    return hasForbidden(e.operand || e.right);
                case 'BoundFunction':
                case 'BoundFunctionCall':
                    return (e.args || e.arguments || []).some(hasForbidden);
                case 'BoundCastExpression':
                    return hasForbidden(e.expression);
                case 'BoundAtTimeZoneExpression':
                    return hasForbidden(e.expression) || hasForbidden(e.timezone);
                case 'BoundCoalesceExpression':
                    return (e.arguments || []).some(hasForbidden);
                case 'BoundNullIfExpression':
                    return hasForbidden(e.left) || hasForbidden(e.right);
                case 'BoundCaseExpression':
                    return hasForbidden(e.baseExpression) ||
                        (e.cases || []).some(c => hasForbidden(c.condition) || hasForbidden(c.result)) ||
                        hasForbidden(e.elseResult);
                case 'BoundBetweenExpression':
                    return hasForbidden(e.left) || hasForbidden(e.lowerBound) || hasForbidden(e.upperBound);
                case 'BoundIsNullExpression':
                case 'BoundIsBooleanTestExpression':
                    return hasForbidden(e.left);
                case 'BoundIsDistinctFromExpression':
                    return hasForbidden(e.left) || hasForbidden(e.right);
                case 'BoundInListExpression':
                    return hasForbidden(e.left) || (e.values || []).some(hasForbidden);
                case 'BoundArrayQuantifiedExpression':
                    return hasForbidden(e.left) || hasForbidden(e.arrayExpr);
                case 'BoundArrayLiteral':
                    return (e.elements || []).some(hasForbidden);
                case 'BoundSubscriptExpression':
                    return hasForbidden(e.target) || hasForbidden(e.index);
                case 'BoundLikeExpression':
                    return hasForbidden(e.left || e.expression) || hasForbidden(e.right || e.pattern);
                default:
                    return true;
            }
        };

        if (hasForbidden(expr)) return false;
        const analysis = analyzeBoundExpression(expr);
        return !analysis.hasSubquery && !analysis.hasOuterRef && !analysis.unpushable;
    }

    /**
     * Rewrites an outer predicate targeting `derivedAliasLower` by substituting each
     * outer `BoundColumn` with its corresponding inner projection expression.
     * Returns `null` if any column cannot be safely mapped.
     *
     * @param {Object} expr
     * @param {string} derivedAliasLower
     * @param {Map<string, Object|null>} colExprMap
     * @returns {Object|null}
     */
    _rewritePredicateForDerived(expr, derivedAliasLower, colExprMap) {
        if (!expr || typeof expr !== 'object') return expr;

        const cloneExpr = (node) => {
            if (!node || typeof node !== 'object') return node;
            if (Array.isArray(node)) return node.map(cloneExpr);
            // Preserve runtime wrapper values (Decimal, DateValue, UuidValue, etc.) by reference
            if (Object.getPrototypeOf(node) !== Object.prototype) return node;
            const copy = {};
            for (const key of Object.keys(node)) {
                copy[key] = cloneExpr(node[key]);
            }
            return copy;
        };

        const rewrite = (node) => {
            if (!node || typeof node !== 'object') return node;
            switch (node.type) {
                case 'BoundLiteral':
                case 'BoundParameter':
                    return node;
                case 'BoundColumn': {
                    if ((node.outerLevel || 0) > 0) return null;
                    if (node.table && node.table.toLowerCase() !== derivedAliasLower) return null;
                    const mapped = colExprMap.get(node.column?.toLowerCase());
                    if (!mapped) return null;
                    return cloneExpr(mapped);
                }
                case 'BoundBinaryExpression': {
                    const left = rewrite(node.left);
                    const right = rewrite(node.right);
                    if (!left || !right) return null;
                    return { ...node, left, right };
                }
                case 'BoundUnaryExpression': {
                    const key = node.operand !== undefined ? 'operand' : 'right';
                    const inner = rewrite(node[key]);
                    if (!inner) return null;
                    return { ...node, [key]: inner };
                }
                case 'BoundFunction':
                case 'BoundFunctionCall': {
                    const key = node.args !== undefined ? 'args' : 'arguments';
                    const args = (node[key] || []).map(rewrite);
                    if (args.some(a => a === null)) return null;
                    return { ...node, [key]: args };
                }
                case 'BoundCastExpression': {
                    const expression = rewrite(node.expression);
                    if (!expression) return null;
                    return { ...node, expression };
                }
                case 'BoundAtTimeZoneExpression': {
                    const expression = rewrite(node.expression);
                    const timezone = rewrite(node.timezone);
                    if (!expression || !timezone) return null;
                    return { ...node, expression, timezone };
                }
                case 'BoundCoalesceExpression': {
                    const args = (node.arguments || []).map(rewrite);
                    if (args.some(a => a === null)) return null;
                    return { ...node, arguments: args };
                }
                case 'BoundNullIfExpression': {
                    const left = rewrite(node.left);
                    const right = rewrite(node.right);
                    if (!left || !right) return null;
                    return { ...node, left, right };
                }
                case 'BoundCaseExpression': {
                    const baseExpression = node.baseExpression ? rewrite(node.baseExpression) : null;
                    if (node.baseExpression && !baseExpression) return null;
                    const cases = [];
                    for (const c of node.cases || []) {
                        const condition = rewrite(c.condition);
                        const result = rewrite(c.result);
                        if (!condition || !result) return null;
                        cases.push({ ...c, condition, result });
                    }
                    const elseResult = node.elseResult ? rewrite(node.elseResult) : null;
                    if (node.elseResult && !elseResult) return null;
                    return { ...node, baseExpression, cases, elseResult };
                }
                case 'BoundBetweenExpression': {
                    const left = rewrite(node.left);
                    const lowerBound = rewrite(node.lowerBound);
                    const upperBound = rewrite(node.upperBound);
                    if (!left || !lowerBound || !upperBound) return null;
                    return { ...node, left, lowerBound, upperBound };
                }
                case 'BoundIsNullExpression':
                case 'BoundIsBooleanTestExpression': {
                    const left = rewrite(node.left);
                    if (!left) return null;
                    return { ...node, left };
                }
                case 'BoundIsDistinctFromExpression': {
                    const left = rewrite(node.left);
                    const right = rewrite(node.right);
                    if (!left || !right) return null;
                    return { ...node, left, right };
                }
                case 'BoundInListExpression': {
                    const left = rewrite(node.left);
                    const values = (node.values || []).map(rewrite);
                    if (!left || values.some(v => v === null)) return null;
                    return { ...node, left, values };
                }
                case 'BoundArrayQuantifiedExpression': {
                    const left = rewrite(node.left);
                    const arrayExpr = rewrite(node.arrayExpr);
                    if (!left || !arrayExpr) return null;
                    return { ...node, left, arrayExpr };
                }
                case 'BoundArrayLiteral': {
                    const elements = (node.elements || []).map(rewrite);
                    if (elements.some(el => el === null)) return null;
                    return { ...node, elements };
                }
                case 'BoundSubscriptExpression': {
                    const target = rewrite(node.target);
                    const index = rewrite(node.index);
                    if (!target || !index) return null;
                    return { ...node, target, index };
                }
                case 'BoundLikeExpression': {
                    const leftKey = node.left !== undefined ? 'left' : 'expression';
                    const rightKey = node.right !== undefined ? 'right' : 'pattern';
                    const left = rewrite(node[leftKey]);
                    const right = rewrite(node[rightKey]);
                    if (!left || !right) return null;
                    return { ...node, [leftKey]: left, [rightKey]: right };
                }
                default:
                    return null;
            }
        };

        return rewrite(expr);
    }

    /**
     * Pushes safe outer WHERE predicates down into a view or derived-table subquery
     * (`LogicalDerivedScan`), updating both `subqueryPlan` (for EXPLAIN/Optimizer) and
     * `boundSubquery` (for runtime execution) so inner base scans can use indexes.
     *
     * @param {Array<Object>} predicates
     * @param {Object} derivedNode - LogicalDerivedScan node
     * @returns {import('../planner/LogicalPlan.js').LogicalNode}
     */
    _tryPushIntoDerivedScan(predicates, derivedNode) {
        const sub = derivedNode.boundSubquery;
        // Skip CTEs (which may be materialized or shared across references) and non-SELECT subqueries.
        if (
            derivedNode.cteId ||
            !derivedNode.subqueryPlan ||
            !sub ||
            sub.type !== 'BoundSelect' ||
            !sub.from
        ) {
            return new LogicalFilter(derivedNode, combineConjuncts(predicates));
        }

        // Do not push filters past clauses whose semantics change when rows are filtered early.
        if (
            (sub.limit !== null && sub.limit !== undefined) ||
            (sub.offset !== null && sub.offset !== undefined) ||
            sub.distinct ||
            (Array.isArray(sub.distinctOn) && sub.distinctOn.length > 0) ||
            sub.hasAggregates ||
            sub.hasWindowFunctions ||
            (Array.isArray(sub.groupBy) && sub.groupBy.length > 0) ||
            sub.having ||
            sub.forLock ||
            (Array.isArray(sub.outerModifiers) && sub.outerModifiers.length > 0)
        ) {
            return new LogicalFilter(derivedNode, combineConjuncts(predicates));
        }

        const selectList = sub.selectList || [];
        const outputCols = derivedNode.tableDescriptor?.columns || [];
        if (selectList.length === 0 || selectList.length !== outputCols.length) {
            return new LogicalFilter(derivedNode, combineConjuncts(predicates));
        }

        const colExprMap = new Map();
        for (let i = 0; i < outputCols.length; i++) {
            const colLower = outputCols[i].name.toLowerCase();
            if (colExprMap.has(colLower)) {
                // Ambiguous duplicate column name in derived output; refuse to map it.
                colExprMap.set(colLower, null);
                continue;
            }
            const innerExpr = selectList[i].boundExpression || selectList[i].expression;
            colExprMap.set(
                colLower,
                this._isPushableDerivedProjectionExpr(innerExpr) ? innerExpr : null
            );
        }

        const derivedAliasLower = (derivedNode.alias || derivedNode.tableName || '').toLowerCase();
        const pushedInnerPreds = [];
        const abovePreds = [];

        for (const cond of predicates) {
            const { tableRefs, hasSubquery, hasOuterRef, unpushable } = this._analyzeCondition(cond);
            if (
                hasSubquery ||
                hasOuterRef ||
                unpushable ||
                containsVolatileFunction(cond) ||
                tableRefs.length === 0 ||
                !tableRefs.every(ref => ref.table === derivedAliasLower)
            ) {
                abovePreds.push(cond);
                continue;
            }

            const rewritten = this._rewritePredicateForDerived(cond, derivedAliasLower, colExprMap);
            if (rewritten) {
                pushedInnerPreds.push(rewritten);
            } else {
                abovePreds.push(cond);
            }
        }

        if (pushedInnerPreds.length === 0) {
            return new LogicalFilter(derivedNode, combineConjuncts(predicates));
        }

        const pushedCond = combineConjuncts(pushedInnerPreds);
        const newBoundSubquery = {
            ...sub,
            where: sub.where ? combineConjuncts([sub.where, pushedCond]) : pushedCond
        };

        const injectBelowProject = (subNode) => {
            if (!subNode) return subNode;
            if (subNode.type === 'LogicalSort') {
                return this._cloneNodeWithChildren(subNode, [injectBelowProject(subNode.children[0])]);
            }
            if (subNode.type === 'LogicalProject') {
                return this._cloneNodeWithChildren(subNode, [new LogicalFilter(subNode.children[0], pushedCond)]);
            }
            return new LogicalFilter(subNode, pushedCond);
        };

        const injectedSubPlan = injectBelowProject(derivedNode.subqueryPlan);
        const optimizedSubPlan = this._pushdownFilters(injectedSubPlan);

        const newDerived = this._cloneNodeWithChildren(derivedNode, []);
        newDerived.subqueryPlan = optimizedSubPlan;
        newDerived.boundSubquery = newBoundSubquery;

        if (abovePreds.length > 0) {
            return new LogicalFilter(newDerived, combineConjuncts(abovePreds));
        }
        return newDerived;
    }

    /**
     * Checks whether a LogicalJoin node can participate in flat CROSS/INNER join reordering
     * without altering outer-join NULL semantics or USING/NATURAL column binding.
     * @param {Object} node - Logical node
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
     * Flattens a contiguous tree of CROSS and INNER joins into an ordered list of atomic
     * leaf subtrees (scans, filtered scans, or outer-join subtrees) and collected AND conjuncts.
     * @param {import('../planner/LogicalPlan.js').LogicalNode} node - Root join node
     * @returns {{ leaves: Array<Object>, joinPreds: Array<Object> }|null}
     */
    _flattenInnerCrossJoinTree(node) {
        if (!this._isFlattenableJoin(node)) return null;

        const leaves = [];
        const joinPreds = [];

        const walk = (cur) => {
            if (this._isFlattenableJoin(cur)) {
                if (cur.condition) {
                    joinPreds.push(...this._splitConjunctivePredicates(cur.condition));
                }
                walk(cur.children[0]);
                walk(cur.children[1]);
                return;
            }
            if (cur.type === 'LogicalFilter' && this._isFlattenableJoin(cur.children[0])) {
                joinPreds.push(...this._splitConjunctivePredicates(cur.condition));
                walk(cur.children[0]);
                return;
            }
            leaves.push(cur);
        };

        walk(node);
        return { leaves, joinPreds };
    }

    /**
     * Reorders a multi-way (>= 3 tables) CROSS/INNER join chain using connected greedy
     * join ordering to prevent exponential Cartesian products on disconnected FROM orderings
     * (e.g., 4-to-64-table comma joins). Anchors on the most selectively filtered table and
     * repeatedly attaches a remaining leaf connected via join predicates to the already-joined
     * set, promoting CROSS joins to INNER joins whenever predicates attach.
     *
     * @param {Array<import('../planner/LogicalPlan.js').LogicalNode>} leaves - Atomic join leaves
     * @param {Array<Object>} allPredicates - Combined WHERE and INNER join conjuncts
     * @returns {import('../planner/LogicalPlan.js').LogicalNode}
     */
    _reorderMultiWayJoin(leaves, allPredicates) {
        const leafCount = leaves.length;
        const leafInfos = leaves.map(leaf => collectSubtreeTableInfo(leaf));
        const leafSinglePreds = Array.from({ length: leafCount }, () => []);
        const multiLeafPreds = [];
        const leafToMultiPreds = Array.from({ length: leafCount }, () => []);
        const abovePreds = [];

        for (const condition of allPredicates) {
            const { tableRefs, hasSubquery, hasOuterRef, unpushable } = this._analyzeCondition(condition);

            if (hasSubquery || hasOuterRef || unpushable || tableRefs.length === 0) {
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
                continue;
            }

            if (matchedLeafIndices.size === 1) {
                const [onlyLeaf] = matchedLeafIndices;
                leafSinglePreds[onlyLeaf].push(condition);
            } else {
                const predIdx = multiLeafPreds.length;
                multiLeafPreds.push({
                    expr: condition,
                    leafSet: matchedLeafIndices,
                    isEquality: isEqualityPredicate(condition)
                });
                for (const leafIdx of matchedLeafIndices) {
                    leafToMultiPreds[leafIdx].push(predIdx);
                }
            }
        }

        const anchorScores = leaves.map((leaf, idx) => computeLeafAnchorScore(leaf, leafSinglePreds[idx]));
        const preparedLeaves = leaves.map((leaf, idx) =>
            leafSinglePreds[idx].length > 0
                ? this._pushPredicatesDown(leafSinglePreds[idx], leaf)
                : leaf
        );

        // Pick starting anchor: highest filter selectivity score, breaking ties by original FROM order
        let anchorIdx = 0;
        for (let i = 1; i < leafCount; i++) {
            if (anchorScores[i] > anchorScores[anchorIdx]) {
                anchorIdx = i;
            }
        }

        const joinedLeaves = new Set([anchorIdx]);
        const remaining = new Set();
        for (let i = 0; i < leafCount; i++) {
            if (i !== anchorIdx) remaining.add(i);
        }

        const usedMultiPreds = new Set();
        let currentPlan = preparedLeaves[anchorIdx];

        while (remaining.size > 0) {
            let bestIdx = -1;
            let bestTier = -1;
            let bestAnchor = -1;
            let bestEquiCount = -1;
            let bestBoundCount = -1;
            let bestBoundPreds = [];

            for (const candidate of remaining) {
                const newlyBound = [];
                let equiCount = 0;

                for (const predIdx of leafToMultiPreds[candidate]) {
                    if (usedMultiPreds.has(predIdx)) continue;
                    const pred = multiLeafPreds[predIdx];
                    let allBound = true;
                    for (const neededLeaf of pred.leafSet) {
                        if (neededLeaf !== candidate && !joinedLeaves.has(neededLeaf)) {
                            allBound = false;
                            break;
                        }
                    }
                    if (allBound) {
                        newlyBound.push(predIdx);
                        if (pred.isEquality) equiCount++;
                    }
                }

                const boundCount = newlyBound.length;
                // Prefer equi-join connected > non-equi connected > disconnected CROSS fallback
                const tier = equiCount > 0 ? 2 : (boundCount > 0 ? 1 : 0);
                const candAnchor = anchorScores[candidate];

                const isBetter =
                    bestIdx === -1 ||
                    tier > bestTier ||
                    (tier === bestTier && candAnchor > bestAnchor) ||
                    (tier === bestTier && candAnchor === bestAnchor && equiCount > bestEquiCount) ||
                    (tier === bestTier && candAnchor === bestAnchor && equiCount === bestEquiCount && boundCount > bestBoundCount) ||
                    (tier === bestTier && candAnchor === bestAnchor && equiCount === bestEquiCount && boundCount === bestBoundCount && candidate < bestIdx);

                if (isBetter) {
                    bestIdx = candidate;
                    bestTier = tier;
                    bestAnchor = candAnchor;
                    bestEquiCount = equiCount;
                    bestBoundCount = boundCount;
                    bestBoundPreds = newlyBound;
                }
            }

            for (const predIdx of bestBoundPreds) {
                usedMultiPreds.add(predIdx);
            }

            if (bestBoundPreds.length > 0) {
                const joinCond = combineConjuncts(bestBoundPreds.map(i => multiLeafPreds[i].expr));
                currentPlan = new LogicalJoin(currentPlan, preparedLeaves[bestIdx], 'INNER', joinCond);
            } else {
                currentPlan = new LogicalJoin(currentPlan, preparedLeaves[bestIdx], 'CROSS', null);
            }

            joinedLeaves.add(bestIdx);
            remaining.delete(bestIdx);
        }

        const leftoverPreds = [...abovePreds];
        for (let i = 0; i < multiLeafPreds.length; i++) {
            if (!usedMultiPreds.has(i)) {
                leftoverPreds.push(multiLeafPreds[i].expr);
            }
        }

        if (leftoverPreds.length > 0) {
            return new LogicalFilter(currentPlan, combineConjuncts(leftoverPreds));
        }
        return currentPlan;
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
