import { isAsyncScalarFunction } from './ScalarFunctions.js';

const AGGREGATE_FUNCTION_NAMES = new Set(['COUNT', 'SUM', 'AVG', 'MIN', 'MAX']);

/**
 * Serializes any expression AST or bound expression node into a canonical structural string
 * so `PhysicalAggregate`, `PhysicalWindowAgg`, and `evaluateExpression` match precomputed results in O(1).
 *
 * @param {Object|null|undefined} node - Expression AST or bound node
 * @returns {string} Canonical expression signature
 */
export function canonicalizeExprNode(node) {
    if (!node || typeof node !== 'object') {
        return String(node);
    }

    switch (node.type) {
        case 'ASTERISK':
        case 'BoundStar':
            return '*';
        case 'IDENTIFIER':
        case 'COLUMN':
        case 'BoundColumn': {
            const qualifier = node.tableAlias || node.table || node.tableName || '';
            const col = node.column || node.name || '';
            const level = node.outerLevel || 0;
            return `col(${qualifier}.${col}@${level})`;
        }
        case 'LITERAL':
        case 'BoundLiteral': {
            const valStr = typeof node.value === 'bigint' ? `${node.value}n` : JSON.stringify(node.value);
            return `lit(${typeof node.value}:${valStr})`;
        }
        case 'PARAMETER':
        case 'BoundParameter':
            return `param(${node.index ?? node.name})`;
        case 'BINARY_EXPRESSION':
        case 'BoundBinaryExpression':
            return `bin(${node.operator || node.op},${canonicalizeExprNode(node.left)},${canonicalizeExprNode(node.right)})`;
        case 'UNARY_EXPRESSION':
        case 'BoundUnaryExpression':
            return `un(${node.operator || node.op},${canonicalizeExprNode(node.right || node.operand)})`;
        case 'CAST_EXPRESSION':
        case 'BoundCastExpression': {
            const dt = node.targetType?.dataType || node.dataType || '';
            const len = node.targetType?.maxLength ?? node.maxLength ?? '';
            return `cast(${canonicalizeExprNode(node.expression)},${dt}:${len})`;
        }
        case 'CASE_EXPRESSION':
        case 'BoundCaseExpression': {
            const base = canonicalizeExprNode(node.baseExpression);
            const cases = (node.cases || [])
                .map(c => `${canonicalizeExprNode(c.condition)}=>${canonicalizeExprNode(c.result)}`)
                .join(',');
            const elsePart = canonicalizeExprNode(node.elseResult);
            return `case(${base},[${cases}],${elsePart})`;
        }
        case 'COALESCE_EXPRESSION':
        case 'BoundCoalesceExpression':
            return `coalesce(${(node.arguments || []).map(canonicalizeExprNode).join(',')})`;
        case 'NULLIF_EXPRESSION':
        case 'BoundNullIfExpression':
            return `nullif(${canonicalizeExprNode(node.left)},${canonicalizeExprNode(node.right)})`;
        case 'AT_TIME_ZONE_EXPRESSION':
        case 'BoundAtTimeZoneExpression':
            return `atz(${canonicalizeExprNode(node.expression)},${canonicalizeExprNode(node.timezone)})`;
        case 'BETWEEN_EXPRESSION':
        case 'BoundBetweenExpression':
            return `between(${Boolean(node.negated)},${canonicalizeExprNode(node.left)},${canonicalizeExprNode(node.lowerBound)},${canonicalizeExprNode(node.upperBound)})`;
        case 'IS_NULL_EXPRESSION':
        case 'BoundIsNullExpression':
            return `isnull(${Boolean(node.negated)},${canonicalizeExprNode(node.left)})`;
        case 'IS_DISTINCT_FROM_EXPRESSION':
        case 'BoundIsDistinctFromExpression':
            return `isdistinct(${Boolean(node.isNot)},${canonicalizeExprNode(node.left)},${canonicalizeExprNode(node.right)})`;
        case 'IS_BOOLEAN_TEST_EXPRESSION':
        case 'BoundIsBooleanTestExpression':
            return `isbool(${Boolean(node.isNot)},${node.target},${canonicalizeExprNode(node.left)})`;
        case 'ARRAY_QUANTIFIED_EXPRESSION':
        case 'BoundArrayQuantifiedExpression':
            return `arrq(${node.operator},${node.quantifier},${canonicalizeExprNode(node.left)},${canonicalizeExprNode(node.arrayExpr)})`;
        case 'IN_LIST_EXPRESSION':
        case 'BoundInListExpression':
            return `in(${Boolean(node.negated)},${canonicalizeExprNode(node.left)},[${(node.values || []).map(canonicalizeExprNode).join(',')}])`;
        case 'FUNCTION_CALL':
        case 'BoundFunction': {
            const fnName = (node.functionName || node.name || '').toUpperCase();
            const args = (node.arguments || node.args || []).map(canonicalizeExprNode).join(',');
            const distinctTag = node.distinct ? 'DISTINCT:' : '';
            const filterTag = node.filter ? `,filter:${canonicalizeExprNode(node.filter)}` : '';
            return `fn(${fnName},${distinctTag}[${args}]${filterTag})`;
        }
        case 'WINDOW_FUNCTION_EXPRESSION':
        case 'BoundWindowFunction': {
            const fnName = (node.functionName || node.name || '').toUpperCase();
            const args = (node.arguments || node.args || []).map(canonicalizeExprNode).join(',');
            const filterTag = node.filter ? `,filter:${canonicalizeExprNode(node.filter)}` : '';
            const partTag = (node.partitionBy || node.over?.partitionBy || []).map(canonicalizeExprNode).join(',');
            const orderTag = (node.orderBy || node.over?.orderBy || [])
                .map(o => {
                    const dir = (o.direction || o.order || 'ASC').toUpperCase();
                    const nulls = (o.nullsOrder || (dir === 'DESC' ? 'FIRST' : 'LAST')).toUpperCase();
                    return `${canonicalizeExprNode(o.expression)}:${dir}:${nulls}`;
                })
                .join(',');
            const frame = node.frame || node.over?.frame || null;
            const frameStr = frame
                ? `${frame.mode}:${frame.start?.type}:${canonicalizeExprNode(frame.start?.offset)}..${frame.end?.type || 'CURRENT_ROW'}:${canonicalizeExprNode(frame.end?.offset)}`
                : 'default';
            return `win(${fnName},[${args}]${filterTag},part:[${partTag}],ord:[${orderTag}],frame:${frameStr})`;
        }
        default:
            return JSON.stringify(node, (_k, v) => (typeof v === 'bigint' ? `${v}n` : v));
    }
}

/**
 * Checks recursively whether a bound expression node requires asynchronous evaluation
 * (either a nested subquery or an async scalar function such as SLEEP/NEXTVAL).
 *
 * @param {Object|null|undefined} node - Expression AST or bound node
 * @returns {boolean}
 */
export function exprContainsSubquery(node) {
    if (!node || typeof node !== 'object') {
        return false;
    }
    if (
        node.type === 'BoundSubqueryExists' ||
        node.type === 'BoundScalarSubquery' ||
        node.type === 'BoundSubqueryIn' ||
        node.type === 'BoundSubqueryAny' ||
        node.type === 'BoundSubqueryAll' ||
        node.type === 'SUBQUERY' ||
        node.type === 'EXISTS_EXPRESSION'
    ) {
        return true;
    }
    if (Array.isArray(node)) {
        return node.some(exprContainsSubquery);
    }
    for (const [k, v] of Object.entries(node)) {
        if (k === 'subquery') continue;
        if (v && typeof v === 'object' && exprContainsSubquery(v)) {
            return true;
        }
    }
    return false;
}

/**
 * Checks recursively whether a bound expression node requires asynchronous evaluation
 * (either a nested subquery or an async scalar function such as SLEEP/NEXTVAL).
 *
 * @param {Object|null|undefined} node - Expression AST or bound node
 * @returns {boolean}
 */
export function exprContainsAsync(node) {
    if (!node || typeof node !== 'object') {
        return false;
    }
    if (exprContainsSubquery(node)) {
        return true;
    }
    if (node.type === 'FUNCTION_CALL' || node.type === 'BoundFunction') {
        const fnName = (node.functionName || node.name || '').toUpperCase();
        if (isAsyncScalarFunction(fnName)) {
            return true;
        }
    }
    if (Array.isArray(node)) {
        return node.some(exprContainsAsync);
    }
    for (const [k, v] of Object.entries(node)) {
        if (k === 'subquery') continue;
        if (v && typeof v === 'object' && exprContainsAsync(v)) {
            return true;
        }
    }
    return false;
}

/**
 * Builds the deterministic lookup key for an aggregate call expression (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`).
 *
 * @param {Object} expr - `FUNCTION_CALL` or `BoundFunction` AST node
 * @returns {string} Canonical aggregate expression key
 */
export function buildAggregateExprKey(expr) {
    return canonicalizeExprNode(expr);
}

/**
 * Walks one or more expression roots (SELECT items, HAVING predicate, ORDER BY expressions)
 * and extracts every deduplicated aggregate function descriptor needed for streaming execution.
 * Stops before descending into nested subquery ASTs, which own independent aggregate scopes.
 *
 * @param {Array<Object|null|undefined>} roots - Expression or wrapper nodes to scan
 * @returns {Array<{ key: string, expr: Object, functionName: string, distinct: boolean, isStar: boolean, argExpr: Object|null, hasSubquery: boolean }>}
 */
export function collectAggregateExpressions(roots) {
    const seen = new Map();

    const walk = (node) => {
        if (!node || typeof node !== 'object') {
            return;
        }
        if (Array.isArray(node)) {
            for (const item of node) {
                walk(item);
            }
            return;
        }
        if (node.boundExpression) {
            walk(node.boundExpression);
            return;
        }
        if (
            node.type === 'BoundSubqueryExists' ||
            node.type === 'BoundScalarSubquery' ||
            node.type === 'BoundSubqueryIn' ||
            node.type === 'BoundSubqueryAny' ||
            node.type === 'BoundSubqueryAll' ||
            node.type === 'SUBQUERY' ||
            node.type === 'EXISTS_EXPRESSION' ||
            node.type === 'SELECT_STATEMENT' ||
            node.type === 'BoundSelect'
        ) {
            return;
        }

        if (node.type === 'FUNCTION_CALL' || node.type === 'BoundFunction') {
            const functionName = (node.functionName || node.name || '').toUpperCase();
            if (AGGREGATE_FUNCTION_NAMES.has(functionName)) {
                const args = node.arguments || node.args || [];
                const arg0 = args[0] ?? null;
                const isStar = Boolean(arg0 && (arg0.type === 'ASTERISK' || arg0.type === 'BoundStar'));
                const key = buildAggregateExprKey(node);
                if (!seen.has(key)) {
                    seen.set(key, {
                        key,
                        expr: node,
                        functionName,
                        distinct: Boolean(node.distinct),
                        isStar,
                        argExpr: isStar ? null : arg0,
                        filter: node.filter || null,
                        hasSubquery: (arg0 ? exprContainsSubquery(arg0) : false) ||
                            (node.filter ? exprContainsSubquery(node.filter) : false)
                    });
                }
                return;
            }
        }

        for (const v of Object.values(node)) {
            if (v && typeof v === 'object') {
                walk(v);
            }
        }
    };

    walk(roots);
    return Array.from(seen.values());
}
