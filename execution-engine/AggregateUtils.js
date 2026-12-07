import ValidationError from './errors/ValidationError.js';
import {
    Decimal,
    isDecimal,
    isNumeric,
    compareValues,
    compareSortKeys,
    serializeKeyValue,
    toStorageValue,
    fromStorageValue,
    JsonValue,
    JsonbValue,
    ArrayValue
} from './ValueUtils.js';
import { isAsyncScalarFunction, sqlValueToJsonCompatible, valueToString } from './ScalarFunctions.js';
import { getArrayElementType } from '../query-processor/binder/TypeSystem.js';

export const AGGREGATE_FUNCTION_NAMES = new Set([
    'COUNT',
    'SUM',
    'AVG',
    'MIN',
    'MAX',
    'STRING_AGG',
    'ARRAY_AGG',
    'JSON_AGG',
    'JSONB_AGG',
    'JSON_OBJECT_AGG',
    'JSONB_OBJECT_AGG',
    'BOOL_AND',
    'EVERY',
    'BOOL_OR',
    'STDDEV',
    'STDDEV_SAMP',
    'STDDEV_POP',
    'VARIANCE',
    'VAR_SAMP',
    'VAR_POP'
]);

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
            const orderTag = Array.isArray(node.orderBy) && node.orderBy.length > 0
                ? `,order:[${node.orderBy.map(o => `${canonicalizeExprNode(o.expression)}:${(o.direction || o.order || 'ASC').toUpperCase()}:${(o.nullsOrder || '').toUpperCase()}`).join(',')}]`
                : '';
            const filterTag = node.filter ? `,filter:${canonicalizeExprNode(node.filter)}` : '';
            return `fn(${fnName},${distinctTag}[${args}]${orderTag}${filterTag})`;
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
 * Builds the deterministic lookup key for an aggregate call expression.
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
 * @returns {Array<{ key: string, expr: Object, functionName: string, distinct: boolean, isStar: boolean, argExpr: Object|null, argExprs: Array<Object>, orderBy: Array<Object>|null, filter: Object|null, hasSubquery: boolean, filterHasSubquery: boolean, orderByHasSubquery: boolean }>}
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
                const argExprs = isStar ? [] : args;
                const orderBy = Array.isArray(node.orderBy) && node.orderBy.length > 0 ? node.orderBy : null;
                const filter = node.filter ?? null;
                const key = buildAggregateExprKey(node);
                if (!seen.has(key)) {
                    seen.set(key, {
                        key,
                        expr: node,
                        functionName,
                        distinct: Boolean(node.distinct),
                        isStar,
                        argExpr: isStar ? null : arg0,
                        argExprs,
                        orderBy,
                        filter,
                        hasSubquery: argExprs.some(a => exprContainsSubquery(a)),
                        filterHasSubquery: filter ? exprContainsSubquery(filter) : false,
                        orderByHasSubquery: orderBy ? orderBy.some(o => exprContainsSubquery(o.expression)) : false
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

export const STAT_AGG_NAMES = new Set([
    'STDDEV',
    'STDDEV_SAMP',
    'STDDEV_POP',
    'VARIANCE',
    'VAR_SAMP',
    'VAR_POP'
]);

export const BOOL_AGG_NAMES = new Set(['BOOL_AND', 'EVERY', 'BOOL_OR']);

/**
 * Converts a validated numeric SQL runtime value to a `Decimal` instance for exact accumulation.
 * @param {*} val
 * @returns {Decimal}
 */
export function toAggDecimal(val) {
    if (isDecimal(val)) return val;
    if (typeof val === 'bigint') return new Decimal(val.toString());
    return new Decimal(val);
}

/**
 * Updates Welford online mean/M2 variance state with a single numeric sample.
 * @param {{ count: number, mean: Decimal, m2: Decimal }} state
 * @param {Decimal} xDec
 */
export function addWelfordSample(state, xDec) {
    state.count += 1;
    const delta = xDec.minus(state.mean);
    state.mean = state.mean.plus(delta.dividedBy(state.count));
    const delta2 = xDec.minus(state.mean);
    state.m2 = state.m2.plus(delta.times(delta2));
}

/**
 * Combines two partial Welford variance states using Chan's parallel variance formula.
 * @param {{ count: number, mean: Decimal, m2: Decimal }} target
 * @param {number} partCount
 * @param {Decimal} partMean
 * @param {Decimal} partM2
 */
export function mergeWelfordState(target, partCount, partMean, partM2) {
    if (partCount === 0) return;
    if (target.count === 0) {
        target.count = partCount;
        target.mean = partMean;
        target.m2 = partM2;
        return;
    }
    const totalCount = target.count + partCount;
    const delta = partMean.minus(target.mean);
    target.mean = target.mean.plus(delta.times(partCount).dividedBy(totalCount));
    target.m2 = target.m2
        .plus(partM2)
        .plus(delta.times(delta).times(target.count).times(partCount).dividedBy(totalCount));
    target.count = totalCount;
}

/**
 * Computes final population or sample standard deviation / variance from Welford state.
 * @param {string} fnName
 * @param {number} count
 * @param {Decimal} m2
 * @returns {Decimal|null}
 */
export function finalizeStatAggregate(fnName, count, m2) {
    if (count === 0) return null;
    const isPop = fnName === 'STDDEV_POP' || fnName === 'VAR_POP';
    if (!isPop && count < 2) return null;
    const variance = isPop ? m2.dividedBy(count) : m2.dividedBy(count - 1);
    if (fnName === 'STDDEV' || fnName === 'STDDEV_SAMP' || fnName === 'STDDEV_POP') {
        return variance.sqrt();
    }
    return variance;
}

function approxValueBytes(val) {
    if (val === null || val === undefined) return 8;
    if (typeof val === 'string') return 32 + val.length * 2;
    if (typeof val === 'number' || typeof val === 'boolean' || typeof val === 'bigint') return 16;
    return 64;
}

/**
 * Validates static aggregate descriptors (arity and `DISTINCT *`) upfront.
 * @param {Array<Object>} aggSpecs
 */
export function validateAggSpecs(aggSpecs) {
    for (const spec of aggSpecs) {
        const args = spec.expr.arguments || spec.expr.args || [];
        if (spec.functionName === 'COUNT') {
            if (args.length === 0) {
                throw new ValidationError('COUNT requires an argument');
            }
            if (spec.isStar && spec.distinct) {
                throw new ValidationError('DISTINCT cannot be used with * in COUNT', '42601');
            }
        } else if (['STRING_AGG', 'JSON_OBJECT_AGG', 'JSONB_OBJECT_AGG'].includes(spec.functionName)) {
            if (args.length !== 2) {
                throw new ValidationError(`${spec.functionName} takes exactly two arguments`, '42883');
            }
        } else if (args.length !== 1) {
            throw new ValidationError(`${spec.functionName} takes exactly one argument`, '42883');
        }
    }
}

/**
 * Creates a fresh accumulator state object for one aggregate descriptor.
 * @param {Object} spec
 * @returns {Object}
 */
export function createInitialAggState(spec) {
    const fn = spec.functionName;
    if (fn === 'COUNT') {
        if (!spec.isStar && spec.distinct) {
            return { distinctSet: new Set() };
        }
        return { count: 0 };
    }
    if (fn === 'SUM' || fn === 'AVG') {
        if (spec.distinct) {
            return { distinctMap: new Map() };
        }
        return { sum: new Decimal(0), count: 0 };
    }
    if (STAT_AGG_NAMES.has(fn)) {
        if (spec.distinct) {
            return { distinctMap: new Map() };
        }
        return { count: 0, mean: new Decimal(0), m2: new Decimal(0) };
    }
    if (BOOL_AGG_NAMES.has(fn)) {
        return { hasVal: false, acc: fn === 'BOOL_OR' ? false : true };
    }
    if (fn === 'STRING_AGG') {
        if (!spec.distinct && !spec.orderBy) {
            return { hasVal: false, firstDelim: '', str: '' };
        }
        return spec.distinct ? { distinctMap: new Map() } : { entries: [] };
    }
    if (['ARRAY_AGG', 'JSON_AGG', 'JSONB_AGG', 'JSON_OBJECT_AGG', 'JSONB_OBJECT_AGG'].includes(fn)) {
        return spec.distinct ? { distinctMap: new Map() } : { entries: [] };
    }
    return { val: null, hasVal: false };
}

/**
 * Updates a single aggregate accumulator state with one row's evaluated argument(s)
 * and optional ORDER BY sort keys, returning approximate incremental heap growth in bytes.
 * @param {Object} spec
 * @param {Object} state
 * @param {Array<*>} vals
 * @param {Array<*>|null} sortKeys
 * @param {Object|null} session
 * @returns {number}
 */
export function accumulateAggState(spec, state, vals, sortKeys = null, session = null) {
    const fn = spec.functionName;
    if (spec.isStar) {
        state.count += 1;
        return 0;
    }

    if (fn === 'STRING_AGG') {
        const [rawVal, rawDelim] = vals;
        if (rawVal === null || rawVal === undefined) {
            return 0;
        }
        const valStr = valueToString(rawVal, session);
        const delimStr = (rawDelim === null || rawDelim === undefined) ? '' : valueToString(rawDelim, session);
        if (!spec.distinct && !spec.orderBy) {
            if (!state.hasVal) {
                state.hasVal = true;
                state.firstDelim = delimStr;
                state.str = valStr;
                return (valStr.length + delimStr.length) * 2;
            }
            state.str += delimStr + valStr;
            return (valStr.length + delimStr.length) * 2;
        }
        if (spec.distinct) {
            const sk = serializeKeyValue(valStr);
            if (!state.distinctMap.has(sk)) {
                state.distinctMap.set(sk, { val: valStr, delim: delimStr, sortKeys });
                return 64 + sk.length * 2 + (valStr.length + delimStr.length) * 2;
            }
            return 0;
        }
        state.entries.push({ val: valStr, delim: delimStr, sortKeys });
        return 48 + (valStr.length + delimStr.length) * 2;
    }

    if (fn === 'ARRAY_AGG') {
        const val = vals[0] === undefined ? null : vals[0];
        if (spec.distinct) {
            const sk = serializeKeyValue(val);
            if (!state.distinctMap.has(sk)) {
                state.distinctMap.set(sk, { val, sortKeys });
                return 64 + sk.length * 2 + approxValueBytes(val);
            }
            return 0;
        }
        state.entries.push(spec.orderBy ? { val, sortKeys } : val);
        return 24 + approxValueBytes(val);
    }

    if (fn === 'JSON_AGG' || fn === 'JSONB_AGG') {
        const val = vals[0] === undefined ? null : vals[0];
        const jsonVal = sqlValueToJsonCompatible(val, session);
        if (spec.distinct) {
            const sk = serializeKeyValue(val);
            if (!state.distinctMap.has(sk)) {
                state.distinctMap.set(sk, { val: jsonVal, sortKeys });
                return 64 + sk.length * 2 + approxValueBytes(val);
            }
            return 0;
        }
        state.entries.push(spec.orderBy ? { val: jsonVal, sortKeys } : jsonVal);
        return 24 + approxValueBytes(val);
    }

    if (fn === 'JSON_OBJECT_AGG' || fn === 'JSONB_OBJECT_AGG') {
        const [rawKey, rawVal] = vals;
        if (rawKey === null || rawKey === undefined) {
            throw new ValidationError('field name must not be null', '22004');
        }
        const keyStr = valueToString(rawKey, session);
        const normVal = rawVal === undefined ? null : rawVal;
        const jsonVal = sqlValueToJsonCompatible(normVal, session);
        if (spec.distinct) {
            const sk = serializeKeyValue([keyStr, normVal]);
            if (!state.distinctMap.has(sk)) {
                state.distinctMap.set(sk, { key: keyStr, val: jsonVal, sortKeys });
                return 64 + sk.length * 2 + keyStr.length * 2 + approxValueBytes(normVal);
            }
            return 0;
        }
        state.entries.push({ key: keyStr, val: jsonVal, sortKeys });
        return 48 + keyStr.length * 2 + approxValueBytes(normVal);
    }

    const val = vals[0];
    if (val === null || val === undefined) {
        return 0;
    }

    switch (fn) {
        case 'COUNT': {
            if (spec.distinct) {
                const sk = serializeKeyValue(val);
                if (!state.distinctSet.has(sk)) {
                    state.distinctSet.add(sk);
                    return 32 + sk.length * 2;
                }
                return 0;
            }
            state.count += 1;
            return 0;
        }
        case 'SUM':
        case 'AVG': {
            if (!isNumeric(val)) {
                throw new ValidationError(`${fn} requires numeric values`);
            }
            if (spec.distinct) {
                const sk = serializeKeyValue(val);
                if (!state.distinctMap.has(sk)) {
                    state.distinctMap.set(sk, val);
                    return 48 + sk.length * 2 + approxValueBytes(val);
                }
                return 0;
            }
            state.sum = state.sum.plus(toAggDecimal(val));
            state.count += 1;
            return 0;
        }
        case 'STDDEV':
        case 'STDDEV_SAMP':
        case 'STDDEV_POP':
        case 'VARIANCE':
        case 'VAR_SAMP':
        case 'VAR_POP': {
            if (!isNumeric(val)) {
                throw new ValidationError(`${fn} requires numeric values`);
            }
            if (spec.distinct) {
                const sk = serializeKeyValue(val);
                if (!state.distinctMap.has(sk)) {
                    state.distinctMap.set(sk, val);
                    return 48 + sk.length * 2 + approxValueBytes(val);
                }
                return 0;
            }
            addWelfordSample(state, toAggDecimal(val));
            return 0;
        }
        case 'BOOL_AND':
        case 'EVERY': {
            if (typeof val !== 'boolean') {
                throw new ValidationError(`${fn} requires boolean values`, '42883');
            }
            if (!state.hasVal) {
                state.hasVal = true;
                state.acc = val;
            } else {
                state.acc = state.acc && val;
            }
            return 0;
        }
        case 'BOOL_OR': {
            if (typeof val !== 'boolean') {
                throw new ValidationError(`${fn} requires boolean values`, '42883');
            }
            if (!state.hasVal) {
                state.hasVal = true;
                state.acc = val;
            } else {
                state.acc = state.acc || val;
            }
            return 0;
        }
        case 'MIN': {
            if (!state.hasVal || compareValues(val, state.val) < 0) {
                state.val = val;
                state.hasVal = true;
            }
            return 0;
        }
        case 'MAX': {
            if (!state.hasVal || compareValues(val, state.val) > 0) {
                state.val = val;
                state.hasVal = true;
            }
            return 0;
        }
        default:
            return 0;
    }
}

function encodeSortKeysForSpill(sortKeys) {
    return Array.isArray(sortKeys) ? sortKeys.map(toStorageValue) : null;
}

function decodeSortKeysFromSpill(rawKeys) {
    return Array.isArray(rawKeys) ? rawKeys.map(fromStorageValue) : null;
}

/**
 * Serializes a single aggregate accumulator state into a JSON-safe payload for partition spilling.
 * @param {Object} spec
 * @param {Object} state
 * @returns {Object}
 */
export function serializeAggState(spec, state) {
    const fn = spec.functionName;
    if (fn === 'COUNT') {
        if (!spec.isStar && spec.distinct) {
            return { t: 'ds', keys: Array.from(state.distinctSet) };
        }
        return { t: 'c', n: state.count };
    }
    if (fn === 'SUM' || fn === 'AVG') {
        if (spec.distinct) {
            return {
                t: 'd',
                entries: Array.from(state.distinctMap.entries()).map(([k, v]) => [k, toStorageValue(v)])
            };
        }
        return { t: 's', sum: state.sum.toString(), n: state.count };
    }
    if (STAT_AGG_NAMES.has(fn)) {
        if (spec.distinct) {
            return {
                t: 'd',
                entries: Array.from(state.distinctMap.entries()).map(([k, v]) => [k, toStorageValue(v)])
            };
        }
        return { t: 'w', n: state.count, mean: state.mean.toString(), m2: state.m2.toString() };
    }
    if (BOOL_AGG_NAMES.has(fn)) {
        return { t: 'b', hasVal: state.hasVal, acc: state.acc };
    }
    if (fn === 'STRING_AGG') {
        if (!spec.distinct && !spec.orderBy) {
            return { t: 'sa', hasVal: state.hasVal, firstDelim: state.firstDelim, str: state.str };
        }
        if (spec.distinct) {
            return {
                t: 'dsa',
                entries: Array.from(state.distinctMap.entries()).map(([k, e]) => [
                    k,
                    { val: e.val, delim: e.delim, sortKeys: encodeSortKeysForSpill(e.sortKeys) }
                ])
            };
        }
        return {
            t: 'esa',
            entries: state.entries.map(e => ({ val: e.val, delim: e.delim, sortKeys: encodeSortKeysForSpill(e.sortKeys) }))
        };
    }
    if (fn === 'ARRAY_AGG') {
        if (spec.distinct) {
            return {
                t: 'dcol',
                entries: Array.from(state.distinctMap.entries()).map(([k, e]) => [
                    k,
                    { val: toStorageValue(e.val), sortKeys: encodeSortKeysForSpill(e.sortKeys) }
                ])
            };
        }
        return {
            t: 'ecol',
            hasOrder: Boolean(spec.orderBy),
            entries: spec.orderBy
                ? state.entries.map(e => ({ val: toStorageValue(e.val), sortKeys: encodeSortKeysForSpill(e.sortKeys) }))
                : state.entries.map(toStorageValue)
        };
    }
    if (fn === 'JSON_AGG' || fn === 'JSONB_AGG') {
        if (spec.distinct) {
            return {
                t: 'dcol',
                entries: Array.from(state.distinctMap.entries()).map(([k, e]) => [
                    k,
                    { val: e.val, sortKeys: encodeSortKeysForSpill(e.sortKeys) }
                ])
            };
        }
        return {
            t: 'ecol',
            hasOrder: Boolean(spec.orderBy),
            entries: spec.orderBy
                ? state.entries.map(e => ({ val: e.val, sortKeys: encodeSortKeysForSpill(e.sortKeys) }))
                : state.entries
        };
    }
    if (fn === 'JSON_OBJECT_AGG' || fn === 'JSONB_OBJECT_AGG') {
        if (spec.distinct) {
            return {
                t: 'dobj',
                entries: Array.from(state.distinctMap.entries()).map(([k, e]) => [
                    k,
                    { key: e.key, val: e.val, sortKeys: encodeSortKeysForSpill(e.sortKeys) }
                ])
            };
        }
        return {
            t: 'eobj',
            entries: state.entries.map(e => ({ key: e.key, val: e.val, sortKeys: encodeSortKeysForSpill(e.sortKeys) }))
        };
    }
    return {
        t: 'm',
        hasVal: state.hasVal,
        val: state.hasVal ? toStorageValue(state.val) : null
    };
}

/**
 * Merges one serialized partial aggregate state into an in-memory target state.
 * @param {Object} spec
 * @param {Object} target
 * @param {Object} part
 */
export function mergePartialAggState(spec, target, part) {
    if (!part) return;
    const fn = spec.functionName;

    if (part.t === 'ds') {
        for (const k of part.keys) target.distinctSet.add(k);
    } else if (part.t === 'c') {
        target.count += part.n;
    } else if (part.t === 'd') {
        for (const [k, rawVal] of part.entries) {
            if (!target.distinctMap.has(k)) {
                target.distinctMap.set(k, fromStorageValue(rawVal));
            }
        }
    } else if (part.t === 's') {
        target.sum = target.sum.plus(new Decimal(part.sum));
        target.count += part.n;
    } else if (part.t === 'w') {
        mergeWelfordState(target, part.n, new Decimal(part.mean), new Decimal(part.m2));
    } else if (part.t === 'b') {
        if (part.hasVal) {
            if (!target.hasVal) {
                target.hasVal = true;
                target.acc = part.acc;
            } else {
                target.acc = fn === 'BOOL_OR' ? (target.acc || part.acc) : (target.acc && part.acc);
            }
        }
    } else if (part.t === 'sa') {
        if (part.hasVal) {
            if (!target.hasVal) {
                target.hasVal = true;
                target.firstDelim = part.firstDelim;
                target.str = part.str;
            } else {
                target.str += part.firstDelim + part.str;
            }
        }
    } else if (part.t === 'dsa') {
        for (const [k, e] of part.entries) {
            if (!target.distinctMap.has(k)) {
                target.distinctMap.set(k, {
                    val: e.val,
                    delim: e.delim,
                    sortKeys: decodeSortKeysFromSpill(e.sortKeys)
                });
            }
        }
    } else if (part.t === 'esa') {
        for (const e of part.entries) {
            target.entries.push({
                val: e.val,
                delim: e.delim,
                sortKeys: decodeSortKeysFromSpill(e.sortKeys)
            });
        }
    } else if (part.t === 'dcol') {
        const reviveVal = fn === 'ARRAY_AGG' ? fromStorageValue : (v => v);
        for (const [k, e] of part.entries) {
            if (!target.distinctMap.has(k)) {
                target.distinctMap.set(k, {
                    val: reviveVal(e.val),
                    sortKeys: decodeSortKeysFromSpill(e.sortKeys)
                });
            }
        }
    } else if (part.t === 'ecol') {
        const reviveVal = fn === 'ARRAY_AGG' ? fromStorageValue : (v => v);
        for (const e of part.entries) {
            if (part.hasOrder) {
                target.entries.push({
                    val: reviveVal(e.val),
                    sortKeys: decodeSortKeysFromSpill(e.sortKeys)
                });
            } else {
                target.entries.push(reviveVal(e));
            }
        }
    } else if (part.t === 'dobj') {
        for (const [k, e] of part.entries) {
            if (!target.distinctMap.has(k)) {
                target.distinctMap.set(k, {
                    key: e.key,
                    val: e.val,
                    sortKeys: decodeSortKeysFromSpill(e.sortKeys)
                });
            }
        }
    } else if (part.t === 'eobj') {
        for (const e of part.entries) {
            target.entries.push({
                key: e.key,
                val: e.val,
                sortKeys: decodeSortKeysFromSpill(e.sortKeys)
            });
        }
    } else if (part.t === 'm' && part.hasVal) {
        const val = fromStorageValue(part.val);
        if (!target.hasVal) {
            target.val = val;
            target.hasVal = true;
        } else if (fn === 'MIN' && compareValues(val, target.val) < 0) {
            target.val = val;
        } else if (fn === 'MAX' && compareValues(val, target.val) > 0) {
            target.val = val;
        }
    }
}

/**
 * Computes the final SQL aggregate value from a finalized or accumulated state.
 * @param {Object} spec
 * @param {Object} state
 * @returns {*}
 */
export function finalizeAggState(spec, state) {
    const fn = spec.functionName;
    switch (fn) {
        case 'COUNT':
            if (state.spilledFinalized) return state.count;
            return (!spec.isStar && spec.distinct) ? state.distinctSet.size : state.count;

        case 'SUM': {
            if (state.spilledFinalized) {
                return state.count === 0 ? null : state.sum;
            }
            if (spec.distinct) {
                if (state.distinctMap.size === 0) return null;
                let sum = new Decimal(0);
                for (const v of state.distinctMap.values()) {
                    sum = sum.plus(toAggDecimal(v));
                }
                return sum;
            }
            return state.count === 0 ? null : state.sum;
        }

        case 'AVG': {
            if (state.spilledFinalized) {
                return state.count === 0 ? null : state.sum.dividedBy(state.count);
            }
            if (spec.distinct) {
                if (state.distinctMap.size === 0) return null;
                let sum = new Decimal(0);
                for (const v of state.distinctMap.values()) {
                    sum = sum.plus(toAggDecimal(v));
                }
                return sum.dividedBy(state.distinctMap.size);
            }
            return state.count === 0 ? null : state.sum.dividedBy(state.count);
        }

        case 'STDDEV':
        case 'STDDEV_SAMP':
        case 'STDDEV_POP':
        case 'VARIANCE':
        case 'VAR_SAMP':
        case 'VAR_POP': {
            if (state.spilledFinalized) {
                return finalizeStatAggregate(fn, state.count, state.m2);
            }
            if (spec.distinct) {
                const temp = { count: 0, mean: new Decimal(0), m2: new Decimal(0) };
                for (const v of state.distinctMap.values()) {
                    addWelfordSample(temp, toAggDecimal(v));
                }
                return finalizeStatAggregate(fn, temp.count, temp.m2);
            }
            return finalizeStatAggregate(fn, state.count, state.m2);
        }

        case 'BOOL_AND':
        case 'EVERY':
        case 'BOOL_OR':
            return state.hasVal ? state.acc : null;

        case 'MIN':
        case 'MAX':
            return state.hasVal ? state.val : null;

        case 'STRING_AGG': {
            if (!spec.distinct && !spec.orderBy && !state.spilledEntries) {
                return state.hasVal ? state.str : null;
            }
            const items = state.spilledEntries || (spec.distinct ? Array.from(state.distinctMap.values()) : state.entries);
            if (!items || items.length === 0) return null;
            if (spec.orderBy) {
                items.sort((a, b) => compareSortKeys(a.sortKeys, b.sortKeys, spec.orderBy));
            }
            let out = items[0].val;
            for (let i = 1; i < items.length; i++) {
                out += items[i].delim + items[i].val;
            }
            return out;
        }

        case 'ARRAY_AGG': {
            const items = state.spilledEntries || (spec.distinct ? Array.from(state.distinctMap.values()) : state.entries);
            if (!items || items.length === 0) return null;
            let vals;
            if (spec.orderBy) {
                items.sort((a, b) => compareSortKeys(a.sortKeys, b.sortKeys, spec.orderBy));
                vals = items.map(e => e.val);
            } else {
                vals = spec.distinct || state.spilledEntries ? items.map(e => e.val) : items;
            }
            const elemType = getArrayElementType(spec.expr?.dataType) || 'ANY';
            return new ArrayValue(vals, elemType);
        }

        case 'JSON_AGG':
        case 'JSONB_AGG': {
            const items = state.spilledEntries || (spec.distinct ? Array.from(state.distinctMap.values()) : state.entries);
            if (!items || items.length === 0) return null;
            let vals;
            if (spec.orderBy) {
                items.sort((a, b) => compareSortKeys(a.sortKeys, b.sortKeys, spec.orderBy));
                vals = items.map(e => e.val);
            } else {
                vals = spec.distinct || state.spilledEntries ? items.map(e => e.val) : items;
            }
            return fn === 'JSONB_AGG'
                ? new JsonbValue(vals)
                : new JsonValue(JSON.stringify(vals), vals);
        }

        case 'JSON_OBJECT_AGG':
        case 'JSONB_OBJECT_AGG': {
            const items = state.spilledEntries || (spec.distinct ? Array.from(state.distinctMap.values()) : state.entries);
            if (!items || items.length === 0) return null;
            if (spec.orderBy) {
                items.sort((a, b) => compareSortKeys(a.sortKeys, b.sortKeys, spec.orderBy));
            }
            const obj = {};
            for (const entry of items) {
                obj[entry.key] = entry.val;
            }
            return fn === 'JSONB_OBJECT_AGG'
                ? new JsonbValue(obj)
                : new JsonValue(JSON.stringify(obj), obj);
        }

        default:
            return null;
    }
}
