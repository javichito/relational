import { TOKEN_TYPES } from "../parser/index.js";
import findTable from "./findTable.js";
import ValidationError from "./errors/ValidationError.js";
import DivisionByZeroError from "./errors/DivisionByZeroError.js";
import { RELATIONAL_VERSION } from "../utils/version.js";
import { defaultGucRegistry } from "./GucRegistry.js";
import {
    Decimal, isDecimal, isNumeric, compareValues, getTemporalType,
    parseDate, parseTime, parseTimestamp, parseTimestampTZ, parseInterval,
    addIntervalToTemporal, addDaysToDate, diffDatesInDays, diffTimestampsToInterval,
    getCurrentDate, getCurrentTime, getCurrentTimestampTZ, serializeKeyValue,
    isDate, isTime, isTimestamp, isTimestampTZ, isInterval, isTemporal,
    JsonValue, JsonbValue, ArrayValue,
    isUuid, isBytea, isJson, isJsonb, isJsonOrJsonb, isArrayValue, isArrayTypeName, getArrayBaseType,
    parseUuid, parseBytea, parseJson, parseJsonb, parseArrayLiteral,
    canonicalJsonStringify, compareJsonValues, validateAndCastValue,
    getSessionTimeZone, validateAndResolveTimeZone, formatTimestampTZ, formatArrayText,
    timestampToTimestampTz, timestampTzToTimestamp, enforceNumericPrecisionScale, NUMERIC_STRING_REGEX
} from "./ValueUtils.js";
import * as TypeSystem from "../query-processor/binder/TypeSystem.js";
import { buildAggregateExprKey } from "./AggregateUtils.js";
import { buildWindowExprKey } from "./WindowUtils.js";
import { resolveParameterValue } from "./ParameterUtils.js";
import {
    evaluateScalarFunction,
    evaluateAsyncScalarFunction,
    isAsyncScalarFunction,
    valueToString
} from "./ScalarFunctions.js";

const MAX_REGEX_PATTERN_LENGTH = 1024;
const MAX_REGEX_CACHE = 256;
const REGEX_CACHE = new Map();

/**
 * Matches a string against a SQL LIKE/ILIKE pattern in linear time without
 * regex backtracking, preventing ReDoS on patterns with multiple '%' wildcards.
 * @param {string} text - Input string
 * @param {string} pattern - LIKE pattern ('%' matches 0+ chars, '_' matches 1 char)
 * @param {boolean} caseInsensitive - True for ILIKE
 * @returns {boolean}
 */
function matchLikePattern(text, pattern, caseInsensitive) {
    const s = caseInsensitive ? text.toLowerCase() : text;
    const p = caseInsensitive ? pattern.toLowerCase() : pattern;
    let si = 0;
    let pi = 0;
    let starIdx = -1;
    let matchIdx = 0;

    while (si < s.length) {
        if (pi < p.length && (p[pi] === '_' || p[pi] === s[si])) {
            si++;
            pi++;
        } else if (pi < p.length && p[pi] === '%') {
            starIdx = pi;
            matchIdx = si;
            pi++;
        } else if (starIdx !== -1) {
            pi = starIdx + 1;
            matchIdx++;
            si = matchIdx;
        } else {
            return false;
        }
    }

    while (pi < p.length && p[pi] === '%') {
        pi++;
    }
    return pi === p.length;
}

/**
 * Compiles and caches a user-supplied regex pattern after guarding against
 * invalid syntax and catastrophic backtracking (nested quantifiers).
 * @param {string} pattern - Raw regex pattern
 * @param {boolean} caseInsensitive - Whether to set the 'i' flag
 * @returns {RegExp}
 */
function compileSafeRegex(pattern, caseInsensitive) {
    if (pattern.length > MAX_REGEX_PATTERN_LENGTH) {
        const err = new ValidationError(`Regular expression pattern exceeds maximum length (${MAX_REGEX_PATTERN_LENGTH})`);
        err.sqlState = '2201B';
        throw err;
    }

    // Reject nested quantifiers such as (a+)+, (a*)*, (a+)*, (a|a)+ that cause ReDoS in JS RegExp
    if (/\((?:[^()\\]|\\.)*[+*](?:[^()\\]|\\.)*\)[+*?{]/.test(pattern)) {
        const err = new ValidationError('Regular expression contains unsafe nested quantifiers');
        err.sqlState = '2201B';
        throw err;
    }

    const flags = caseInsensitive ? 'i' : '';
    const cacheKey = `${flags}:${pattern}`;
    const cached = REGEX_CACHE.get(cacheKey);
    if (cached) return cached;

    let compiled;
    try {
        compiled = new RegExp(pattern, flags);
    } catch (e) {
        const err = new ValidationError(`Invalid regular expression: ${e.message}`);
        err.sqlState = '2201B';
        throw err;
    }

    if (REGEX_CACHE.size >= MAX_REGEX_CACHE) {
        const firstKey = REGEX_CACHE.keys().next().value;
        REGEX_CACHE.delete(firstKey);
    }
    REGEX_CACHE.set(cacheKey, compiled);
    return compiled;
}

/**
 * Applies a TOKEN_TYPE comparison operator to a compareValues() result.
 * @param {string} operator - One of the TOKEN_TYPE comparison operator strings.
 * @param {number} cmp - Result from compareValues (negative, zero, or positive).
 * @returns {boolean} Whether the comparison holds.
 */
const applyComparisonOp = (operator, cmp) => {
    switch (operator) {
        case TOKEN_TYPES.LESS_THAN:
        case '<':
            return cmp < 0;
        case TOKEN_TYPES.LESS_THAN_OR_EQUAL:
        case '<=':
            return cmp <= 0;
        case TOKEN_TYPES.MORE_THAN:
        case '>':
            return cmp > 0;
        case TOKEN_TYPES.GREATER_THAN_OR_EQUAL:
        case '>=':
            return cmp >= 0;
        case TOKEN_TYPES.EQUAL:
        case '=':
            return cmp === 0;
        case TOKEN_TYPES.NOT_EQUAL:
        case '<>':
        case '!=':
            return cmp !== 0;
        default:
            return false;
    }
};

/**
 * Evaluates a single non-null quantified element comparison across comparison and LIKE/ILIKE operators.
 * @param {*} leftVal - Non-null left-hand value
 * @param {*} elemVal - Non-null right-hand element value
 * @param {string} operator - Comparison or LIKE/ILIKE operator
 * @returns {boolean}
 */
function evaluateQuantifiedElementComparison(leftVal, elemVal, operator) {
    if (operator === 'LIKE') {
        return matchLikePattern(String(leftVal), String(elemVal), false);
    }
    if (operator === 'ILIKE') {
        return matchLikePattern(String(leftVal), String(elemVal), true);
    }
    if (operator === 'NOT_LIKE') {
        return !matchLikePattern(String(leftVal), String(elemVal), false);
    }
    if (operator === 'NOT_ILIKE') {
        return !matchLikePattern(String(leftVal), String(elemVal), true);
    }
    const leftTemporal = getTemporalType(leftVal);
    const rightTemporal = getTemporalType(elemVal);
    if (leftTemporal && rightTemporal && !TypeSystem.isComparableTemporalPair(leftTemporal, rightTemporal)) {
        throw new ValidationError(`Cannot compare ${leftTemporal} with ${rightTemporal}. Temporal types must match.`, '42804');
    }
    return applyComparisonOp(operator, compareValues(leftVal, elemVal));
}

/**
 * Evaluates `left <op> ANY|ALL (array_expr)` with strict SQL three-valued NULL semantics:
 * empty array -> false for ANY / true for ALL (even if lhs is NULL); NULL array -> NULL.
 * @param {*} leftVal - Evaluated left-hand value
 * @param {*} arrayVal - Evaluated right-hand array value
 * @param {string} operator - Comparison or LIKE/ILIKE operator
 * @param {'ANY'|'ALL'} quantifier - Quantifier kind
 * @returns {boolean|null}
 */
function evaluateArrayQuantified(leftVal, arrayVal, operator, quantifier) {
    if (arrayVal === null || arrayVal === undefined) {
        return null;
    }
    if (!isArrayValue(arrayVal)) {
        throw new ValidationError(`op ${quantifier} (array) requires array on right side`, '42809');
    }
    const elements = arrayVal.elements;
    if (elements.length === 0) {
        return quantifier === 'ALL';
    }
    if (leftVal === null || leftVal === undefined) {
        return null;
    }

    let hasNull = false;
    for (const elem of elements) {
        if (elem === null || elem === undefined) {
            hasNull = true;
            continue;
        }
        const matched = evaluateQuantifiedElementComparison(leftVal, elem, operator);
        if (quantifier === 'ANY') {
            if (matched) return true;
        } else if (!matched) {
            return false;
        }
    }

    if (hasNull) return null;
    return quantifier === 'ALL';
}

/**
 * Evaluates `left IS [NOT] DISTINCT FROM right`, treating NULL as equal to NULL and never returning NULL.
 * @param {*} left - Left operand value
 * @param {*} right - Right operand value
 * @param {boolean} isNot - True for IS NOT DISTINCT FROM
 * @returns {boolean}
 */
function evaluateIsDistinctFrom(left, right, isNot) {
    const leftNull = left === null || left === undefined;
    const rightNull = right === null || right === undefined;
    let isDistinct;
    if (leftNull && rightNull) {
        isDistinct = false;
    } else if (leftNull || rightNull) {
        isDistinct = true;
    } else {
        const leftTemporal = getTemporalType(left);
        const rightTemporal = getTemporalType(right);
        if (leftTemporal && rightTemporal && !TypeSystem.isComparableTemporalPair(leftTemporal, rightTemporal)) {
            throw new ValidationError(`Cannot compare ${leftTemporal} with ${rightTemporal}. Temporal types must match.`, '42804');
        }
        isDistinct = compareValues(left, right) !== 0;
    }
    return isNot ? !isDistinct : isDistinct;
}

/**
 * Evaluates `left IS [NOT] TRUE | FALSE | UNKNOWN`, always returning a non-null boolean.
 * @param {*} left - Boolean or NULL operand value
 * @param {'TRUE'|'FALSE'|'UNKNOWN'} target - Truth value being tested
 * @param {boolean} isNot - True when negated with NOT
 * @returns {boolean}
 */
function evaluateIsBooleanTest(left, target, isNot) {
    const val = left === undefined ? null : left;
    if (val !== null && typeof val !== 'boolean') {
        throw new ValidationError(
            `argument of IS ${isNot ? 'NOT ' : ''}${target} must be type boolean, not type ${typeof val}`,
            '42804'
        );
    }
    let matched;
    if (target === 'TRUE') {
        matched = val === true;
    } else if (target === 'FALSE') {
        matched = val === false;
    } else {
        matched = val === null;
    }
    return isNot ? !matched : matched;
}

/**
 * Converts a value to Decimal if needed for arithmetic.
 * @param {*} val - The value to convert.
 * @returns {Decimal|*} Decimal instance or original value.
 */
const toDecimal = (val) => {
    if (val === null) return null;
    if (isDecimal(val)) return val;
    if (typeof val === 'bigint') return new Decimal(val.toString());
    if (typeof val === 'number' || typeof val === 'string') return new Decimal(val);
    return val;
};

/**
 * Performs arithmetic operation using Decimal if either operand requires it.
 * @param {*} left - Left operand.
 * @param {*} right - Right operand.
 * @param {string} op - Operation: '+', '-', '*', '/'
 * @returns {Decimal|number|bigint|null} Result of operation.
 */
const doArithmetic = (left, right, op) => {
    if (left === null || right === null) return null;
    const useDecimal = isDecimal(left) || isDecimal(right) || typeof left === 'string' || typeof right === 'string';
    if (useDecimal) {
        const l = toDecimal(left);
        const r = toDecimal(right);
        switch (op) {
            case '+': return l.plus(r);
            case '-': return l.minus(r);
            case '*': return l.times(r);
            case '/': return l.div(r);
        }
    }
    if (typeof left === 'bigint' || typeof right === 'bigint') {
        if ((typeof left === 'number' && !Number.isInteger(left)) || (typeof right === 'number' && !Number.isInteger(right))) {
            const l = toDecimal(left);
            const r = toDecimal(right);
            switch (op) {
                case '+': return l.plus(r);
                case '-': return l.minus(r);
                case '*': return l.times(r);
                case '/': return l.div(r);
            }
        }
        const l = typeof left === 'bigint' ? left : BigInt(left);
        const r = typeof right === 'bigint' ? right : BigInt(right);
        switch (op) {
            case '+': return l + r;
            case '-': return l - r;
            case '*': return l * r;
            case '/': return l / r;
        }
    }
    const isFloatArithmetic = (typeof left === 'number' && !Number.isInteger(left)) ||
        (typeof right === 'number' && !Number.isInteger(right));
    switch (op) {
        case '+': return left + right;
        case '-': return left - right;
        case '*': return left * right;
        case '/': return isFloatArithmetic ? (left / right) : Math.trunc(left / right);
    }
};

const getTableLookupKey = (schemaName, tableName) => (
    schemaName ? `${schemaName}.${tableName}` : tableName
);

const resolveRowKey = (entry) => (
    entry.tableAlias || entry.alias || getTableLookupKey(entry.schemaName || entry.schema, entry.tableName || entry.table)
);

const evaluateExpression = (tables, expression, row, tableColumns = [], selectExpressions = [], fromClause = null, isOrderBy = false, session = null, params = null) => {
    const evalChild = (child, nextSelectExprs = selectExpressions, nextOrderBy = isOrderBy) =>
        evaluateExpression(tables, child, row, tableColumns, nextSelectExprs, fromClause, nextOrderBy, session, params);
    if (expression.type === 'PARAMETER' || expression.type === 'BoundParameter') {
        return resolveParameterValue(expression, params, session);
    }

    if (expression.type === 'LITERAL' || expression.type === 'BoundLiteral') {
        if (isOrderBy && typeof expression.value === 'number') {
            const index = expression.value - 1;
            if (index >= 0 && index < selectExpressions.length) {
                const targetExpression = selectExpressions[index].boundExpression || selectExpressions[index].expression;
                return evalChild(targetExpression, selectExpressions, false);
            }
            throw new ValidationError(`ORDER BY position ${expression.value} is not in select list`);
        }

        if (expression.value === null || expression.value === undefined) {
            return null;
        }

        // For NUMERIC literals (parsed as string to preserve precision), convert to Decimal
        if ((expression.dataType === 'NUMERIC' || expression.dataType === 'DECIMAL') && typeof expression.value === 'string') {
            return new Decimal(expression.value);
        }
        // Handle temporal types in literals (preserving already-parsed wrappers from async sub-evaluations)
        if (expression.dataType === 'DATE') return isDate(expression.value) ? expression.value : parseDate(expression.value);
        if (expression.dataType === 'TIME') return isTime(expression.value) ? expression.value : parseTime(expression.value);
        if (expression.dataType === 'TIMESTAMP') return isTimestamp(expression.value) ? expression.value : parseTimestamp(expression.value);
        if (expression.dataType === 'TIMESTAMPTZ') {
            return isTimestampTZ(expression.value)
                ? expression.value
                : parseTimestampTZ(expression.value, getSessionTimeZone(session));
        }
        if (expression.dataType === 'INTERVAL') return isInterval(expression.value) ? expression.value : parseInterval(expression.value);
        if (expression.dataType === 'UUID') return isUuid(expression.value) ? expression.value : parseUuid(expression.value);
        if (expression.dataType === 'BYTEA') return isBytea(expression.value) ? expression.value : parseBytea(expression.value);
        if (expression.dataType === 'JSON') return isJson(expression.value) ? expression.value : parseJson(expression.value);
        if (expression.dataType === 'JSONB') return isJsonb(expression.value) ? expression.value : parseJsonb(expression.value);
        if (isArrayTypeName(expression.dataType)) {
            return isArrayValue(expression.value)
                ? expression.value
                : parseArrayLiteral(expression.value, getArrayBaseType(expression.dataType), {}, session);
        }

        return expression.value;
    }

    if (expression.type === 'ARRAY_LITERAL' || expression.type === 'BoundArrayLiteral') {
        const elementType = expression.elementType || 'ANY';
        const elemColDef = (elementType !== 'ANY' && elementType !== 'UNKNOWN' && elementType !== 'NULL')
            ? { name: 'element', dataType: elementType, notNull: false }
            : null;
        const elems = (expression.elements || []).map(el => {
            const v = evalChild(el);
            if (v === null || v === undefined) return null;
            return elemColDef ? validateAndCastValue(v, elemColDef, session) : v;
        });
        return new ArrayValue(elems, elementType);
    }

    if (expression.type === 'SUBSCRIPT_EXPRESSION' || expression.type === 'BoundSubscriptExpression') {
        const target = evalChild(expression.target);
        const idxVal = evalChild(expression.index);
        if (target === null || target === undefined || idxVal === null || idxVal === undefined) {
            return null;
        }
        if (isArrayValue(target)) {
            const pos = isDecimal(idxVal) ? Number(idxVal.trunc().toString()) : Number(idxVal);
            if (!Number.isInteger(pos) || pos < 1 || pos > target.elements.length) {
                return null;
            }
            return target.elements[pos - 1];
        }
        return extractJsonField(target, idxVal, false);
    }

    // Handle typed date/time literals: DATE '2024-01-15', TIME '14:30:00', etc.
    if (expression.type === 'TYPED_LITERAL') {
        try {
            switch (expression.dataType) {
                case 'DATE':
                    return parseDate(expression.value);
                case 'TIME':
                    return parseTime(expression.value);
                case 'TIMESTAMP':
                    return parseTimestamp(expression.value);
                case 'TIMESTAMPTZ':
                    return parseTimestampTZ(expression.value, getSessionTimeZone(session));
                case 'INTERVAL':
                    return parseInterval(expression.value);
                case 'NUMERIC':
                case 'DECIMAL':
                    return new Decimal(expression.value);
                default:
                    throw new ValidationError(`Unknown typed literal: ${expression.dataType}`);
            }
        } catch (e) {
            throw new ValidationError(e.message);
        }
    }

    if (expression.type === 'VALUE_DEFINITION') {
        return expression.value;
    }

    if (expression.type === 'IDENTIFIER') {
        const aliasExpression = selectExpressions.find(se => se.alias && se.alias.value.toLowerCase() === expression.value.toLowerCase());
        if (isOrderBy && aliasExpression) {
            return evalChild(aliasExpression.expression, selectExpressions, false);
        }

        const matchingColumns = tableColumns.filter(col => col.name.toLowerCase() === expression.value.toLowerCase());
        if (matchingColumns.length > 1) {
            throw new ValidationError(`Column reference '${expression.value}' is ambiguous`);
        }

        const columnIndex = tableColumns.findIndex(col => col.name.toLowerCase() === expression.value.toLowerCase());

        if (columnIndex === -1) {
            if (aliasExpression) {
                return evalChild(aliasExpression.expression, [], false);
            }
            throw new ValidationError(`Unknown column: ${expression.value}`);
        }

        const baseRow = row && row._windowRow ? row.baseRow : row;
        const effectiveRow = baseRow.isGroup ? (baseRow.rows[0] ?? baseRow) : baseRow;

        if (fromClause && fromClause.from.type === 'JOIN_CLAUSE') {
            const tableInfo = tableColumns[columnIndex];
            const rowKey = resolveRowKey(tableInfo);
            const lookupName = getTableLookupKey(tableInfo.schemaName, tableInfo.tableName);
            const tableData = tables.get(lookupName);
            const originalColumnIndex = tableData.columns.findIndex(c => c.name.toLowerCase() === expression.value.toLowerCase());
            const rowArr = effectiveRow[rowKey] ?? effectiveRow[tableInfo.tableAlias || tableInfo.tableName] ?? effectiveRow[lookupName];
            return rowArr[originalColumnIndex];
        }

        return effectiveRow[columnIndex];
    }

    if (expression.type === 'SCOPED_IDENTIFIER') {
        const table = findTable(fromClause.from, expression.table);

        if (!table) {
            throw new ValidationError(`Unknown table: ${expression.table}`);
        }

        // Look up the column in the provided tableColumns (which has correct metadata)
        const tableKey = table.alias || table.tableName;
        const exprSchema = expression.schema || null;
        const matchingColumns = tableColumns.filter(col =>
            col.name.toLowerCase() === expression.attribute.toLowerCase() &&
            (col.tableAlias ? col.tableAlias === tableKey : col.tableName === tableKey) &&
            (!exprSchema || !col.schemaName || col.schemaName === exprSchema)
        );

        if (matchingColumns.length === 0) {
            throw new ValidationError(`Unknown column: ${expression.attribute}`);
        }

        if (matchingColumns.length > 1) {
            throw new ValidationError(`Column reference '${expression.attribute}' is ambiguous`);
        }

        // Get the actual table data to find the column's index WITHIN that table
        const tableSchema = exprSchema || table.schema || table.schemaName || matchingColumns[0]?.schemaName;
        const tableData = tables.get(getTableLookupKey(tableSchema, table.tableName));
        const columnIndexInTable = tableData.columns.findIndex(col =>
            col.name.toLowerCase() === expression.attribute.toLowerCase()
        );

        if (columnIndexInTable === -1) {
            throw new ValidationError(`Unknown column: ${expression.attribute}`);
        }

        const rowKey = resolveRowKey({ ...table, schemaName: tableSchema });
        const fallbackKey = table.alias || table.tableName;
        const schemaTableKey = tableSchema ? `${tableSchema}.${table.tableName}` : table.tableName;
        const baseRow = row && row._windowRow ? row.baseRow : row;
        const effectiveRow = baseRow.isGroup ? (baseRow.rows[0] ?? baseRow) : baseRow;
        const rowArr = effectiveRow[rowKey] ?? effectiveRow[fallbackKey] ?? effectiveRow[schemaTableKey];

        if (rowArr) {
            // Use the table-relative column index, not the global combined columns index
            return rowArr[columnIndexInTable];
        }

        if (fromClause.from.type === 'TABLE_REFERENCE') {
            return effectiveRow[columnIndexInTable];
        }

        throw new ValidationError(`Could not find column ${expression.attribute} in table ${expression.table}`);
    }

    if (expression.type === 'BoundColumn') {
        const columnName = expression.column;
        const tableName = expression.table || expression.tableAlias || expression.tableName;

        // Match the active scope identifier (alias when aliased, else tableName) so an inner
        // aliased self-join (e.g. FROM t1 AS x) never shadows an unaliased outer table (t1.col).
        const normalizedTable = tableName ? tableName.toLowerCase() : null;
        const normalizedSchema = expression.schema ? expression.schema.toLowerCase() : null;
        const columnIndex = tableColumns.findIndex(col =>
            col.name.toLowerCase() === columnName.toLowerCase() &&
            (normalizedTable ? ((col.tableAlias || col.tableName)?.toLowerCase() === normalizedTable) : true) &&
            (normalizedSchema ? (col.schemaName?.toLowerCase() === normalizedSchema) : true)
        );

        if (columnIndex === -1) {
            throw new ValidationError(`Unknown column: ${columnName}${tableName ? ' in table ' + tableName : ''}`);
        }

        const baseRow = row && row._windowRow ? row.baseRow : row;
        const effectiveRow = baseRow.isGroup ? (baseRow.rows[0] ?? baseRow) : baseRow;
        const colDef = tableColumns[columnIndex];
        const lookupTableData = (c) => tables.get(c.schemaName ? `${c.schemaName}.${c.tableName}` : c.tableName);
        const resolveRowKey = (c) => c.tableAlias || (c.schemaName ? `${c.schemaName}.${c.tableName}` : c.tableName);
        // Derived tables and expanded views are not in the catalog tables map, so fall back to relativeIndex
        const findRelativeIndex = (c) => {
            const tableData = lookupTableData(c);
            if (tableData) {
                return tableData.columns.findIndex(col => col.name.toLowerCase() === columnName.toLowerCase());
            }
            if (typeof c.relativeIndex === 'number') {
                return c.relativeIndex;
            }
            return tableColumns
                .filter(tc => (tc.tableAlias || tc.tableName) === (c.tableAlias || c.tableName) && tc.schemaName === c.schemaName)
                .findIndex(tc => tc.name.toLowerCase() === columnName.toLowerCase());
        };

        if (fromClause) {
            const isJoin = (fromClause.type === 'JOIN_CLAUSE' || fromClause.type === 'BoundJoin' ||
                (fromClause.from && (fromClause.from.type === 'JOIN_CLAUSE' || fromClause.from.type === 'BoundJoin')));

            if (isJoin) {
                const rowKey = resolveRowKey(colDef);
                const schemaTableKey = colDef.schemaName ? `${colDef.schemaName}.${colDef.tableName}` : colDef.tableName;
                const rowArr = effectiveRow && typeof effectiveRow === 'object' && !Array.isArray(effectiveRow)
                    ? (effectiveRow[rowKey] ?? effectiveRow[colDef.tableAlias || colDef.tableName] ?? effectiveRow[schemaTableKey])
                    : null;

                // If effectiveRow has the rowKey, it's a combined join row
                if (rowArr) {
                    const relativeIndex = findRelativeIndex(colDef);
                    return rowArr[relativeIndex];
                }
            }
        }

        // Fallback for non-join rows, or join rows where the row is just a flat array (e.g. pushed down filter)
        if (fromClause && Array.isArray(effectiveRow)) {
            // Pushed down filters operate on flat table rows prior to materializing combined 
            // join rows, requiring resolution via table-specific relative indexing.
            if (colDef && colDef.tableName) {
                const relativeIndex = findRelativeIndex(colDef);
                if (relativeIndex !== -1 && relativeIndex < effectiveRow.length) {
                    return effectiveRow[relativeIndex];
                }
            }
        }

        // Keyed-object rows from correlated subqueries: row is { tableAlias: [...], ... }
        if (effectiveRow && typeof effectiveRow === 'object' && !Array.isArray(effectiveRow)) {
            const rowKey = resolveRowKey(colDef);
            const schemaTableKey = colDef.schemaName ? `${colDef.schemaName}.${colDef.tableName}` : colDef.tableName;
            const rowArr = effectiveRow[rowKey] ?? effectiveRow[colDef.tableAlias || colDef.tableName] ?? effectiveRow[schemaTableKey];
            if (rowArr) {
                const relativeIndex = findRelativeIndex(colDef);
                return rowArr[relativeIndex];
            }
        }

        return effectiveRow[columnIndex];
    }

    if (expression.type === 'UNARY_EXPRESSION' || expression.type === 'BoundUnaryExpression') {
        const right = evalChild(expression.right);

        if (expression.operator === TOKEN_TYPES.MINUS || expression.operator === '-') {
            if (!isNumeric(right) && right !== null) {
                throw new ValidationError(`Invalid operand type for unary minus: ${typeof right}`);
            }
            if (right === null) return null;
            if (isDecimal(right)) return right.negated();
            return -right;
        }

        if (expression.operator === TOKEN_TYPES.PLUS || expression.operator === '+') {
            if (!isNumeric(right) && right !== null) {
                throw new ValidationError(`Invalid operand type for unary plus: ${typeof right}`);
            }
            if (right === null) return null;
            return right;
        }

        if (expression.operator === 'NOT') {
            if (typeof right !== 'boolean' && right !== null) {
                throw new ValidationError(`Invalid operand type for NOT: ${typeof right}`);
            }
            if (right === null) return null;
            return !right;
        }
    }
    if (expression.type === 'BETWEEN_EXPRESSION' || expression.type === 'BoundBetweenExpression') {
        const left = evalChild(expression.left);
        const lowerBound = evalChild(expression.lowerBound);
        const upperBound = evalChild(expression.upperBound);

        if (left === null || lowerBound === null || upperBound === null) return null;

        const cmpLower = compareValues(left, lowerBound);
        const cmpUpper = compareValues(left, upperBound);
        return cmpLower >= 0 && cmpUpper <= 0;
    }

    if (expression.type === 'IS_NULL_EXPRESSION' || expression.type === 'BoundIsNullExpression') {
        const left = evalChild(expression.left);
        return expression.isNot ? left !== null : left === null;
    }

    if (expression.type === 'IS_DISTINCT_FROM_EXPRESSION' || expression.type === 'BoundIsDistinctFromExpression') {
        const left = evalChild(expression.left);
        const right = evalChild(expression.right);
        return evaluateIsDistinctFrom(left, right, Boolean(expression.isNot));
    }

    if (expression.type === 'IS_BOOLEAN_TEST_EXPRESSION' || expression.type === 'BoundIsBooleanTestExpression') {
        const left = evalChild(expression.left);
        return evaluateIsBooleanTest(left, expression.target, Boolean(expression.isNot));
    }

    if (expression.type === 'ARRAY_QUANTIFIED_EXPRESSION' || expression.type === 'BoundArrayQuantifiedExpression') {
        const left = evalChild(expression.left);
        const arrayVal = evalChild(expression.arrayExpr);
        return evaluateArrayQuantified(left, arrayVal, expression.operator, expression.quantifier);
    }

    if (expression.type === 'CASE_EXPRESSION' || expression.type === 'BoundCaseExpression') {
        let baseValue = undefined;
        if (expression.baseExpression) {
            baseValue = evalChild(expression.baseExpression);
        }

        for (const c of expression.cases) {
            const condValue = evalChild(c.condition);

            let matched = false;
            if (expression.baseExpression) {
                if (baseValue === null || condValue === null) matched = false;
                else matched = compareValues(baseValue, condValue) === 0;
            } else {
                matched = condValue === true; // NULL evaluates to false
            }

            if (matched) {
                return evalChild(c.result);
            }
        }

        if (expression.elseResult) {
            return evalChild(expression.elseResult);
        }

        return null;
    }

    if (expression.type === 'BINARY_EXPRESSION' || expression.type === 'BoundBinaryExpression') {
        const left = evalChild(expression.left);
        const right = evalChild(expression.right);

        const isNumericOperation = [
            TOKEN_TYPES.PLUS,
            TOKEN_TYPES.MINUS,
            TOKEN_TYPES.ASTERISK,
            TOKEN_TYPES.SLASH,
        ].includes(expression.operator);

        const isRelationalOperation = [
            TOKEN_TYPES.LESS_THAN,
            TOKEN_TYPES.LESS_THAN_OR_EQUAL,
            TOKEN_TYPES.MORE_THAN,
            TOKEN_TYPES.GREATER_THAN_OR_EQUAL,
        ].includes(expression.operator);

        const isEqualityOperation = [
            TOKEN_TYPES.EQUAL,
            TOKEN_TYPES.NOT_EQUAL,
        ].includes(expression.operator);

        const isLogicalOperation = [
            'AND',
            'OR',
        ].includes(expression.operator);

        const isPlusOp = expression.operator === '+' || expression.operator === TOKEN_TYPES.PLUS;
        const isMinusOp = expression.operator === '-' || expression.operator === TOKEN_TYPES.MINUS;

        if ((isPlusOp || isMinusOp) && (isTemporal(left) || isTemporal(right))) {
            if (left === null || right === null) {
                return null;
            }
            if (isPlusOp) {
                if ((isDate(left) || isTime(left) || isTimestamp(left) || isTimestampTZ(left)) && isInterval(right)) {
                    return addIntervalToTemporal(left, right, 1);
                }
                if (isInterval(left) && (isDate(right) || isTime(right) || isTimestamp(right) || isTimestampTZ(right))) {
                    return addIntervalToTemporal(right, left, 1);
                }
                if (isInterval(left) && isInterval(right)) {
                    return addIntervalToTemporal(left, right, 1);
                }
                if (isDate(left) && isNumeric(right)) {
                    return addDaysToDate(left, Number(right));
                }
                if (isNumeric(left) && isDate(right)) {
                    return addDaysToDate(right, Number(left));
                }
            } else {
                if ((isDate(left) || isTime(left) || isTimestamp(left) || isTimestampTZ(left)) && isInterval(right)) {
                    return addIntervalToTemporal(left, right, -1);
                }
                if (isInterval(left) && isInterval(right)) {
                    return addIntervalToTemporal(left, right, -1);
                }
                if (isDate(left) && isNumeric(right)) {
                    return addDaysToDate(left, -Number(right));
                }
                if (isDate(left) && isDate(right)) {
                    return diffDatesInDays(left, right);
                }
                if ((isTimestamp(left) || isTimestampTZ(left)) && (isTimestamp(right) || isTimestampTZ(right))) {
                    return diffTimestampsToInterval(left, right);
                }
            }
            throw new ValidationError(
                `Invalid operand types for ${expression.operator}: ${getTemporalType(left) || typeof left} and ${getTemporalType(right) || typeof right}`,
                '42804'
            );
        }

        if (isNumericOperation) {
            if ((!isNumeric(left) && left !== null) || (!isNumeric(right) && right !== null)) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be numbers.`);
            }
        } else if (isRelationalOperation) {
            // Allow numeric, boolean, string, matching temporal, UUID, BYTEA, JSON/JSONB, or ARRAY comparisons
            const bothNumeric = (isNumeric(left) || left === null) && (isNumeric(right) || right === null);
            const bothBoolean = (typeof left === 'boolean' || left === null) && (typeof right === 'boolean' || right === null);
            const bothString = (typeof left === 'string' || left === null) && (typeof right === 'string' || right === null);
            const bothUuid = (isUuid(left) || typeof left === 'string' || left === null) &&
                (isUuid(right) || typeof right === 'string' || right === null) &&
                (isUuid(left) || isUuid(right));
            const bothBytea = (isBytea(left) || left === null) && (isBytea(right) || right === null);
            const bothJson = (isJsonOrJsonb(left) || left === null) && (isJsonOrJsonb(right) || right === null);
            const bothArray = (isArrayValue(left) || left === null) && (isArrayValue(right) || right === null);

            // For temporal types, enforce compatible comparison (same type or DATE/TIMESTAMP/TIMESTAMPTZ)
            const leftTemporalType = getTemporalType(left);
            const rightTemporalType = getTemporalType(right);
            const bothTemporal = (leftTemporalType !== null || left === null) && (rightTemporalType !== null || right === null);

            if (bothTemporal && leftTemporalType !== null && rightTemporalType !== null && !TypeSystem.isComparableTemporalPair(leftTemporalType, rightTemporalType)) {
                throw new ValidationError(`Cannot compare ${leftTemporalType} with ${rightTemporalType}. Temporal types must match.`);
            }

            if (!(bothNumeric || bothBoolean || bothString || bothTemporal || bothUuid || bothBytea || bothJson || bothArray)) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be numbers, booleans, strings, or matching temporal types.`);
            }
        } else if (isLogicalOperation) {
            if ((typeof left !== 'boolean' && left !== null) || (typeof right !== 'boolean' && right !== null)) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be booleans.`);
            }
        } else if (isEqualityOperation) {
            const leftIsNumeric = isNumeric(left);
            const rightIsNumeric = isNumeric(right);
            const leftTemporalType = getTemporalType(left);
            const rightTemporalType = getTemporalType(right);

            if (left !== null && right !== null) {
                if (leftIsNumeric && rightIsNumeric) {
                    // Numeric comparison (Number, BigInt, Decimal)
                } else if (leftTemporalType !== null && rightTemporalType !== null) {
                    if (!TypeSystem.isComparableTemporalPair(leftTemporalType, rightTemporalType)) {
                        throw new ValidationError(`Cannot compare ${leftTemporalType} with ${rightTemporalType}. Temporal types must match.`);
                    }
                } else if ((isUuid(left) && typeof right === 'string') || (typeof left === 'string' && isUuid(right))) {
                    // Runtime string vs UuidValue comparison parses via parseUuid in compareValues
                } else if (typeof left !== typeof right) {
                    // Type mismatch for other cases (e.g. string vs boolean)
                    throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be of the same type.`);
                }
            }
        }

        // Check division by zero for number, BigInt, and Decimal
        if (expression.operator === TOKEN_TYPES.SLASH) {
            const rightIsZero = isDecimal(right)
                ? right.isZero()
                : (typeof right === 'bigint' ? right === 0n : right === 0);
            if (isNumeric(right) && rightIsZero) {
                throw new DivisionByZeroError();
            }
        }

        switch (expression.operator) {
            case '||':
            case TOKEN_TYPES.CONCAT: {
                if (isArrayValue(left) && isArrayValue(right)) {
                    const elemType = left.elementType !== 'ANY' ? left.elementType : right.elementType;
                    return new ArrayValue([...left.elements, ...right.elements], elemType);
                }
                if (isArrayValue(left)) {
                    return right === null ? null : new ArrayValue([...left.elements, right], left.elementType);
                }
                if (isArrayValue(right)) {
                    return left === null ? null : new ArrayValue([left, ...right.elements], right.elementType);
                }
                if (isJsonOrJsonb(left) || isJsonOrJsonb(right)) {
                    if (left === null || right === null) return null;
                    return concatJsonValues(left, right);
                }
                if (left === null || right === null) return null;
                return valueToString(left, session) + valueToString(right, session);
            }
            case '->':
                return extractJsonField(left, right, false);
            case '->>':
                return extractJsonField(left, right, true);
            case '#>':
                return extractJsonPath(left, right, false);
            case '#>>':
                return extractJsonPath(left, right, true);
            case '@>':
                if (left === null || right === null) return null;
                return evaluateContains(left, right);
            case '<@':
                if (left === null || right === null) return null;
                return evaluateContains(right, left);
            case '?':
                if (left === null || right === null) return null;
                return evaluateJsonHasKey(left, valueToString(right));
            case '?|':
                if (left === null || right === null) return null;
                return evaluateJsonHasKeys(left, right, false);
            case '?&':
                if (left === null || right === null) return null;
                return evaluateJsonHasKeys(left, right, true);
            case TOKEN_TYPES.PLUS:
                return doArithmetic(left, right, '+');
            case TOKEN_TYPES.MINUS:
                return doArithmetic(left, right, '-');
            case TOKEN_TYPES.ASTERISK:
                return doArithmetic(left, right, '*');
            case TOKEN_TYPES.SLASH:
                return doArithmetic(left, right, '/');
            case 'AND':
                if (left === false || right === false) return false;
                if (left === null || right === null) return null;
                return left && right;
            case 'OR':
                if (left === true || right === true) return true;
                if (left === null || right === null) return null;
                return left || right;
            case TOKEN_TYPES.LESS_THAN:
            case TOKEN_TYPES.LESS_THAN_OR_EQUAL:
            case TOKEN_TYPES.MORE_THAN:
            case TOKEN_TYPES.GREATER_THAN_OR_EQUAL:
            case TOKEN_TYPES.EQUAL:
            case TOKEN_TYPES.NOT_EQUAL: {
                if (left === null || right === null) return null;
                const cmp = compareValues(left, right);
                switch (expression.operator) {
                    case TOKEN_TYPES.LESS_THAN: return cmp < 0;
                    case TOKEN_TYPES.LESS_THAN_OR_EQUAL: return cmp <= 0;
                    case TOKEN_TYPES.MORE_THAN: return cmp > 0;
                    case TOKEN_TYPES.GREATER_THAN_OR_EQUAL: return cmp >= 0;
                    case TOKEN_TYPES.EQUAL: return cmp === 0;
                    case TOKEN_TYPES.NOT_EQUAL: return cmp !== 0;
                }
                break;
            }
            case 'LIKE':
            case 'ILIKE': {
                if (left === null || right === null) return null;
                return matchLikePattern(String(left), String(right), expression.operator === 'ILIKE');
            }
            case TOKEN_TYPES.REGEX_MATCH:
            case TOKEN_TYPES.REGEX_NOT_MATCH:
            case TOKEN_TYPES.REGEX_IMATCH:
            case TOKEN_TYPES.REGEX_NOT_IMATCH: {
                if (left === null || right === null) return null;
                const caseInsensitive = expression.operator === TOKEN_TYPES.REGEX_IMATCH ||
                    expression.operator === TOKEN_TYPES.REGEX_NOT_IMATCH;
                const negated = expression.operator === TOKEN_TYPES.REGEX_NOT_MATCH ||
                    expression.operator === TOKEN_TYPES.REGEX_NOT_IMATCH;
                const regex = compileSafeRegex(String(right), caseInsensitive);
                const matched = regex.test(String(left));
                return negated ? !matched : matched;
            }
        }
    }

    if (expression.type === 'IN_LIST_EXPRESSION' || expression.type === 'BoundInListExpression') {
        const left = evalChild(expression.left);
        const values = expression.values || [];
        if (values.length === 0) return Boolean(expression.negated);
        if (left === null) return null;
        let hasNull = false;
        for (const valExpr of values) {
            const val = evalChild(valExpr);
            if (val === null) {
                hasNull = true;
            } else if (compareValues(left, val) === 0) {
                return !expression.negated;
            }
        }
        return hasNull ? null : Boolean(expression.negated);
    }

    if (expression.type === 'BoundWindowFunction' || expression.type === 'WINDOW_FUNCTION_EXPRESSION') {
        if (!(row?._windowResults instanceof Map)) {
            throw new ValidationError(
                `Window function ${expression.name || expression.functionName} requires a window context`,
                '42803'
            );
        }
        const winKey = buildWindowExprKey(expression);
        if (row._windowResults.has(winKey)) {
            return row._windowResults.get(winKey);
        }
        throw new ValidationError(
            `Missing precomputed result for window function ${expression.name || expression.functionName}`
        );
    }

    if (expression.type === 'FUNCTION_CALL' || expression.type === 'BoundFunction') {
        const functionName = (expression.functionName || expression.name).toUpperCase();
        const args = expression.arguments || expression.args;

        if (['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(functionName)) {
            const aggRow = row && row._windowRow ? row.baseRow : row;
            if (!aggRow.isGroup) {
                throw new ValidationError(`Aggregate function ${functionName} must be used with GROUP BY or in an aggregate query.`);
            }

            if (aggRow._aggResults instanceof Map) {
                const aggKey = buildAggregateExprKey(expression);
                if (aggRow._aggResults.has(aggKey)) {
                    return aggRow._aggResults.get(aggKey);
                }
            }

            const rows = expression.filter
                ? aggRow.rows.filter(r => evaluateExpression(tables, expression.filter, r, tableColumns, selectExpressions, fromClause, isOrderBy, session, params) === true)
                : aggRow.rows;
            const isDistinct = Boolean(expression.distinct);

            if (functionName === 'COUNT') {
                if (args.length === 0) {
                    throw new ValidationError('COUNT requires an argument');
                }
                if (args[0].type === 'ASTERISK' || args[0].type === 'BoundStar') {
                    if (isDistinct) {
                        throw new ValidationError('DISTINCT cannot be used with * in COUNT', '42601');
                    }
                    return rows.length;
                }
                // COUNT(expression) / COUNT(DISTINCT expression) - count non-null values (deduplicated per group when DISTINCT)
                if (isDistinct) {
                    const seen = new Set();
                    for (const r of rows) {
                        const v = evaluateExpression(tables, args[0], r, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
                        if (v !== null && v !== undefined) {
                            seen.add(serializeKeyValue(v));
                        }
                    }
                    return seen.size;
                }
                let count = 0;
                for (const r of rows) {
                    const v = evaluateExpression(tables, args[0], r, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
                    if (v !== null && v !== undefined) {
                        count++;
                    }
                }
                return count;
            }

            if (rows.length === 0) return null;

            const validValues = [];
            const seen = isDistinct ? new Set() : null;
            for (const r of rows) {
                const v = evaluateExpression(tables, args[0], r, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
                if (v === null || v === undefined) continue;
                if (seen) {
                    const key = serializeKeyValue(v);
                    if (seen.has(key)) continue;
                    seen.add(key);
                }
                validValues.push(v);
            }

            if (functionName === 'SUM') {
                if (validValues.length === 0) return null;
                if (validValues.some(v => !isNumeric(v))) throw new ValidationError('SUM requires numeric values');
                return validValues.reduce((a, b) => toDecimal(a).plus(toDecimal(b)), new Decimal(0));
            }

            if (functionName === 'AVG') {
                if (validValues.length === 0) return null;
                if (validValues.some(v => !isNumeric(v))) throw new ValidationError('AVG requires numeric values');
                const sum = validValues.reduce((a, b) => toDecimal(a).plus(toDecimal(b)), new Decimal(0));
                return sum.dividedBy(validValues.length);
            }

            if (functionName === 'MIN') {
                if (validValues.length === 0) return null;
                let min = validValues[0];
                for (let i = 1; i < validValues.length; i++) {
                    if (compareValues(validValues[i], min) < 0) min = validValues[i];
                }
                return min;
            }

            if (functionName === 'MAX') {
                if (validValues.length === 0) return null;
                let max = validValues[0];
                for (let i = 1; i < validValues.length; i++) {
                    if (compareValues(validValues[i], max) > 0) max = validValues[i];
                }
                return max;
            }
        }

        const argsEvaluated = args.map(arg => evalChild(arg));
        switch (functionName) {
            case 'ABS':
                if (argsEvaluated.length > 1) {
                    throw new ValidationError(`Too many arguments for ABS, expected 1 but got ${argsEvaluated.length}`);
                }
                if (argsEvaluated[0] === null) return null;
                if (!isNumeric(argsEvaluated[0])) throw new ValidationError(`Invalid argument type for ABS: ${typeof argsEvaluated[0]}. Must be numeric.`);
                if (typeof argsEvaluated[0] === 'bigint') return argsEvaluated[0] < 0n ? -argsEvaluated[0] : argsEvaluated[0];
                return isDecimal(argsEvaluated[0]) ? argsEvaluated[0].abs() : Math.abs(argsEvaluated[0]);
            case 'MOD':
                if (argsEvaluated.length !== 2) throw new ValidationError(`Invalid number of arguments for MOD, expected 2 but got ${argsEvaluated.length}`);
                if (argsEvaluated[0] === null || argsEvaluated[1] === null) return null;
                if (!isNumeric(argsEvaluated[0]) || !isNumeric(argsEvaluated[1])) throw new ValidationError('MOD requires numeric values');
                if (isDecimal(argsEvaluated[0]) || isDecimal(argsEvaluated[1])) {
                    const decB = toDecimal(argsEvaluated[1]);
                    if (decB.isZero()) throw new DivisionByZeroError();
                    return toDecimal(argsEvaluated[0]).mod(decB);
                }
                if (typeof argsEvaluated[0] === 'bigint' || typeof argsEvaluated[1] === 'bigint') {
                    if ((typeof argsEvaluated[0] === 'number' && !Number.isInteger(argsEvaluated[0])) ||
                        (typeof argsEvaluated[1] === 'number' && !Number.isInteger(argsEvaluated[1]))) {
                        const decB = toDecimal(argsEvaluated[1]);
                        if (decB.isZero()) throw new DivisionByZeroError();
                        return toDecimal(argsEvaluated[0]).mod(decB);
                    }
                    const bigA = typeof argsEvaluated[0] === 'bigint' ? argsEvaluated[0] : BigInt(argsEvaluated[0]);
                    const bigB = typeof argsEvaluated[1] === 'bigint' ? argsEvaluated[1] : BigInt(argsEvaluated[1]);
                    if (bigB === 0n) throw new DivisionByZeroError();
                    return bigA % bigB;
                }
                if (argsEvaluated[1] === 0) throw new DivisionByZeroError();
                return argsEvaluated[0] % argsEvaluated[1];
            case 'LENGTH':
            case 'CHAR_LENGTH':
            case 'CHARACTER_LENGTH':
                return argsEvaluated[0] === null ? null : String(argsEvaluated[0]).length;
            case 'UPPER':
                return argsEvaluated[0] === null ? null : String(argsEvaluated[0]).toUpperCase();
            case 'LOWER':
                return argsEvaluated[0] === null ? null : String(argsEvaluated[0]).toLowerCase();
            case 'VERSION':
                if (argsEvaluated.length > 0) {
                    throw new ValidationError('VERSION takes no arguments');
                }
                return `PostgreSQL 15.0 (compatible; Relational v${RELATIONAL_VERSION})`;
            case 'CURRENT_DATABASE':
                if (argsEvaluated.length > 0) {
                    throw new ValidationError('CURRENT_DATABASE takes no arguments');
                }
                return session?.currentDatabase || 'relational';
            case 'CURRENT_SETTING': {
                if (argsEvaluated.length < 1 || argsEvaluated.length > 2) {
                    throw new ValidationError(`current_setting takes 1 or 2 arguments, got ${argsEvaluated.length}`);
                }
                if (argsEvaluated[0] === null || argsEvaluated[0] === undefined) {
                    return null;
                }
                let missingOk = false;
                if (argsEvaluated.length === 2) {
                    if (argsEvaluated[1] === null || argsEvaluated[1] === undefined) {
                        return null;
                    }
                    if (typeof argsEvaluated[1] !== 'boolean') {
                        throw new ValidationError('current_setting second argument must be boolean');
                    }
                    missingOk = argsEvaluated[1];
                }
                const registry = session?.gucs || defaultGucRegistry;
                const paramName = String(argsEvaluated[0]);
                return missingOk ? registry.getOrNull(paramName) : registry.get(paramName);
            }
            case 'CURRENT_TIMESTAMP':
            case 'NOW':
                if (argsEvaluated.length > 0) {
                    throw new ValidationError(`${functionName} takes no arguments`, '42883');
                }
                return getCurrentTimestampTZ();
            case 'CURRENT_DATE':
                if (argsEvaluated.length > 0) {
                    throw new ValidationError('CURRENT_DATE takes no arguments', '42883');
                }
                return getCurrentDate(new Date(), getSessionTimeZone(session));
            case 'CURRENT_TIME':
                if (argsEvaluated.length > 0) {
                    throw new ValidationError('CURRENT_TIME takes no arguments', '42883');
                }
                return getCurrentTime(new Date(), getSessionTimeZone(session));
            case 'PG_GET_USERBYID': {
                if (argsEvaluated.length !== 1) {
                    throw new ValidationError(`pg_get_userbyid takes 1 argument, got ${argsEvaluated.length}`);
                }
                if (argsEvaluated[0] === null || argsEvaluated[0] === undefined) {
                    return null;
                }
                const targetOid = Number(argsEvaluated[0]);
                const roles = tables?.catalog?.listRoles?.();
                if (Array.isArray(roles)) {
                    const matched = roles.find(r => r.oid === targetOid);
                    if (matched) {
                        return matched.name;
                    }
                    return `unknown (OID=${targetOid})`;
                }
                return targetOid === 10 ? 'postgres' : `unknown (OID=${targetOid})`;
            }
            default: {
                const scalarResult = evaluateScalarFunction(functionName, argsEvaluated, { tables, session });
                if (scalarResult.handled) {
                    return scalarResult.value;
                }
                throw new Error(`Unknown function: ${functionName}`);
            }
        }
    }
    if (expression.type === 'BoundStar') {
        return null; // Should usually be handled by COUNT logic
    }

    if (expression.type === 'COALESCE_EXPRESSION' || expression.type === 'BoundCoalesceExpression') {
        for (const arg of expression.arguments) {
            const val = evalChild(arg);
            if (val !== null) return val;
        }
        return null;
    }

    if (expression.type === 'NULLIF_EXPRESSION' || expression.type === 'BoundNullIfExpression') {
        const left = evalChild(expression.left);
        const right = evalChild(expression.right);
        if (compareValues(left, right) === 0) return null;
        return left;
    }

    if (expression.type === 'CAST_EXPRESSION' || expression.type === 'BoundCastExpression') {
        const inner = evalChild(expression.expression);
        return applyCast(inner, expression.targetType, session);
    }

    if (expression.type === 'AT_TIME_ZONE_EXPRESSION' || expression.type === 'BoundAtTimeZoneExpression') {
        const inner = evalChild(expression.expression);
        const tz = evalChild(expression.timezone);
        return evaluateAtTimeZoneValue(inner, tz, session);
    }

    throw new Error(`Unknown expression type: ${expression.type}`);
}

/**
 * Evaluates PostgreSQL `expr AT TIME ZONE tz` semantics.
 * `TIMESTAMP AT TIME ZONE tz` interprets local wall-clock time in `tz` and yields `TIMESTAMPTZ`;
 * `TIMESTAMPTZ AT TIME ZONE tz` converts the UTC instant to local wall-clock `TIMESTAMP` in `tz`.
 * @param {*} value - Temporal or string operand
 * @param {*} timezone - Timezone specification string
 * @param {object|null} [session=null] - Active session
 * @returns {*} Converted TimestampValue or TimestampTZValue (or null if either input is null)
 */
function evaluateAtTimeZoneValue(value, timezone, session = null) {
    if (value === null || value === undefined || timezone === null || timezone === undefined) {
        return null;
    }
    const tzName = String(timezone).trim();
    validateAndResolveTimeZone(tzName);

    if (isTimestampTZ(value)) {
        return timestampTzToTimestamp(value, tzName);
    }
    if (isTimestamp(value)) {
        return timestampToTimestampTz(value, tzName);
    }
    if (isDate(value)) {
        return timestampToTimestampTz(parseTimestamp(`${value.value}T00:00:00`), tzName);
    }
    if (typeof value === 'string') {
        const tstz = parseTimestampTZ(value, getSessionTimeZone(session));
        return timestampTzToTimestamp(tstz, tzName);
    }
    throw new ValidationError('AT TIME ZONE requires a TIMESTAMP, TIMESTAMPTZ, or DATE operand', '42883');
}

/**
 * Async wrapper around evaluateExpression that handles subquery node types.
 * Physical plan nodes use this instead of the sync version when subqueries
 * may appear in the expression tree.
 * @param {Map} tables - Table metadata map.
 * @param {Object} expression - Bound expression node.
 * @param {*} row - Current row data.
 * @param {Array} tableColumns - Column descriptors.
 * @param {Array} selectExpressions - SELECT list expressions.
 * @param {Object} fromClause - FROM clause info.
 * @param {Function} subqueryExecutor - async (boundSelect) => Array<Array> — runs a BoundSelect and returns raw value rows.
 * @param {boolean} [isOrderBy=false] - Whether evaluating an ORDER BY expression.
 * @param {object|null} [session=null] - Session state for per-session GUCs.
 * @param {Array<*>|null} [params=null] - Optional bound query parameters for $N placeholders.
 * @returns {Promise<*>} Evaluated value.
 */
export async function evaluateExpressionAsync(tables, expression, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy = false, session = null, params = null) {
    if (!expression) return null;

    if (expression.type === 'PARAMETER' || expression.type === 'BoundParameter') {
        return resolveParameterValue(expression, params, session);
    }

    if (expression.type === 'LITERAL' || expression.type === 'BoundLiteral') {
        if (isOrderBy && typeof expression.value === 'number') {
            const index = expression.value - 1;
            if (index >= 0 && index < selectExpressions.length) {
                const targetExpression = selectExpressions[index].boundExpression || selectExpressions[index].expression;
                return await evaluateExpressionAsync(tables, targetExpression, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, false, session, params);
            }
            throw new ValidationError(`ORDER BY position ${expression.value} is not in select list`);
        }
    }

    // Build a keyed outer row for correlated subqueries so inner queries can
    // resolve outer columns even when the outer row is a flat array or group wrapper.
    const buildKeyedOuterRow = (flatRow, cols) => {
        let sourceRow = flatRow && flatRow._windowRow ? flatRow.baseRow : flatRow;
        if (sourceRow && sourceRow.isGroup) {
            if (sourceRow.rows.length > 0) {
                sourceRow = sourceRow.rows[0];
            } else {
                const rest = { ...sourceRow };
                delete rest.isGroup;
                delete rest.rows;
                delete rest.key;
                sourceRow = rest;
            }
        }
        if (!sourceRow || (typeof sourceRow === 'object' && !Array.isArray(sourceRow))) return sourceRow;
        if (!Array.isArray(sourceRow) || cols.length === 0) return sourceRow;

        const keyed = {};
        for (const col of cols) {
            const key = col.tableAlias || (col.schemaName ? `${col.schemaName}.${col.tableName}` : col.tableName);
            if (key && !keyed[key]) {
                const lookupName = col.schemaName ? `${col.schemaName}.${col.tableName}` : col.tableName;
                const tableData = tables.get(lookupName);
                const start = cols.findIndex(c => (c.tableAlias || (c.schemaName ? `${c.schemaName}.${c.tableName}` : c.tableName)) === key);
                const colCount = tableData
                    ? tableData.columns.length
                    : cols.filter(c => (c.tableAlias || (c.schemaName ? `${c.schemaName}.${c.tableName}` : c.tableName)) === key).length;
                if (colCount > 0) {
                    keyed[key] = sourceRow.slice(start, start + colCount);
                }
            }
        }
        return keyed;
    };

    if (expression.type === 'BoundSubqueryExists') {
        const outerRow = buildKeyedOuterRow(row, tableColumns);
        const rows = await subqueryExecutor(expression.subquery, outerRow, tableColumns, { limitOne: true });
        return rows.length > 0;
    }

    if (expression.type === 'BoundScalarSubquery') {
        const outerRow = buildKeyedOuterRow(row, tableColumns);
        const rows = await subqueryExecutor(expression.subquery, outerRow, tableColumns);
        if (rows.length > 1) {
            throw new ValidationError('Subquery must return at most one row');
        }
        return rows.length === 0 ? null : rows[0][0];
    }

    if (expression.type === 'BoundSubqueryIn') {
        const leftValue = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const outerRow = buildKeyedOuterRow(row, tableColumns);
        const subRows = await subqueryExecutor(expression.subquery, outerRow, tableColumns);
        const subValues = subRows.map(r => r[0]);

        if (subValues.length === 0) return Boolean(expression.negated);
        if (leftValue === null) return null;

        // PostgreSQL NULL semantics: if any subquery value is NULL and no exact
        // match is found, IN returns NULL rather than FALSE
        let hasNull = false;
        for (const val of subValues) {
            if (val === null) { hasNull = true; continue; }
            if (compareValues(leftValue, val) === 0) {
                return !expression.negated;
            }
        }

        if (hasNull) return null;
        return expression.negated;
    }

    if (expression.type === 'BoundSubqueryAny') {
        const leftValue = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const outerRow = buildKeyedOuterRow(row, tableColumns);
        const subRows = await subqueryExecutor(expression.subquery, outerRow, tableColumns);
        const subValues = subRows.map(r => r[0]);

        if (leftValue === null) {
            return subValues.length === 0 ? false : null;
        }

        let hasNull = false;
        for (const val of subValues) {
            if (val === null) { hasNull = true; continue; }
            if (evaluateQuantifiedElementComparison(leftValue, val, expression.operator)) return true;
        }

        return hasNull ? null : false;
    }

    if (expression.type === 'BoundSubqueryAll') {
        const leftValue = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const outerRow = buildKeyedOuterRow(row, tableColumns);
        const subRows = await subqueryExecutor(expression.subquery, outerRow, tableColumns);
        const subValues = subRows.map(r => r[0]);

        // ALL over empty set is TRUE per SQL spec
        if (subValues.length === 0) return true;

        if (leftValue === null) return null;

        let hasNull = false;
        for (const val of subValues) {
            if (val === null) { hasNull = true; continue; }
            if (!evaluateQuantifiedElementComparison(leftValue, val, expression.operator)) return false;
        }

        return hasNull ? null : true;
    }

    // For expression types that may contain nested subqueries, recurse async
    if (expression.type === 'CASE_EXPRESSION' || expression.type === 'BoundCaseExpression') {
        let baseValue = undefined;
        if (expression.baseExpression) {
            baseValue = await evaluateExpressionAsync(tables, expression.baseExpression, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        }

        for (const c of expression.cases) {
            const condValue = await evaluateExpressionAsync(tables, c.condition, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);

            let matched = false;
            if (expression.baseExpression) {
                if (baseValue === null || condValue === null) matched = false;
                else matched = compareValues(baseValue, condValue) === 0;
            } else {
                matched = condValue === true; // NULL evaluates to false
            }

            if (matched) {
                return await evaluateExpressionAsync(tables, c.result, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            }
        }

        if (expression.elseResult) {
            return await evaluateExpressionAsync(tables, expression.elseResult, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        }

        return null;
    }

    if (expression.type === 'IS_NULL_EXPRESSION' || expression.type === 'BoundIsNullExpression') {
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        return expression.isNot ? left !== null : left === null;
    }

    if (expression.type === 'IS_DISTINCT_FROM_EXPRESSION' || expression.type === 'BoundIsDistinctFromExpression') {
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const right = await evaluateExpressionAsync(tables, expression.right, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        return evaluateIsDistinctFrom(left, right, Boolean(expression.isNot));
    }

    if (expression.type === 'IS_BOOLEAN_TEST_EXPRESSION' || expression.type === 'BoundIsBooleanTestExpression') {
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        return evaluateIsBooleanTest(left, expression.target, Boolean(expression.isNot));
    }

    if (expression.type === 'ARRAY_QUANTIFIED_EXPRESSION' || expression.type === 'BoundArrayQuantifiedExpression') {
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const arrayVal = await evaluateExpressionAsync(tables, expression.arrayExpr, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        return evaluateArrayQuantified(left, arrayVal, expression.operator, expression.quantifier);
    }

    if (expression.type === 'BETWEEN_EXPRESSION' || expression.type === 'BoundBetweenExpression') {
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const lowerBound = await evaluateExpressionAsync(tables, expression.lowerBound, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const upperBound = await evaluateExpressionAsync(tables, expression.upperBound, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        return evaluateExpression(tables, {
            ...expression,
            left: { type: 'BoundLiteral', value: left, dataType: expression.left?.dataType || 'UNKNOWN' },
            lowerBound: { type: 'BoundLiteral', value: lowerBound, dataType: expression.lowerBound?.dataType || 'UNKNOWN' },
            upperBound: { type: 'BoundLiteral', value: upperBound, dataType: expression.upperBound?.dataType || 'UNKNOWN' }
        }, row, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
    }

    if (expression.type === 'IN_EXPRESSION' || expression.type === 'BoundInExpression') {
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const right = [];
        for (const arg of expression.right) {
            const val = await evaluateExpressionAsync(tables, arg, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            right.push({ type: 'BoundLiteral', value: val, dataType: arg.dataType || 'UNKNOWN' });
        }
        return evaluateExpression(tables, {
            ...expression,
            left: { type: 'BoundLiteral', value: left, dataType: expression.left?.dataType || 'UNKNOWN' },
            right
        }, row, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
    }

    if (expression.type === 'BoundWindowFunction' || expression.type === 'WINDOW_FUNCTION_EXPRESSION') {
        return evaluateExpression(tables, expression, row, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
    }

    if (expression.type === 'FUNCTION_CALL' || expression.type === 'BoundFunctionCall' || expression.type === 'BoundFunction') {
        const functionName = (expression.functionName || expression.name || '').toUpperCase();
        if (['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(functionName)) {
            return evaluateExpression(tables, expression, row, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
        }

        const resolvedArgs = [];
        const resolvedValues = [];
        const args = expression.arguments || expression.args || [];
        for (const arg of args) {
            // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves side-effect order (e.g. nextval)
            const val = await evaluateExpressionAsync(tables, arg, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            resolvedValues.push(val);
            resolvedArgs.push({ type: 'BoundLiteral', value: val, dataType: arg.dataType || 'UNKNOWN' });
        }
        if (isAsyncScalarFunction(functionName)) {
            return await evaluateAsyncScalarFunction(functionName, resolvedValues, { tables, session });
        }
        return evaluateExpression(tables, {
            ...expression,
            arguments: resolvedArgs,
            args: resolvedArgs // cover both property names
        }, row, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
    }

    if (expression.type === 'BoundBinaryExpression' || expression.type === 'BINARY_EXPRESSION') {
        if (expression.operator === 'AND') {
            const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            if (typeof left !== 'boolean' && left !== null) {
                throw new ValidationError(`Invalid operand type for AND: ${typeof left}. Must be boolean.`);
            }
            if (left === false) return false;
            const right = await evaluateExpressionAsync(tables, expression.right, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            if (typeof right !== 'boolean' && right !== null) {
                throw new ValidationError(`Invalid operand type for AND: ${typeof right}. Must be boolean.`);
            }
            if (right === false) return false;
            if (left === null || right === null) return null;
            return left && right;
        }
        if (expression.operator === 'OR') {
            const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            if (typeof left !== 'boolean' && left !== null) {
                throw new ValidationError(`Invalid operand type for OR: ${typeof left}. Must be boolean.`);
            }
            if (left === true) return true;
            const right = await evaluateExpressionAsync(tables, expression.right, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            if (typeof right !== 'boolean' && right !== null) {
                throw new ValidationError(`Invalid operand type for OR: ${typeof right}. Must be boolean.`);
            }
            if (right === true) return true;
            if (left === null || right === null) return null;
            return left || right;
        }
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const right = await evaluateExpressionAsync(tables, expression.right, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        // Reconstruct a temporary node with literal values so the sync evaluator can compute the result
        return evaluateExpression(tables, {
            ...expression,
            left: { type: 'BoundLiteral', value: left, dataType: expression.left?.dataType || 'UNKNOWN' },
            right: { type: 'BoundLiteral', value: right, dataType: expression.right?.dataType || 'UNKNOWN' },
        }, row, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
    }

    if (expression.type === 'BoundUnaryExpression' || expression.type === 'UNARY_EXPRESSION') {
        const right = await evaluateExpressionAsync(tables, expression.right, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        return evaluateExpression(tables, {
            ...expression,
            right: { type: 'BoundLiteral', value: right, dataType: expression.right?.dataType || 'UNKNOWN' },
        }, row, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
    }

    if (expression.type === 'COALESCE_EXPRESSION' || expression.type === 'BoundCoalesceExpression') {
        for (const arg of expression.arguments) {
            const val = await evaluateExpressionAsync(tables, arg, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            if (val !== null) return val;
        }
        return null;
    }

    if (expression.type === 'NULLIF_EXPRESSION' || expression.type === 'BoundNullIfExpression') {
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const right = await evaluateExpressionAsync(tables, expression.right, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        if (compareValues(left, right) === 0) return null;
        return left;
    }

    if (expression.type === 'CAST_EXPRESSION' || expression.type === 'BoundCastExpression') {
        const inner = await evaluateExpressionAsync(tables, expression.expression, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        return applyCast(inner, expression.targetType, session);
    }

    if (expression.type === 'AT_TIME_ZONE_EXPRESSION' || expression.type === 'BoundAtTimeZoneExpression') {
        const inner = await evaluateExpressionAsync(tables, expression.expression, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const tz = await evaluateExpressionAsync(tables, expression.timezone, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        return evaluateAtTimeZoneValue(inner, tz, session);
    }

    if (expression.type === 'ARRAY_LITERAL' || expression.type === 'BoundArrayLiteral') {
        const elementType = expression.elementType || 'ANY';
        const elemColDef = (elementType !== 'ANY' && elementType !== 'UNKNOWN' && elementType !== 'NULL')
            ? { name: 'element', dataType: elementType, notNull: false }
            : null;
        const elems = [];
        for (const el of expression.elements || []) {
            // eslint-disable-next-line no-await-in-loop
            const v = await evaluateExpressionAsync(tables, el, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            if (v === null || v === undefined) elems.push(null);
            else elems.push(elemColDef ? validateAndCastValue(v, elemColDef, session) : v);
        }
        return new ArrayValue(elems, elementType);
    }

    if (expression.type === 'SUBSCRIPT_EXPRESSION' || expression.type === 'BoundSubscriptExpression') {
        const target = await evaluateExpressionAsync(tables, expression.target, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const idxVal = await evaluateExpressionAsync(tables, expression.index, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        if (target === null || target === undefined || idxVal === null || idxVal === undefined) {
            return null;
        }
        if (isArrayValue(target)) {
            const pos = isDecimal(idxVal) ? Number(idxVal.trunc().toString()) : Number(idxVal);
            if (!Number.isInteger(pos) || pos < 1 || pos > target.elements.length) {
                return null;
            }
            return target.elements[pos - 1];
        }
        return extractJsonField(target, idxVal, false);
    }

    if (expression.type === 'IN_LIST_EXPRESSION' || expression.type === 'BoundInListExpression') {
        const left = await evaluateExpressionAsync(tables, expression.left, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
        const values = expression.values || [];
        if (values.length === 0) return Boolean(expression.negated);
        if (left === null) return null;
        let hasNull = false;
        for (const valExpr of values) {
            // eslint-disable-next-line no-await-in-loop
            const val = await evaluateExpressionAsync(tables, valExpr, row, tableColumns, selectExpressions, fromClause, subqueryExecutor, isOrderBy, session, params);
            if (val === null) {
                hasNull = true;
            } else if (compareValues(left, val) === 0) {
                return !expression.negated;
            }
        }
        return hasNull ? null : Boolean(expression.negated);
    }

    // No subquery nodes in this expression tree — delegate to the fast sync path
    return evaluateExpression(tables, expression, row, tableColumns, selectExpressions, fromClause, isOrderBy, session, params);
}

/**
 * Applies a type cast to a runtime value.
 * NULL input always returns NULL per SQL standard.
 * @param {*} value - The runtime value to cast.
 * @param {{ dataType: string, maxLength?: number, precision?: number, scale?: number }} targetType - Target type specification.
 * @param {object|null} [session=null] - Active session for timezone conversions.
 * @returns {*} The cast value.
 * @throws {ValidationError} If the value cannot be converted to the target type.
 */
function applyCast(value, targetType, session = null) {
    if (value === null || value === undefined) return null;

    const target = targetType.dataType;

    switch (target) {
        case 'TEXT':
        case 'VARCHAR':
        case 'CHAR':
        case 'STRING': {
            let str;
            if (isTimestampTZ(value)) str = formatTimestampTZ(value, getSessionTimeZone(session));
            else if (isArrayValue(value)) str = formatArrayText(value, getSessionTimeZone(session));
            else if (isTemporal(value)) str = value.toString();
            else if (isDecimal(value)) str = value.toString();
            else if (typeof value === 'bigint') str = value.toString();
            else str = String(value);

            if (targetType.maxLength && str.length > targetType.maxLength) {
                throw new ValidationError(`Value too long for type ${target}(${targetType.maxLength})`);
            }
            if (target === 'CHAR' && targetType.maxLength && str.length < targetType.maxLength) {
                str = str.padEnd(targetType.maxLength, ' ');
            }
            return str;
        }
        case 'INTEGER':
        case 'INT':
        case 'SMALLINT': {
            let num;
            if (typeof value === 'boolean') {
                num = value ? 1 : 0;
            } else if (typeof value === 'number') {
                num = Math.trunc(value);
            } else if (typeof value === 'bigint') {
                num = Number(value);
                if (!Number.isSafeInteger(num)) {
                    throw new ValidationError(`Value ${value} is out of range for ${target}`);
                }
            } else if (isDecimal(value)) {
                num = value.trunc().toNumber();
            } else if (typeof value === 'string') {
                const trimmed = value.trim();
                if (!/^[+-]?\d+$/.test(trimmed)) {
                    throw new ValidationError(`Invalid input syntax for type ${target.toLowerCase()}: "${value}"`);
                }
                num = Number(trimmed);
            } else {
                throw new ValidationError(`Cannot cast ${typeof value} to ${target}`);
            }
            if (target === 'SMALLINT' && (num < -32768 || num > 32767)) {
                throw new ValidationError(`Value ${num} is out of range for SMALLINT`);
            }
            if ((target === 'INTEGER' || target === 'INT') && (num < -2147483648 || num > 2147483647)) {
                throw new ValidationError(`Value ${num} is out of range for INTEGER`);
            }
            return num;
        }
        case 'BIGINT': {
            if (typeof value === 'bigint') return value;
            if (typeof value === 'boolean') return value ? 1n : 0n;
            if (typeof value === 'number') return BigInt(Math.trunc(value));
            if (isDecimal(value)) return BigInt(value.trunc().toString());
            if (typeof value === 'string') {
                const trimmed = value.trim();
                if (!/^[+-]?\d+$/.test(trimmed)) {
                    throw new ValidationError(`Invalid input syntax for type bigint: "${value}"`);
                }
                return BigInt(trimmed);
            }
            throw new ValidationError(`Cannot cast ${typeof value} to BIGINT`);
        }
        case 'NUMERIC':
        case 'DECIMAL': {
            let dec;
            if (isDecimal(value)) {
                dec = value;
            } else if (typeof value === 'number') {
                if (Number.isNaN(value)) {
                    dec = new Decimal(NaN);
                } else if (!Number.isFinite(value)) {
                    throw new ValidationError(`Value ${value} is out of range for NUMERIC`, '22003');
                } else {
                    dec = new Decimal(value.toString());
                }
            } else if (typeof value === 'bigint') {
                dec = new Decimal(value.toString());
            } else if (typeof value === 'boolean') {
                dec = new Decimal(value ? 1 : 0);
            } else if (typeof value === 'string') {
                const trimmed = value.trim();
                if (/^nan$/i.test(trimmed)) {
                    dec = new Decimal(NaN);
                } else if (!NUMERIC_STRING_REGEX.test(trimmed)) {
                    throw new ValidationError(`Invalid input syntax for type numeric: "${value}"`, '22P02');
                } else {
                    try {
                        dec = new Decimal(trimmed);
                    } catch {
                        throw new ValidationError(`Invalid input syntax for type numeric: "${value}"`, '22P02');
                    }
                    if (!dec.isFinite()) {
                        throw new ValidationError(`Numeric value overflow: "${value}"`, '22003');
                    }
                }
            } else {
                throw new ValidationError(`Cannot cast ${typeof value} to NUMERIC`);
            }
            const precision = targetType.precision ?? targetType.maxLength ?? null;
            if (precision !== null && precision !== undefined) {
                return enforceNumericPrecisionScale(dec, precision, targetType.scale ?? 0);
            }
            return dec;
        }
        case 'REAL':
        case 'FLOAT4': {
            let num;
            if (typeof value === 'number') num = value;
            else if (isDecimal(value)) num = value.toNumber();
            else if (typeof value === 'bigint') num = Number(value);
            else if (typeof value === 'string') {
                num = Number(value.trim());
                if (value.trim() === '' || isNaN(num)) throw new ValidationError(`Invalid input syntax for type real: "${value}"`, '22P02');
            } else {
                throw new ValidationError(`Cannot cast ${typeof value} to ${target}`, '42846');
            }
            const f32 = Math.fround(num);
            if (!Number.isFinite(f32)) {
                throw new ValidationError(`Value is out of range for REAL`, '22003');
            }
            return f32;
        }
        case 'DOUBLE PRECISION':
        case 'FLOAT':
        case 'FLOAT8':
        case 'DOUBLE': {
            let num;
            if (typeof value === 'number') num = value;
            else if (isDecimal(value)) num = value.toNumber();
            else if (typeof value === 'bigint') num = Number(value);
            else if (typeof value === 'string') {
                num = Number(value.trim());
                if (value.trim() === '' || isNaN(num)) throw new ValidationError(`Invalid input syntax for type double precision: "${value}"`, '22P02');
            } else {
                throw new ValidationError(`Cannot cast ${typeof value} to ${target}`, '42846');
            }
            if (!Number.isFinite(num)) {
                throw new ValidationError(`Value is out of range for DOUBLE PRECISION`, '22003');
            }
            return num;
        }
        case 'BOOLEAN': {
            if (typeof value === 'boolean') return value;
            if (typeof value === 'number') return value !== 0;
            if (typeof value === 'bigint') return value !== 0n;
            if (isDecimal(value)) return !value.isZero();
            if (typeof value === 'string') {
                const lower = value.toLowerCase().trim();
                if (['true', 't', '1', 'yes', 'on'].includes(lower)) return true;
                if (['false', 'f', '0', 'no', 'off'].includes(lower)) return false;
                throw new ValidationError(`Invalid input syntax for type boolean: "${value}"`);
            }
            throw new ValidationError(`Cannot cast ${typeof value} to BOOLEAN`);
        }
        case 'DATE': {
            if (isDate(value)) return value;
            if (typeof value === 'string') {
                try { return parseDate(value); }
                catch { throw new ValidationError(`Invalid input syntax for type date: "${value}"`); }
            }
            if (isTimestampTZ(value)) {
                const localTs = timestampTzToTimestamp(value, getSessionTimeZone(session));
                return parseDate(localTs.toString().substring(0, 10));
            }
            if (isTimestamp(value)) {
                return parseDate(value.toString().substring(0, 10));
            }
            throw new ValidationError(`Cannot cast to DATE`);
        }
        case 'TIME': {
            if (isTime(value)) return value;
            if (typeof value === 'string') {
                try { return parseTime(value); }
                catch { throw new ValidationError(`Invalid input syntax for type time: "${value}"`); }
            }
            throw new ValidationError(`Cannot cast to TIME`);
        }
        case 'TIMESTAMP': {
            if (isTimestamp(value)) return value;
            if (isTimestampTZ(value)) {
                return timestampTzToTimestamp(value, getSessionTimeZone(session));
            }
            if (typeof value === 'string') {
                try { return parseTimestamp(value); }
                catch { throw new ValidationError(`Invalid input syntax for type timestamp: "${value}"`); }
            }
            if (isDate(value)) {
                return parseTimestamp(`${value.toString()} 00:00:00`);
            }
            throw new ValidationError(`Cannot cast to TIMESTAMP`);
        }
        case 'TIMESTAMPTZ': {
            const timeZone = getSessionTimeZone(session);
            if (isTimestampTZ(value)) return value;
            if (isTimestamp(value)) {
                return timestampToTimestampTz(value, timeZone);
            }
            if (isDate(value)) {
                return timestampToTimestampTz(parseTimestamp(`${value.toString()}T00:00:00`), timeZone);
            }
            if (typeof value === 'string') {
                try { return parseTimestampTZ(value, timeZone); }
                catch { throw new ValidationError(`Invalid input syntax for type timestamptz: "${value}"`); }
            }
            throw new ValidationError(`Cannot cast to TIMESTAMPTZ`);
        }
        case 'INTERVAL': {
            if (isInterval(value)) return value;
            if (typeof value === 'string') {
                try { return parseInterval(value); }
                catch { throw new ValidationError(`Invalid input syntax for type interval: "${value}"`); }
            }
            throw new ValidationError(`Cannot cast to INTERVAL`);
        }
        case 'UUID': {
            return parseUuid(value);
        }
        case 'BYTEA': {
            return parseBytea(value);
        }
        case 'JSON': {
            return parseJson(value);
        }
        case 'JSONB': {
            return parseJsonb(value);
        }
        default: {
            if (isArrayTypeName(target)) {
                return validateAndCastValue(value, {
                    name: 'cast',
                    dataType: target,
                    maxLength: targetType.maxLength ?? null,
                    precision: targetType.precision ?? null,
                    scale: targetType.scale ?? null,
                    notNull: false
                }, session);
            }
            throw new ValidationError(`Unsupported cast target type: ${target}`);
        }
    }
}

/**
 * Extracts a field or array index from a JSON/JSONB runtime value (`->` and `->>` operators).
 * @param {*} doc - JSON, JSONB, or string value
 * @param {*} key - Field name or integer array index
 * @param {boolean} asText - True for `->>`, false for `->`
 * @returns {*}
 */
function extractJsonField(doc, key, asText) {
    if (doc === null || doc === undefined || key === null || key === undefined) {
        return null;
    }
    const isRawJson = isJson(doc);
    let parsed;
    if (isJsonOrJsonb(doc)) {
        parsed = doc.parsed;
    } else if (typeof doc === 'string') {
        try {
            parsed = JSON.parse(doc);
        } catch {
            throw new ValidationError(`invalid input syntax for type json: "${doc}"`, '22P02');
        }
    } else {
        return null;
    }

    let found = false;
    let subVal = null;
    if (Array.isArray(parsed)) {
        const idxNum = typeof key === 'bigint' ? Number(key) : Number(key);
        if (Number.isInteger(idxNum)) {
            const actual = idxNum < 0 ? parsed.length + idxNum : idxNum;
            if (actual >= 0 && actual < parsed.length) {
                found = true;
                subVal = parsed[actual];
            }
        }
    } else if (parsed !== null && typeof parsed === 'object') {
        const k = String(key);
        if (Object.hasOwn(parsed, k)) {
            found = true;
            subVal = parsed[k];
        }
    }

    if (!found) return null;
    if (asText) {
        if (subVal === null) return null;
        return typeof subVal === 'string' ? subVal : canonicalJsonStringify(subVal);
    }
    return isRawJson ? new JsonValue(JSON.stringify(subVal), subVal) : new JsonbValue(subVal);
}

/**
 * Extracts a nested value via a path array (`#>` and `#>>` operators).
 * @param {*} doc - JSON, JSONB, or string value
 * @param {*} pathArg - `TEXT[]` ArrayValue or `{a,b}` string literal
 * @param {boolean} asText - True for `#>>`, false for `#>`
 * @returns {*}
 */
function extractJsonPath(doc, pathArg, asText) {
    if (doc === null || doc === undefined || pathArg === null || pathArg === undefined) {
        return null;
    }
    const pathElems = isArrayValue(pathArg)
        ? pathArg.elements
        : parseArrayLiteral(String(pathArg), 'TEXT').elements;
    if (pathElems.some(e => e === null || e === undefined)) {
        return null;
    }
    const isRawJson = isJson(doc);
    let curr = isJsonOrJsonb(doc) ? doc.parsed : JSON.parse(String(doc));
    for (const step of pathElems) {
        if (Array.isArray(curr)) {
            const idx = Number(step);
            if (!Number.isInteger(idx)) return null;
            const actual = idx < 0 ? curr.length + idx : idx;
            if (actual < 0 || actual >= curr.length) return null;
            curr = curr[actual];
        } else if (curr !== null && typeof curr === 'object') {
            const k = String(step);
            if (!Object.hasOwn(curr, k)) return null;
            curr = curr[k];
        } else {
            return null;
        }
    }
    if (asText) {
        if (curr === null) return null;
        return typeof curr === 'string' ? curr : canonicalJsonStringify(curr);
    }
    return isRawJson ? new JsonValue(JSON.stringify(curr), curr) : new JsonbValue(curr);
}

/**
 * Recursive PostgreSQL JSONB `@>` structural containment check.
 * @param {*} container - Parsed left JSONB value
 * @param {*} candidate - Parsed right JSONB value
 * @returns {boolean}
 */
function jsonbContains(container, candidate) {
    if (Array.isArray(container) && Array.isArray(candidate)) {
        return candidate.every(candEl => container.some(contEl => jsonbContains(contEl, candEl)));
    }
    if (Array.isArray(container) && (!Array.isArray(candidate) && (candidate === null || typeof candidate !== 'object'))) {
        return container.some(contEl => jsonbContains(contEl, candidate));
    }
    if (
        container !== null && typeof container === 'object' && !Array.isArray(container) &&
        candidate !== null && typeof candidate === 'object' && !Array.isArray(candidate)
    ) {
        return Object.keys(candidate).every(k =>
            Object.hasOwn(container, k) && jsonbContains(container[k], candidate[k])
        );
    }
    return compareJsonValues(container, candidate) === 0;
}

/**
 * Evaluates `@>` (and swapped `<@`) for both typed arrays and JSONB values.
 * @param {*} container - Left container value
 * @param {*} candidate - Right candidate value
 * @returns {boolean}
 */
function evaluateContains(container, candidate) {
    if (isArrayValue(container) || isArrayValue(candidate)) {
        const leftArr = isArrayValue(container) ? container : parseArrayLiteral(String(container), candidate.elementType);
        const rightArr = isArrayValue(candidate) ? candidate : parseArrayLiteral(String(candidate), leftArr.elementType);
        return rightArr.elements.every(s =>
            s !== null && s !== undefined &&
            leftArr.elements.some(c => c !== null && c !== undefined && compareValues(c, s) === 0)
        );
    }
    const leftParsed = isJsonOrJsonb(container) ? container.parsed : parseJsonb(String(container)).parsed;
    const rightParsed = isJsonOrJsonb(candidate) ? candidate.parsed : parseJsonb(String(candidate)).parsed;
    return jsonbContains(leftParsed, rightParsed);
}

/**
 * Checks whether a JSONB object has top-level key `key` or array contains string element `key` (`?`).
 * @param {*} doc - JSONB or JSON document
 * @param {string} key - Key string to check
 * @returns {boolean}
 */
function evaluateJsonHasKey(doc, key) {
    const parsed = isJsonOrJsonb(doc) ? doc.parsed : parseJsonb(String(doc)).parsed;
    if (Array.isArray(parsed)) {
        return parsed.some(el => typeof el === 'string' && el === key);
    }
    if (parsed !== null && typeof parsed === 'object') {
        return Object.hasOwn(parsed, key);
    }
    return false;
}

/**
 * Evaluates JSONB `?|'` (any key) and `?&` (all keys) operators against a `TEXT[]` key array.
 * @param {*} doc - JSONB or JSON document
 * @param {*} keysArg - `TEXT[]` ArrayValue or `{...}` literal string
 * @param {boolean} requireAll - True for `?&`, false for `?|`
 * @returns {boolean}
 */
function evaluateJsonHasKeys(doc, keysArg, requireAll) {
    const arr = isArrayValue(keysArg) ? keysArg.elements : parseArrayLiteral(String(keysArg), 'TEXT').elements;
    const nonNull = arr.filter(k => k !== null && k !== undefined).map(String);
    if (requireAll) {
        return nonNull.every(k => evaluateJsonHasKey(doc, k));
    }
    return nonNull.some(k => evaluateJsonHasKey(doc, k));
}

/**
 * Concatenates two JSON/JSONB values following PostgreSQL JSONB `||` semantics.
 * @param {*} left - Left JSON/JSONB/string operand
 * @param {*} right - Right JSON/JSONB/string operand
 * @returns {JsonbValue}
 */
function concatJsonValues(left, right) {
    const lp = isJsonOrJsonb(left) ? left.parsed : parseJsonb(String(left)).parsed;
    const rp = isJsonOrJsonb(right) ? right.parsed : parseJsonb(String(right)).parsed;
    const lObj = lp !== null && typeof lp === 'object' && !Array.isArray(lp);
    const rObj = rp !== null && typeof rp === 'object' && !Array.isArray(rp);
    if (lObj && rObj) {
        return new JsonbValue({ ...lp, ...rp });
    }
    const lArr = Array.isArray(lp) ? lp : [lp];
    const rArr = Array.isArray(rp) ? rp : [rp];
    return new JsonbValue([...lArr, ...rArr]);
}

export default evaluateExpression;