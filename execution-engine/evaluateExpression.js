import { TOKEN_TYPES } from "../parser/index.js";
import findTable from "./findTable.js";
import ValidationError from "./errors/ValidationError.js";
import DivisionByZeroError from "./errors/DivisionByZeroError.js";
import {
    Decimal, isDecimal, isNumeric, compareValues, getTemporalType,
    parseDate, parseTime, parseTimestamp, parseTimestampTZ, parseInterval
} from "./ValueUtils.js";

/**
 * Converts a value to Decimal if needed for arithmetic.
 * @param {*} val - The value to convert.
 * @returns {Decimal|*} Decimal instance or original value.
 */
const toDecimal = (val) => {
    if (val === null) return null;
    if (isDecimal(val)) return val;
    if (typeof val === 'number' || typeof val === 'string') return new Decimal(val);
    return val;
};

/**
 * Performs arithmetic operation using Decimal if either operand requires it.
 * @param {*} left - Left operand.
 * @param {*} right - Right operand.
 * @param {string} op - Operation: '+', '-', '*', '/'
 * @returns {Decimal|number|null} Result of operation.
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
    // Pure integer arithmetic: keep Math.trunc for division
    switch (op) {
        case '+': return left + right;
        case '-': return left - right;
        case '*': return left * right;
        case '/': return Math.trunc(left / right);
    }
};

const evaluateExpression = (tables, expression, row, tableColumns = [], selectExpressions = [], fromClause = null, isOrderBy = false) => {
    if (expression.type === 'LITERAL' || expression.type === 'BoundLiteral') {
        // For NUMERIC literals (parsed as string to preserve precision), convert to Decimal
        if ((expression.dataType === 'NUMERIC' || expression.dataType === 'DECIMAL') && typeof expression.value === 'string') {
            return new Decimal(expression.value);
        }
        // Handle temporal types in literals
        if (expression.dataType === 'DATE') return parseDate(expression.value);
        if (expression.dataType === 'TIME') return parseTime(expression.value);
        if (expression.dataType === 'TIMESTAMP') return parseTimestamp(expression.value);
        if (expression.dataType === 'TIMESTAMPTZ') return parseTimestampTZ(expression.value);
        if (expression.dataType === 'INTERVAL') return parseInterval(expression.value);

        return expression.value;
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
                    return parseTimestampTZ(expression.value);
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
            return evaluateExpression(tables, aliasExpression.expression, row, tableColumns, selectExpressions, fromClause, false);
        }

        const matchingColumns = tableColumns.filter(col => col.name.toLowerCase() === expression.value.toLowerCase());
        if (matchingColumns.length > 1) {
            throw new ValidationError(`Column reference '${expression.value}' is ambiguous`);
        }

        const columnIndex = tableColumns.findIndex(col => col.name.toLowerCase() === expression.value.toLowerCase());

        if (columnIndex === -1) {
            if (aliasExpression) {
                return evaluateExpression(tables, aliasExpression.expression, row, tableColumns, [], fromClause, false);
            }
            throw new ValidationError(`Unknown column: ${expression.value}`);
        }

        const effectiveRow = row.isGroup ? row.rows[0] : row;

        if (fromClause && fromClause.from.type === 'JOIN_CLAUSE') {
            const tableInfo = tableColumns[columnIndex];
            const rowKey = tableInfo.tableAlias || tableInfo.tableName;
            const tableData = tables.get(tableInfo.tableName);
            const originalColumnIndex = tableData.columns.findIndex(c => c.name.toLowerCase() === expression.value.toLowerCase());
            return effectiveRow[rowKey][originalColumnIndex];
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
        const matchingColumns = tableColumns.filter(col =>
            col.name.toLowerCase() === expression.attribute.toLowerCase() &&
            (col.tableAlias ? col.tableAlias === tableKey : col.tableName === tableKey)
        );

        if (matchingColumns.length === 0) {
            throw new ValidationError(`Unknown column: ${expression.attribute}`);
        }

        if (matchingColumns.length > 1) {
            throw new ValidationError(`Column reference '${expression.attribute}' is ambiguous`);
        }

        // Get the actual table data to find the column's index WITHIN that table
        const tableData = tables.get(table.tableName);
        const columnIndexInTable = tableData.columns.findIndex(col =>
            col.name.toLowerCase() === expression.attribute.toLowerCase()
        );

        if (columnIndexInTable === -1) {
            throw new ValidationError(`Unknown column: ${expression.attribute}`);
        }

        const rowKey = table.alias || table.tableName;
        const effectiveRow = row.isGroup ? row.rows[0] : row;

        if (effectiveRow[rowKey]) {
            // Use the table-relative column index, not the global combined columns index
            return effectiveRow[rowKey][columnIndexInTable];
        }

        if (fromClause.from.type === 'TABLE_REFERENCE') {
            return effectiveRow[columnIndexInTable];
        }

        throw new ValidationError(`Could not find column ${expression.attribute} in table ${expression.table}`);
    }

    if (expression.type === 'BoundColumn') {
        const columnName = expression.column;
        const tableName = expression.table || expression.tableAlias || expression.tableName;

        // Find matching column in tableColumns
        const columnIndex = tableColumns.findIndex(col =>
            col.name.toLowerCase() === columnName.toLowerCase() &&
            (tableName ? (col.tableAlias === tableName || col.tableName === tableName) : true)
        );

        if (columnIndex === -1) {
            throw new ValidationError(`Unknown column: ${columnName}${tableName ? ' in table ' + tableName : ''}`);
        }

        const effectiveRow = row.isGroup ? row.rows[0] : row;

        if (fromClause) {
            const isJoin = (fromClause.type === 'JOIN_CLAUSE' || fromClause.type === 'BoundJoin' ||
                (fromClause.from && (fromClause.from.type === 'JOIN_CLAUSE' || fromClause.from.type === 'BoundJoin')));

            if (isJoin) {
                const colDef = tableColumns[columnIndex];
                const rowKey = colDef.tableAlias || colDef.tableName;

                if (effectiveRow[rowKey]) {
                    const tableData = tables.get(colDef.tableName);
                    const relativeIndex = tableData.columns.findIndex(c => c.name.toLowerCase() === columnName.toLowerCase());
                    return effectiveRow[rowKey][relativeIndex];
                }
            }
        }

        return effectiveRow[columnIndex];
    }

    if (expression.type === 'UNARY_EXPRESSION') {
        const right = evaluateExpression(tables, expression.right, row, tableColumns, selectExpressions, fromClause, isOrderBy);

        if (expression.operator === TOKEN_TYPES.MINUS) {
            if (!isNumeric(right) && right !== null) {
                throw new ValidationError(`Invalid operand type for unary minus: ${typeof right}`);
            }
            if (right === null) return null;
            if (isDecimal(right)) return right.negated();
            return -right;
        }

        if (expression.operator === 'NOT') {
            if (typeof right !== 'boolean' && right !== null) {
                throw new ValidationError(`Invalid operand type for NOT: ${typeof right}`);
            }
            if (right === null) return null;
            return !right;
        }
    }

    if (expression.type === 'BINARY_EXPRESSION' || expression.type === 'BoundBinaryExpression') {
        const left = evaluateExpression(tables, expression.left, row, tableColumns, selectExpressions, fromClause, isOrderBy);
        const right = evaluateExpression(tables, expression.right, row, tableColumns, selectExpressions, fromClause, isOrderBy);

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

        if (isNumericOperation) {
            if ((!isNumeric(left) && left !== null) || (!isNumeric(right) && right !== null)) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be numbers.`);
            }
        } else if (isRelationalOperation) {
            // Allow numeric, boolean, or same temporal types for comparison
            const bothNumeric = (isNumeric(left) || left === null) && (isNumeric(right) || right === null);
            const bothBoolean = (typeof left === 'boolean' || left === null) && (typeof right === 'boolean' || right === null);

            // For temporal types, enforce same-type comparison (PostgreSQL behavior)
            const leftTemporalType = getTemporalType(left);
            const rightTemporalType = getTemporalType(right);
            const bothTemporal = (leftTemporalType !== null || left === null) && (rightTemporalType !== null || right === null);

            if (bothTemporal && leftTemporalType !== null && rightTemporalType !== null && leftTemporalType !== rightTemporalType) {
                throw new ValidationError(`Cannot compare ${leftTemporalType} with ${rightTemporalType}. Temporal types must match.`);
            }

            if (!(bothNumeric || bothBoolean || bothTemporal)) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be numbers, booleans, or matching temporal types.`);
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
                    // Temporal vs Temporal: must match specific type (DATE vs DATE)
                    if (leftTemporalType !== rightTemporalType) {
                        throw new ValidationError(`Cannot compare ${leftTemporalType} with ${rightTemporalType}. Temporal types must match.`);
                    }
                } else if (typeof left !== typeof right) {
                    // Type mismatch for other cases (e.g. string vs boolean)
                    throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be of the same type.`);
                }
            }
        }

        // Check division by zero for both number and Decimal
        if (expression.operator === TOKEN_TYPES.SLASH) {
            const rightIsZero = isDecimal(right) ? right.isZero() : right === 0;
            if (isNumeric(right) && rightIsZero) {
                throw new DivisionByZeroError();
            }
        }

        switch (expression.operator) {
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
        }
    }

    if (expression.type === 'FUNCTION_CALL') {
        if (['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(expression.functionName)) {
            if (!row.isGroup) {
                throw new ValidationError(`Aggregate function ${expression.functionName} must be used with GROUP BY or in an aggregate query.`);
            }

            const rows = row.rows;

            if (expression.functionName === 'COUNT') {
                if (expression.arguments.length === 0) { // COUNT() - syntactically invalid usually, but...
                    throw new ValidationError('COUNT requires an argument');
                }
                if (expression.arguments[0].type === 'ASTERISK') {
                    return rows.length;
                }
                // COUNT(expression) - count non-null values
                const values = rows.map(r => evaluateExpression(tables, expression.arguments[0], r, tableColumns, selectExpressions, fromClause, isOrderBy));
                return values.filter(v => v !== null).length;
            }

            if (rows.length === 0) return null; // Standard SQL behavior for empty set (except COUNT, handled above)
            // Though if rows.length is 0, COUNT(*)=0 handled above.
            // If we have strict empty group handling (e.g. empty table with no group by), index.js logic handles the "empty row" case?

            const values = rows.map(r => evaluateExpression(tables, expression.arguments[0], r, tableColumns, selectExpressions, fromClause, isOrderBy));
            const validValues = values.filter(v => v !== null);

            if (expression.functionName === 'SUM') {
                if (validValues.length === 0) return null;
                if (validValues.some(v => !isNumeric(v))) throw new ValidationError('SUM requires numeric values');
                // Use Decimal arithmetic for precision
                return validValues.reduce((a, b) => toDecimal(a).plus(toDecimal(b)), new Decimal(0));
            }

            if (expression.functionName === 'AVG') {
                if (validValues.length === 0) return null;
                if (validValues.some(v => !isNumeric(v))) throw new ValidationError('AVG requires numeric values');
                // Use Decimal arithmetic for precision, then divide
                const sum = validValues.reduce((a, b) => toDecimal(a).plus(toDecimal(b)), new Decimal(0));
                return sum.dividedBy(validValues.length);
            }

            if (expression.functionName === 'MIN') {
                if (validValues.length === 0) return null;
                let min = validValues[0];
                for (let i = 1; i < validValues.length; i++) {
                    if (compareValues(validValues[i], min) < 0) min = validValues[i];
                }
                return min;
            }

            if (expression.functionName === 'MAX') {
                if (validValues.length === 0) return null;
                let max = validValues[0];
                for (let i = 1; i < validValues.length; i++) {
                    if (compareValues(validValues[i], max) > 0) max = validValues[i];
                }
                return max;
            }
        }

        const args = expression.arguments.map(arg => evaluateExpression(tables, arg, row, tableColumns, selectExpressions, fromClause, isOrderBy));
        switch (expression.functionName) {
            case 'ABS':
                if (args.length > 1) {
                    throw new ValidationError(`Too many arguments for ABS, expected 1 but got ${args.length}`);
                } else if (!isNumeric(args[0]) && args[0] !== null) {
                    throw new ValidationError(`Invalid argument type for ABS: ${typeof args[0]}. Must be numeric.`);
                }
                if (args[0] === null) return null;
                return isDecimal(args[0]) ? args[0].abs() : Math.abs(args[0]);
            case 'MOD':
                if (args.length !== 2) {
                    throw new ValidationError(`Invalid number of arguments for MOD, expected 2 but got ${args.length}`);
                }
                if (!isNumeric(args[0]) && args[0] !== null || !isNumeric(args[1]) && args[1] !== null) {
                    throw new ValidationError(`Invalid argument types for MOD: ${typeof args[0]} and ${typeof args[1]}. Both must be numeric.`);
                }
                if (args[0] === null || args[1] === null) return null;
                if (isDecimal(args[0]) || isDecimal(args[1])) {
                    const decA = toDecimal(args[0]);
                    const decB = toDecimal(args[1]);
                    if (decB.isZero()) throw new DivisionByZeroError();
                    return decA.mod(decB);
                }
                if (args[1] === 0) throw new DivisionByZeroError();
                return args[0] % args[1];
            default:
                throw new Error(`Unknown function: ${expression.functionName}`);
        }
    }

    if (expression.type === 'BoundFunction') {
        const funcName = expression.name;
        // Arguments are already bound
        const args = expression.args;

        // Re-map to FUNCTION_CALL structure to reuse logic?
        // Or duplicate logic? Logic is coupled with validation/aggregates.
        // For now, construct a fake FUNCTION_CALL object and recurse?
        // But args need to be evaluated.
        // Existing FUNCTION_CALL block evaluates args.

        // We can just construct a compatibility object and let the FUNCTION_CALL block handle it?
        // But expression.type check will fail.

        // Let's pass a modified expression object to a helper?
        // Or better: duplicate the switch/case for function names, calling evaluateExpression on args.

        // Aggregate functions handle their own argument evaluation per-row.
        // Scalar functions need their arguments evaluated before call.
        let evalArgs = [];
        if (!expression.isAggregate) {
            evalArgs = args.map(arg => evaluateExpression(tables, arg, row, tableColumns, selectExpressions, fromClause, isOrderBy));
        }

        // Helper to share logic?
        // Let's just handle common functions here.

        switch (funcName) {
            case 'COUNT':
            case 'SUM':
            case 'AVG':
            case 'MIN':
            case 'MAX': {
                // Should have been handled by Aggregate binding/processing?
                // But evaluateExpression is called per-row. 
                // For non-group calls, we need the aggregate logic which expects `row.rows`.
                // We can reuse the existing block by mutating type/props? No.

                // Copy-paste existing aggregate logic:
                if (!row.isGroup) {
                    throw new ValidationError(`Aggregate function ${funcName} must be used with GROUP BY or in an aggregate query.`);
                }
                const rows = row.rows;

                if (funcName === 'COUNT') {
                    if (args.length === 0) throw new ValidationError('COUNT requires an argument');
                    if (args[0].type === 'BoundStar' || args[0].type === 'ASTERISK') return rows.length;
                    const values = rows.map(r => evaluateExpression(tables, args[0], r, tableColumns, selectExpressions, fromClause, isOrderBy));
                    return values.filter(v => v !== null).length;
                }

                const values = rows.map(r => evaluateExpression(tables, args[0], r, tableColumns, selectExpressions, fromClause, isOrderBy));
                const validValues = values.filter(v => v !== null);

                if (funcName === 'SUM') {
                    if (validValues.length === 0) return null;
                    if (validValues.some(v => !isNumeric(v))) throw new ValidationError('SUM requires numeric values');
                    return validValues.reduce((a, b) => toDecimal(a).plus(toDecimal(b)), new Decimal(0));
                }

                if (funcName === 'AVG') {
                    if (validValues.length === 0) return null;
                    if (validValues.some(v => !isNumeric(v))) throw new ValidationError('AVG requires numeric values');
                    const sum = validValues.reduce((a, b) => toDecimal(a).plus(toDecimal(b)), new Decimal(0));
                    return sum.dividedBy(validValues.length);
                }

                if (funcName === 'MIN') {
                    if (validValues.length === 0) return null;
                    let min = validValues[0];
                    for (let i = 1; i < validValues.length; i++) {
                        if (compareValues(validValues[i], min) < 0) min = validValues[i];
                    }
                    return min;
                }

                if (funcName === 'MAX') {
                    if (validValues.length === 0) return null;
                    let max = validValues[0];
                    for (let i = 1; i < validValues.length; i++) {
                        if (compareValues(validValues[i], max) > 0) max = validValues[i];
                    }
                    return max;
                }
                break;
            }

            case 'ABS':
                if (evalArgs.length > 1) throw new ValidationError(`Too many arguments for ABS`);
                if (!isNumeric(evalArgs[0]) && evalArgs[0] !== null) throw new ValidationError(`Invalid argument type for ABS`);
                if (evalArgs[0] === null) return null;
                return isDecimal(evalArgs[0]) ? evalArgs[0].abs() : Math.abs(evalArgs[0]);

            case 'MOD':
                if (evalArgs.length !== 2) throw new ValidationError(`Invalid number of arguments for MOD`);
                if ((!isNumeric(evalArgs[0]) && evalArgs[0] !== null) || (!isNumeric(evalArgs[1]) && evalArgs[1] !== null)) throw new ValidationError(`Invalid argument types for MOD`);
                if (evalArgs[0] === null || evalArgs[1] === null) return null;
                if (isDecimal(evalArgs[0]) || isDecimal(evalArgs[1])) {
                    const decA = toDecimal(evalArgs[0]);
                    const decB = toDecimal(evalArgs[1]);
                    if (decB.isZero()) throw new DivisionByZeroError();
                    return decA.mod(decB);
                }
                if (evalArgs[1] === 0) throw new DivisionByZeroError();
                return evalArgs[0] % evalArgs[1];

            default:
                throw new Error(`Unknown function: ${funcName}`);
        }
    }

    if (expression.type === 'BoundStar') {
        return null; // Should usually be handled by COUNT logic
    }

    if (expression.type === 'BoundUnaryExpression') {
        const right = evaluateExpression(tables, expression.right, row, tableColumns, selectExpressions, fromClause, isOrderBy);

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

    throw new Error(`Unknown expression type: ${expression.type}`);
}

export default evaluateExpression;