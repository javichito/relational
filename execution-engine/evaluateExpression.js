import { TOKEN_TYPES } from "../parser/index.js";
import findTable from "./findTable.js";
import ValidationError from "./errors/ValidationError.js";
import DivisionByZeroError from "./errors/DivisionByZeroError.js";

const evaluateExpression = (tables, expression, row, tableColumns = [], selectExpressions = [], fromClause = null, isOrderBy = false) => {
    if (expression.type === 'LITERAL') {
        return expression.value;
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

    if (expression.type === 'UNARY_EXPRESSION') {
        const right = evaluateExpression(tables, expression.right, row, tableColumns, selectExpressions, fromClause, isOrderBy);

        if (expression.operator === TOKEN_TYPES.MINUS) {
            if (typeof right !== 'number') {
                throw new ValidationError(`Invalid operand type for unary minus: ${typeof right}`);
            }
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

    if (expression.type === 'BINARY_EXPRESSION') {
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
            if ((typeof left !== 'number' && left !== null) || (typeof right !== 'number' && right !== null)) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be numbers.`);
            }
        } else if (isRelationalOperation) {
            if (!((((typeof left === 'number' || left === null) && (typeof right === 'number' || right === null))
                || ((typeof left === 'boolean' || left === null) && (typeof right === 'boolean' || right === null))))) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be numbers or both must be booleans.`);
            }
        } else if (isLogicalOperation) {
            if ((typeof left !== 'boolean' && left !== null) || (typeof right !== 'boolean' && right !== null)) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be booleans.`);
            }
        } else if (isEqualityOperation) {
            if (left !== null && right !== null && typeof left !== typeof right) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${typeof left} and ${typeof right}. Both must be of the same type.`);
            }
        }

        if (expression.operator === TOKEN_TYPES.SLASH && typeof right === 'number' && right === 0) {
            throw new DivisionByZeroError();
        }

        switch (expression.operator) {
            case TOKEN_TYPES.PLUS:
                return (left === null || right === null) ? null : left + right;
            case TOKEN_TYPES.MINUS:
                return (left === null || right === null) ? null : left - right;
            case TOKEN_TYPES.ASTERISK:
                return (left === null || right === null) ? null : left * right;
            case TOKEN_TYPES.SLASH:
                return (left === null || right === null) ? null : Math.trunc(left / right);
            case 'AND':
                if (left === false || right === false) return false;
                if (left === null || right === null) return null;
                return left && right;
            case 'OR':
                if (left === true || right === true) return true;
                if (left === null || right === null) return null;
                return left || right;
            case TOKEN_TYPES.LESS_THAN:
                return (left === null || right === null) ? null : left < right;
            case TOKEN_TYPES.LESS_THAN_OR_EQUAL:
                return (left === null || right === null) ? null : left <= right;
            case TOKEN_TYPES.MORE_THAN:
                return (left === null || right === null) ? null : left > right;
            case TOKEN_TYPES.GREATER_THAN_OR_EQUAL:
                return (left === null || right === null) ? null : left >= right;
            case TOKEN_TYPES.EQUAL:
                return (left === null || right === null) ? null : left === right;
            case TOKEN_TYPES.NOT_EQUAL:
                return (left === null || right === null) ? null : left !== right;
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
                if (validValues.some(v => typeof v !== 'number')) throw new ValidationError('SUM requires numeric values');
                return validValues.reduce((a, b) => a + b, 0);
            }

            if (expression.functionName === 'AVG') {
                if (validValues.length === 0) return null;
                if (validValues.some(v => typeof v !== 'number')) throw new ValidationError('AVG requires numeric values');
                return Math.trunc(validValues.reduce((a, b) => a + b, 0) / validValues.length);
            }

            if (expression.functionName === 'MIN') {
                if (validValues.length === 0) return null;
                // Supports numbers and strings/booleans?
                let min = validValues[0];
                for (let i = 1; i < validValues.length; i++) {
                    if (validValues[i] < min) min = validValues[i];
                }
                return min;
            }

            if (expression.functionName === 'MAX') {
                if (validValues.length === 0) return null;
                let max = validValues[0];
                for (let i = 1; i < validValues.length; i++) {
                    if (validValues[i] > max) max = validValues[i];
                }
                return max;
            }
        }

        const args = expression.arguments.map(arg => evaluateExpression(tables, arg, row, tableColumns, selectExpressions, fromClause, isOrderBy));
        switch (expression.functionName) {
            case 'ABS':
                if (args.length > 1) {
                    throw new ValidationError(`Too many arguments for ABS, expected 1 but got ${args.length}`);
                } else if (typeof args[0] !== 'number' && args[0] !== null) {
                    throw new ValidationError(`Invalid argument type for ABS: ${typeof args[0]}. Must be a number.`);
                }
                return args[0] === null ? null : Math.abs(args[0]);
            case 'MOD':
                if ((typeof args[0] !== 'number' && args[0] !== null)
                    || (typeof args[1] !== 'number' && args[1] !== null)) {
                    throw new ValidationError(`Invalid argument types for MOD: ${typeof args[0]} and ${typeof args[1]}. Both must be numbers.`);
                }
                return (args[0] === null || args[1] === null) ? null : args[0] % args[1];
            default:
                throw new Error(`Unknown function: ${expression.functionName}`);
        }
    }

    throw new Error(`Unknown expression type: ${expression.type}`);
}

export default evaluateExpression;