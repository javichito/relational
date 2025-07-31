import { TOKEN_TYPES } from "../parser/index.js";
import ValidationError from "./errors/ValidationError.js";
import findTable from "./findTable.js";

const getExpressionDataType = (expression, tableColumns, fromClause, selectExpressions = [], tables) => {

    if (expression.type === 'LITERAL') {
        return expression.dataType;
    }

    if (expression.type === 'IDENTIFIER') {
        const aliasExpression = selectExpressions.find(se => se.alias && se.alias.value.toLowerCase() === expression.value.toLowerCase());
        if (aliasExpression) {
            return getExpressionDataType(aliasExpression.expression, tableColumns, fromClause, selectExpressions, tables);
        }

        const matchingColumns = tableColumns.filter(col => col.name.toLowerCase() === expression.value.toLowerCase());
        if (matchingColumns.length > 1) {
            throw new ValidationError(`Column reference '${expression.value}' is ambiguous`);
        }

        const column = matchingColumns[0];
        if (!column) {
            throw new ValidationError(`Unknown column: ${expression.value}`);
        }
        return column.dataType;
    }

    if (expression.type === 'SCOPED_IDENTIFIER') {
        const table = findTable(fromClause.from, expression.table);
        if (!table) {
            throw new ValidationError(`Unknown table: ${expression.table}`);
        }

        const tableData = tables.get(table.tableName);
        const column = tableData.columns.find(col => col.name.toLowerCase() === expression.attribute.toLowerCase());

        if (!column) {
            throw new ValidationError(`Unknown column: ${expression.attribute}`);
        }
        return column.dataType;
    }

    if (expression.type === 'UNARY_EXPRESSION') {
        const rightType = getExpressionDataType(expression.right, tableColumns, fromClause, selectExpressions, tables);
        if (expression.operator === TOKEN_TYPES.MINUS) {
            if (rightType !== 'INTEGER' && rightType !== 'NUMBER' && rightType !== 'NULL') {
                throw new ValidationError(`Invalid operand type for unary minus: ${rightType}`);
            }
            return 'INTEGER';
        }
        if (expression.operator === 'NOT') {
            if (rightType !== 'BOOLEAN' && rightType !== 'NULL') {
                throw new ValidationError(`Invalid operand type for NOT: ${rightType}`);
            }
            return 'BOOLEAN';
        }
    }

    if (expression.type === 'BINARY_EXPRESSION') {
        const leftType = getExpressionDataType(expression.left, tableColumns, fromClause, selectExpressions, tables);
        const rightType = getExpressionDataType(expression.right, tableColumns, fromClause, selectExpressions, tables);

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
            if ((!['INTEGER', 'NUMBER', 'NULL'].includes(leftType)) || (!['INTEGER', 'NUMBER', 'NULL'].includes(rightType))) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${leftType} and ${rightType}. Both must be numbers.`);
            }
            return 'INTEGER';
        } else if (isRelationalOperation) {
            if (!(((['INTEGER', 'NUMBER', 'NULL'].includes(leftType)) && (['INTEGER', 'NUMBER', 'NULL'].includes(rightType)))
                    || ((['BOOLEAN', 'NULL'].includes(leftType)) && (['BOOLEAN', 'NULL'].includes(rightType))))) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${leftType} and ${rightType}. Both must be numbers or both must be booleans.`);
            }
            return 'BOOLEAN';
        } else if (isLogicalOperation) {
            if ((!['BOOLEAN', 'NULL'].includes(leftType)) || (!['BOOLEAN', 'NULL'].includes(rightType))) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${leftType} and ${rightType}. Both must be booleans.`);
            }
            return 'BOOLEAN';
        } else if (isEqualityOperation) {
            const normLeftType = leftType === 'NUMBER' ? 'INTEGER' : leftType;
            const normRightType = rightType === 'NUMBER' ? 'INTEGER' : rightType;
            if (normLeftType !== 'NULL' && normRightType !== 'NULL' && normLeftType !== normRightType) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${leftType} and ${rightType}. Both must be of the same type.`);
            }
            return 'BOOLEAN';
        }
    }

    if (expression.type === 'FUNCTION_CALL') {
        // For now, we don't have functions that return non-numeric types, so we can assume this is safe
        return 'INTEGER';
    }

    throw new Error(`Unknown expression type for data type evaluation: ${expression.type}`);
}

export default getExpressionDataType;
