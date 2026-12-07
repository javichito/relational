import { TOKEN_TYPES } from "../parser/index.js";
import ValidationError from "./errors/ValidationError.js";
import findTable from "./findTable.js";
import { normalizeTypeName, isNumericType, isTemporalType, isTextType } from "./TypeUtils.js";
import * as TypeSystem from "../query-processor/binder/TypeSystem.js";

const getExpressionDataType = (expression, tableColumns, fromClause, selectExpressions = [], tables) => {

    // Bound nodes from the Binder carry a pre-resolved dataType
    if (expression.type?.startsWith('Bound') && expression.dataType) {
        return expression.dataType;
    }

    if (expression.type === 'PARAMETER') {
        return expression.dataType || 'TEXT';
    }

    if (expression.type === 'LITERAL') {
        const val = expression.value;
        if (typeof val === 'bigint') return 'BIGINT';
        const type = expression.dataType;
        return type === 'NUMBER' ? 'INTEGER' : type;
    }

    // Handle typed date/time literals: DATE '2024-01-15', TIMESTAMP '...', etc.
    if (expression.type === 'TYPED_LITERAL') {
        return expression.dataType;
    }

    if (expression.type === 'IDENTIFIER') {
        // Prioritize table columns over aliases (standard SQL behavior)
        const matchingColumns = tableColumns.filter(col => col.name.toLowerCase() === expression.value.toLowerCase());
        if (matchingColumns.length > 1) {
            throw new ValidationError(`Column reference '${expression.value}' is ambiguous`);
        }

        if (matchingColumns.length === 1) {
            return matchingColumns[0].dataType;
        }

        // If not a column, check if it's an alias
        const aliasExpression = selectExpressions.find(se => se.alias && se.alias.value.toLowerCase() === expression.value.toLowerCase());
        if (aliasExpression) {
            // Prevent circular alias resolution by passing empty selectExpressions
            return getExpressionDataType(aliasExpression.expression, tableColumns, fromClause, [], tables);
        }

        throw new ValidationError(`Unknown column: ${expression.value}`);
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
        if (expression.operator === TOKEN_TYPES.MINUS || expression.operator === TOKEN_TYPES.PLUS) {
            if (!isNumericType(rightType) && rightType !== 'NULL') {
                throw new ValidationError(`Invalid operand type for unary ${expression.operator}: ${rightType}`);
            }
            if (rightType === 'NUMERIC' || rightType === 'DECIMAL') return 'NUMERIC';
            if (rightType === 'BIGINT') return 'BIGINT';
            return 'INTEGER';
        }
        if (expression.operator === 'NOT') {
            if (rightType !== 'BOOLEAN' && rightType !== 'NULL') {
                throw new ValidationError(`Invalid operand type for NOT: ${rightType}`);
            }
            return 'BOOLEAN';
        }
    }

    if (
        expression.type === 'IN_LIST_EXPRESSION' ||
        expression.type === 'BoundInListExpression' ||
        expression.type === 'IS_NULL_EXPRESSION' ||
        expression.type === 'BoundIsNullExpression' ||
        expression.type === 'IS_DISTINCT_FROM_EXPRESSION' ||
        expression.type === 'BoundIsDistinctFromExpression' ||
        expression.type === 'IS_BOOLEAN_TEST_EXPRESSION' ||
        expression.type === 'BoundIsBooleanTestExpression' ||
        expression.type === 'ARRAY_QUANTIFIED_EXPRESSION' ||
        expression.type === 'BoundArrayQuantifiedExpression'
    ) {
        return 'BOOLEAN';
    }

    if (expression.type === 'BINARY_EXPRESSION') {
        if (expression.operator === '||' || expression.operator === TOKEN_TYPES.CONCAT) {
            return 'TEXT';
        }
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
            'LIKE',
            'ILIKE',
            TOKEN_TYPES.REGEX_MATCH,
            TOKEN_TYPES.REGEX_NOT_MATCH,
            TOKEN_TYPES.REGEX_IMATCH,
            TOKEN_TYPES.REGEX_NOT_IMATCH,
        ].includes(expression.operator);

        if (isNumericOperation) {
            if (isTemporalType(leftType) || isTemporalType(rightType)) {
                const temporalResult = TypeSystem.resolveTemporalArithmeticType(expression.operator, leftType, rightType);
                if (temporalResult) return temporalResult;
            }
            if ((!isNumericType(leftType) && leftType !== 'NULL') || (!isNumericType(rightType) && rightType !== 'NULL')) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${leftType} and ${rightType}. Both must be numbers.`);
            }
            // Type widening: if either operand is NUMERIC/DECIMAL, result is NUMERIC
            if (leftType === 'NUMERIC' || leftType === 'DECIMAL' || rightType === 'NUMERIC' || rightType === 'DECIMAL') {
                return 'NUMERIC';
            }
            return 'INTEGER';
        } else if (isRelationalOperation) {
            // Allow numeric, boolean, text, or matching temporal types
            const bothNumeric = (isNumericType(leftType) || leftType === 'NULL') && (isNumericType(rightType) || rightType === 'NULL');
            const bothBoolean = ['BOOLEAN', 'NULL'].includes(leftType) && ['BOOLEAN', 'NULL'].includes(rightType);
            const bothText = (isTextType(leftType) || leftType === 'NULL') && (isTextType(rightType) || rightType === 'NULL');
            const leftIsTemporal = isTemporalType(leftType) || leftType === 'NULL';
            const rightIsTemporal = isTemporalType(rightType) || rightType === 'NULL';
            const bothTemporal = leftIsTemporal && rightIsTemporal;
            const normLeft = normalizeTypeName(leftType);
            const normRight = normalizeTypeName(rightType);
            const bothSameCustom = (leftType === 'NULL' || !TypeSystem.isBuiltinType(leftType)) &&
                (rightType === 'NULL' || !TypeSystem.isBuiltinType(rightType)) &&
                (leftType === 'NULL' || rightType === 'NULL' || normLeft === normRight);

            if (bothTemporal && leftType !== 'NULL' && rightType !== 'NULL' && !TypeSystem.isComparableTemporalPair(leftType, rightType)) {
                throw new ValidationError(`Cannot compare ${leftType} with ${rightType}. Temporal types must match.`);
            }

            if (!(bothNumeric || bothBoolean || bothText || bothTemporal || bothSameCustom)) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${leftType} and ${rightType}. Both must be numbers, booleans, strings, or matching temporal types.`);
            }
            return 'BOOLEAN';
        } else if (isLogicalOperation) {
            if ((!['BOOLEAN', 'NULL'].includes(leftType)) || (!['BOOLEAN', 'NULL'].includes(rightType))) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${leftType} and ${rightType}. Both must be booleans.`);
            }
            return 'BOOLEAN';
        } else if (isEqualityOperation) {
            const normLeftType = normalizeTypeName(leftType);
            const normRightType = normalizeTypeName(rightType);
            if (
                normLeftType !== 'NULL' &&
                normRightType !== 'NULL' &&
                normLeftType !== normRightType &&
                !TypeSystem.isComparableTemporalPair(leftType, rightType)
            ) {
                throw new ValidationError(`Invalid operand types for ${expression.operator}: ${leftType} and ${rightType}. Both must be of the same type.`);
            }
            return 'BOOLEAN';
        }
    }

    if (expression.type === 'FUNCTION_CALL') {
        const fnName = expression.functionName?.toUpperCase();
        if (fnName === 'COUNT') return 'INTEGER';
        if (['AVG', 'SUM', 'STDDEV', 'STDDEV_SAMP', 'STDDEV_POP', 'VARIANCE', 'VAR_SAMP', 'VAR_POP'].includes(fnName)) {
            return 'NUMERIC';
        }
        if (['BOOL_AND', 'EVERY', 'BOOL_OR'].includes(fnName)) return 'BOOLEAN';
        if (fnName === 'STRING_AGG') return 'TEXT';
        if (fnName === 'JSON_AGG' || fnName === 'JSON_OBJECT_AGG') return 'JSON';
        if (fnName === 'JSONB_AGG' || fnName === 'JSONB_OBJECT_AGG') return 'JSONB';
        if (fnName === 'ARRAY_AGG') {
            const elem = expression.arguments?.[0]
                ? getExpressionDataType(expression.arguments[0], tableColumns, fromClause, selectExpressions, tables)
                : 'ANY';
            return `${elem === 'STRING' ? 'TEXT' : elem}[]`;
        }
        if (fnName === 'MIN' || fnName === 'MAX' || fnName === 'ABS') {
            return getExpressionDataType(expression.arguments[0], tableColumns, fromClause, selectExpressions, tables);
        }
        if (fnName === 'MOD') {
            const leftType = getExpressionDataType(expression.arguments[0], tableColumns, fromClause, selectExpressions, tables);
            const rightType = getExpressionDataType(expression.arguments[1], tableColumns, fromClause, selectExpressions, tables);
            if (leftType === 'NUMERIC' || leftType === 'DECIMAL' || rightType === 'NUMERIC' || rightType === 'DECIMAL') {
                return 'NUMERIC';
            }
            return 'INTEGER';
        }
        if (fnName === 'CURRENT_TIMESTAMP' || fnName === 'NOW') return 'TIMESTAMPTZ';
        if (fnName === 'TO_TIMESTAMP') return 'TIMESTAMP';
        if (fnName === 'CURRENT_DATE' || fnName === 'TO_DATE') return 'DATE';
        if (fnName === 'CURRENT_TIME') return 'TIME';
        if (fnName === 'EXTRACT' || fnName === 'DATE_PART') return 'DOUBLE PRECISION';
        if (fnName === 'DATE_TRUNC') {
            const srcType = expression.arguments?.[1]
                ? getExpressionDataType(expression.arguments[1], tableColumns, fromClause, selectExpressions, tables)
                : 'TIMESTAMP';
            return srcType === 'TIMESTAMPTZ' ? 'TIMESTAMPTZ' : 'TIMESTAMP';
        }
        if (fnName === 'AGE') return 'INTERVAL';
        if (['NEXTVAL', 'CURRVAL', 'SETVAL', 'LASTVAL'].includes(fnName)) return 'BIGINT';
        if (['ROUND', 'CEIL', 'CEILING', 'FLOOR', 'TRUNC', 'TRUNCATE'].includes(fnName)) return 'NUMERIC';
        if (['POWER', 'POW', 'SQRT', 'RANDOM', 'LN', 'LOG'].includes(fnName)) return 'DOUBLE PRECISION';
        if (['SIGN', 'ASCII', 'POSITION', 'STRPOS', 'LENGTH', 'CHAR_LENGTH', 'CHARACTER_LENGTH'].includes(fnName)) return 'INTEGER';
        if (fnName === 'GREATEST' || fnName === 'LEAST') {
            return expression.arguments?.[0]
                ? getExpressionDataType(expression.arguments[0], tableColumns, fromClause, selectExpressions, tables)
                : 'ANY';
        }
        if ([
            'VERSION', 'PG_GET_USERBYID', 'CURRENT_DATABASE', 'CURRENT_SETTING',
            'CURRENT_SCHEMA', 'CURRENT_SCHEMAS', 'CURRENT_USER', 'SESSION_USER',
            'PG_GET_SERIAL_SEQUENCE', 'PG_NOTIFY', 'SLEEP', 'PG_SLEEP',
            'CONCAT', 'CONCAT_WS', 'MD5', 'SUBSTR', 'SUBSTRING',
            'TRIM', 'BTRIM', 'LTRIM', 'RTRIM', 'REPLACE',
            'LEFT', 'RIGHT', 'LPAD', 'RPAD', 'REPEAT', 'REVERSE',
            'SPLIT_PART', 'INITCAP', 'UPPER', 'LOWER'
        ].includes(fnName)) {
            return 'TEXT';
        }
        return 'INTEGER';
    }

    if (expression.type === 'BoundSubqueryExists') {
        return 'BOOLEAN';
    }

    if (expression.type === 'BoundScalarSubquery') {
        return expression.dataType || 'UNKNOWN';
    }

    if (expression.type === 'BoundSubqueryIn') {
        return 'BOOLEAN';
    }

    if (expression.type === 'BoundSubqueryAny') {
        return 'BOOLEAN';
    }

    if (expression.type === 'BoundSubqueryAll') {
        return 'BOOLEAN';
    }

    if (expression.type === 'CAST_EXPRESSION' || expression.type === 'BoundCastExpression') {
        return expression.targetType?.dataType || expression.dataType || 'UNKNOWN';
    }

    if (expression.type === 'AT_TIME_ZONE_EXPRESSION' || expression.type === 'BoundAtTimeZoneExpression') {
        if (expression.dataType) return expression.dataType;
        const innerType = expression.expression
            ? getExpressionDataType(expression.expression, tableColumns, fromClause, selectExpressions, tables)
            : 'TIMESTAMPTZ';
        return (innerType === 'TIMESTAMP' || innerType === 'DATE') ? 'TIMESTAMPTZ' : 'TIMESTAMP';
    }

    if (expression.type === 'BoundCoalesceExpression' || expression.type === 'COALESCE_EXPRESSION') {
        return expression.dataType || 'UNKNOWN';
    }

    if (expression.type === 'BoundNullIfExpression' || expression.type === 'NULLIF_EXPRESSION') {
        return expression.dataType || 'UNKNOWN';
    }

    throw new Error(`Unknown expression type for data type evaluation: ${expression.type}`);
}

export default getExpressionDataType;
