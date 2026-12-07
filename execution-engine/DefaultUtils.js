import ValidationError from './errors/ValidationError.js';
import { AGGREGATE_FUNCTION_NAMES } from './AggregateUtils.js';
import evaluateExpression from './evaluateExpression.js';
import { validateAndCastValue } from './ValueUtils.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { BindingContext } from '../query-processor/binder/BindingContext.js';
import * as TypeSystem from '../query-processor/binder/TypeSystem.js';

const AGGREGATE_FUNCTIONS = AGGREGATE_FUNCTION_NAMES;

/**
 * Recursively walks a raw column `DEFAULT` AST expression and rejects constructs
 * forbidden in default expressions (column references, subqueries, parameters, aggregates).
 * @param {Object|null|undefined} expr - Raw AST expression node
 */
function assertStaticDefaultAst(expr) {
    if (!expr || typeof expr !== 'object') return;

    switch (expr.type) {
        case 'IDENTIFIER':
        case 'SCOPED_IDENTIFIER':
            throw new ValidationError(
                `cannot use column reference "${expr.attribute || expr.value}" in DEFAULT expression`,
                '0A000'
            );
        case 'PARAMETER':
            throw new ValidationError('cannot use parameter in DEFAULT expression', '0A000');
        case 'SUBQUERY_EXISTS':
        case 'SCALAR_SUBQUERY':
        case 'SUBQUERY_IN':
        case 'SUBQUERY_ANY':
        case 'SUBQUERY_ALL':
            throw new ValidationError('cannot use subquery in DEFAULT expression', '0A000');
        case 'WINDOW_FUNCTION_EXPRESSION':
            throw new ValidationError(
                `cannot use window function ${expr.functionName || ''} in DEFAULT expression`.replace(/  +/g, ' '),
                '42803'
            );
        case 'FUNCTION_CALL': {
            const upperName = (expr.functionName || '').toUpperCase();
            if (AGGREGATE_FUNCTIONS.has(upperName)) {
                throw new ValidationError(`cannot use aggregate function ${upperName} in DEFAULT expression`, '42803');
            }
            for (const arg of expr.arguments || []) {
                assertStaticDefaultAst(arg);
            }
            if (expr.filter) {
                assertStaticDefaultAst(expr.filter);
            }
            return;
        }
        case 'UNARY_EXPRESSION':
            assertStaticDefaultAst(expr.right);
            return;
        case 'BINARY_EXPRESSION':
            assertStaticDefaultAst(expr.left);
            assertStaticDefaultAst(expr.right);
            return;
        case 'CAST_EXPRESSION':
            assertStaticDefaultAst(expr.expression);
            return;
        case 'COALESCE_EXPRESSION':
            for (const arg of expr.arguments || []) {
                assertStaticDefaultAst(arg);
            }
            return;
        case 'NULLIF_EXPRESSION':
            assertStaticDefaultAst(expr.left);
            assertStaticDefaultAst(expr.right);
            return;
        case 'AT_TIME_ZONE_EXPRESSION':
            assertStaticDefaultAst(expr.expression);
            assertStaticDefaultAst(expr.timezone);
            return;
        case 'BETWEEN_EXPRESSION':
            assertStaticDefaultAst(expr.left);
            assertStaticDefaultAst(expr.lowerBound);
            assertStaticDefaultAst(expr.upperBound);
            return;
        case 'IS_NULL_EXPRESSION':
            assertStaticDefaultAst(expr.left);
            return;
        case 'IN_LIST_EXPRESSION':
            assertStaticDefaultAst(expr.left);
            for (const v of expr.values || []) {
                assertStaticDefaultAst(v);
            }
            return;
        case 'CASE_EXPRESSION':
            assertStaticDefaultAst(expr.baseExpression);
            for (const c of expr.cases || []) {
                assertStaticDefaultAst(c.condition);
                assertStaticDefaultAst(c.result);
            }
            assertStaticDefaultAst(expr.elseResult);
            return;
        case 'LITERAL':
        case 'TYPED_LITERAL':
            return;
        default:
            throw new ValidationError(`Unsupported expression type '${expr.type}' in DEFAULT clause`, '0A000');
    }
}

/**
 * Evaluates a column's `DEFAULT` expression dynamically at statement execution time
 * (so volatile expressions like `CURRENT_TIMESTAMP` and `NOW()` capture the live clock).
 * Returns `null` when the column defines no default.
 * @param {import('../catalog/ColumnDescriptor.js').ColumnDescriptor|Object} colDef - Column definition
 * @param {Map} tables - Catalog tables map
 * @param {Object|null} [session=null] - Active session context
 * @returns {*} Evaluated default value (before column cast/NOT NULL validation)
 */
export function evaluateColumnDefault(colDef, tables, session = null) {
    if (!colDef) return null;
    if (colDef.hasDefault && colDef.defaultExpr) {
        return evaluateExpression(tables, colDef.defaultExpr, [], [], [], null, false, session, null);
    }
    if (colDef.default !== undefined) {
        return colDef.default;
    }
    return null;
}

/**
 * Validates all `DEFAULT` expressions declared in a `CREATE TABLE` column list before
 * persisting the table to the Catalog:
 * 1. Rejects column references, subqueries, parameters, and aggregate functions.
 * 2. Binds the expression against an empty scope and verifies type compatibility.
 * 3. Trial-evaluates and checks value/range/length constraints against the column type.
 * @param {Array<Object>} columns - Parsed `COLUMN_DEFINITION` AST entries
 * @param {import('../catalog/Catalog.js').Catalog} catalog - Database catalog
 * @param {Map} tables - Catalog tables map
 * @param {Object|null} [session=null] - Active session context
 */
export function validateColumnDefaults(columns, catalog, tables, session = null) {
    const binder = new Binder(catalog);
    const emptyCtx = new BindingContext(catalog);

    for (const col of columns) {
        if (!col.hasDefault || !col.defaultExpr) continue;

        assertStaticDefaultAst(col.defaultExpr);

        const boundDefault = binder.expressionBinder.bindExpression(col.defaultExpr, emptyCtx, null, col.dataType);
        if (binder.expressionBinder.hasWindowFunctions(boundDefault)) {
            throw new ValidationError('cannot use window function in DEFAULT expression', '42803');
        }
        if (!TypeSystem.isAssignable(col.dataType, boundDefault.dataType)) {
            throw new ValidationError(
                `Column "${col.name}" is of type ${col.dataType} but default expression is of type ${boundDefault.dataType}`,
                '42804'
            );
        }

        let sampleVal;
        try {
            sampleVal = evaluateExpression(tables, col.defaultExpr, [], [], [], null, false, session, null);
        } catch (err) {
            if (err instanceof ValidationError) throw err;
            throw new ValidationError(err.message, err.sqlState || '42804');
        }

        try {
            // Validate type, format, and numeric range eagerly while deferring NOT NULL and
            // character length limits to INSERT/UPDATE evaluation, matching PostgreSQL DDL behavior.
            validateAndCastValue(sampleVal, { ...col, notNull: false, maxLength: null });
        } catch (err) {
            // Preserve 42804 (datatype_mismatch) for incompatible DEFAULT expressions even when string coercion throws 22P02
            const sqlState = err.sqlState === '22P02' ? '42804' : (err.sqlState || '42804');
            throw new ValidationError(err.message, sqlState);
        }
    }
}
