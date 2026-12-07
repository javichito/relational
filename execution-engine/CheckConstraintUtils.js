import ValidationError from './errors/ValidationError.js';
import evaluateExpression from './evaluateExpression.js';
import { TableDescriptor, ColumnDescriptor } from '../catalog/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { BindingContext } from '../query-processor/binder/BindingContext.js';
import * as TypeSystem from '../query-processor/binder/TypeSystem.js';

/**
 * Recursively detects whether a bound expression tree contains any subquery node.
 * @param {Object|null|undefined} node - Bound expression AST node
 * @returns {boolean}
 */
function containsSubquery(node) {
    if (!node || typeof node !== 'object') return false;
    if (
        node.type === 'BoundScalarSubquery' ||
        node.type === 'BoundSubqueryExists' ||
        node.type === 'BoundSubqueryIn' ||
        node.type === 'BoundSubqueryAny' ||
        node.type === 'BoundSubqueryAll'
    ) {
        return true;
    }
    for (const val of Object.values(node)) {
        if (Array.isArray(val)) {
            if (val.some(item => containsSubquery(item))) return true;
        } else if (val && typeof val === 'object') {
            if (containsSubquery(val)) return true;
        }
    }
    return false;
}

/**
 * Validates all CHECK constraint expressions at CREATE TABLE time against the
 * new table's declared columns, rejecting unknown columns, subqueries, aggregates,
 * and non-boolean expressions.
 * @param {Array<{ name: string, expression: Object }>} checkConstraints - Parsed CHECK constraints
 * @param {string} tableName - Target table name
 * @param {string} schemaName - Target schema name
 * @param {Array<Object>} columnDefs - Column definition objects from CREATE TABLE
 * @param {import('../catalog/Catalog.js').Catalog} catalog - Database catalog
 */
export function validateCheckConstraints(checkConstraints, tableName, schemaName, columnDefs, catalog) {
    if (!Array.isArray(checkConstraints) || checkConstraints.length === 0) {
        return;
    }

    const colDescriptors = columnDefs.map(c => (c instanceof ColumnDescriptor ? c : new ColumnDescriptor(c)));
    const tempTable = new TableDescriptor(tableName, colDescriptors, null, schemaName);
    const binder = new Binder(catalog, [schemaName]);
    const context = new BindingContext(catalog);
    context.registerTable(tableName, tempTable, schemaName);

    for (const check of checkConstraints) {
        const boundExpr = binder.expressionBinder.bindExpression(check.expression, context, null, 'BOOLEAN');
        if (containsSubquery(boundExpr)) {
            throw new ValidationError(
                `cannot use subquery in check constraint "${check.name}"`,
                '0A000'
            );
        }
        if (binder.expressionBinder.hasAggregates(boundExpr)) {
            throw new ValidationError(
                `cannot use aggregate function in check constraint "${check.name}"`,
                '42803'
            );
        }
        if (binder.expressionBinder.hasWindowFunctions(boundExpr)) {
            throw new ValidationError(
                `cannot use window function in check constraint "${check.name}"`,
                '42803'
            );
        }
        if (
            !TypeSystem.isBoolean(boundExpr.dataType) &&
            boundExpr.dataType !== 'NULL' &&
            boundExpr.dataType !== 'UNKNOWN'
        ) {
            throw new ValidationError(
                `argument of CHECK must be type boolean, not type ${boundExpr.dataType}`,
                '42804'
            );
        }
    }
}

/**
 * Evaluates all CHECK constraints on `table` against a candidate row for INSERT or UPDATE.
 * Per SQL standard, a CHECK constraint passes when it evaluates to `true` or `NULL`
 * and fails ONLY when it evaluates strictly to `false` (throwing SQLSTATE `23514`).
 * @param {import('../catalog/TableDescriptor.js').TableDescriptor} table - Target table descriptor
 * @param {Array<*>} row - Candidate row values aligned with `table.columns`
 * @param {Map|Object} tables - Tables view for expression evaluation
 * @param {Object|null} [session=null] - Active session context
 * @param {import('../catalog/Catalog.js').Catalog|null} [catalog=null] - Database catalog
 */
export function enforceCheckConstraints(table, row, tables, session = null, catalog = null) {
    if (!table || !Array.isArray(table.checkConstraints) || table.checkConstraints.length === 0) {
        return;
    }

    const schemaName = table.schema ?? 'public';
    const columns = table.columns.map(c => ({
        ...c,
        schemaName,
        tableName: table.name,
        tableAlias: table.name
    }));

    for (const check of table.checkConstraints) {
        if (!check._boundExpr) {
            const binder = new Binder(catalog, [schemaName]);
            const context = new BindingContext(catalog);
            context.registerTable(table.name, table, schemaName);
            check._boundExpr = binder.expressionBinder.bindExpression(check.expression, context, null, 'BOOLEAN');
        }
        const result = evaluateExpression(
            tables,
            check._boundExpr,
            row,
            columns,
            [],
            null,
            false,
            session,
            null
        );
        // SQL three-valued logic: UNKNOWN (null/undefined) satisfies CHECK; only strict false violates it
        if (result === false) {
            throw new ValidationError(
                `new row for relation "${table.name}" violates check constraint "${check.name}"`,
                '23514',
                { schemaName, tableName: table.name, constraintName: check.name }
            );
        }
    }
}
