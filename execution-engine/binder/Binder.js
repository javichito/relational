import { BindingContext } from "./BindingContext.js";
import ValidationError from "../errors/ValidationError.js";
import { isNumericType } from "../TypeUtils.js";

/**
 * Binder - Transforms AST into a Bound Logical Plan.
 *
 * Responsibilities:
 * - Resolve table and column names against Catalog
 * - Validate types (e.g. 1 + 'a' is invalid)
 * - Bind identifiers to unique IDs
 */
export class Binder {
    /**
     * @param {import('../../catalog/Catalog.js').Catalog} catalog
     */
    constructor(catalog) {
        this.catalog = catalog;
    }

    /**
     * Bind a SQL statement.
     * @param {Object} ast
     * @returns {Object} BoundStatement
     */
    bind(ast) {
        switch (ast.type) {
            case 'SELECT_STATEMENT':
                return this.bindSelect(ast);
            case 'INSERT_INTO_EXPRESSION':
                return this.bindInsert(ast);
            case 'UPDATE_STATEMENT':
                return this.bindUpdate(ast);
            case 'DELETE_STATEMENT':
                return this.bindDelete(ast);
            // Pass-through for statements that don't need binding yet (DDL, transaction control)
            default:
                return ast;
        }
    }

    /**
     * Bind a SELECT statement.
     * @param {Object} node
     * @returns {Object} BoundSelect
     */
    bindSelect(node) {
        const context = new BindingContext();
        const expressions = node.expressions || [];

        // 1. Identify Clauses
        const fromClause = expressions.find(e => e.type === 'FROM_CLAUSE');
        const whereClause = expressions.find(e => e.type === 'WHERE_CLAUSE');
        const groupByClause = expressions.find(e => e.type === 'GROUP_BY_CLAUSE');
        const havingClause = expressions.find(e => e.type === 'HAVING_CLAUSE');
        const orderByClause = expressions.find(e => e.type === 'ORDER_BY_CLAUSE');
        const limitClause = expressions.find(e => e.type === 'LIMIT_CLAUSE');

        const selectExprs = expressions.filter(e => e.type === 'SELECT_EXPRESSION');

        // 2. Bind FROM clause (populates context)
        const from = fromClause ? this.bindFrom(fromClause, context) : null;

        // 3. Bind WHERE clause
        const where = whereClause ? this.bindExpression(whereClause.expression, context) : null;
        if (where) {
            if (where.dataType !== 'BOOLEAN' && where.dataType !== 'NULL') {
                throw new ValidationError(`WHERE clause must evaluate to BOOLEAN, got ${where.dataType}`);
            }
        }

        // 4. Bind GROUP BY clause
        let groupBy = null;
        if (groupByClause) {
            groupBy = groupByClause.groupByExpressions.map(expr => this.bindExpression(expr, context));
        }

        // 5. Bind HAVING clause
        let having = null;
        if (havingClause) {
            having = this.bindExpression(havingClause.expression, context);
            if (having.dataType !== 'BOOLEAN' && having.dataType !== 'NULL') {
                throw new ValidationError(`HAVING clause must evaluate to BOOLEAN, got ${having.dataType}`);
            }
        }

        // 6. Bind SELECT list
        const selectList = selectExprs.map(se => {
            const boundEx = this.bindExpression(se.expression, context);
            return {
                boundExpression: boundEx,
                alias: se.alias ? se.alias.value : null
            };
        });

        // 7. Bind ORDER BY
        let orderBy = null;
        if (orderByClause) {
            orderBy = orderByClause.orderByExpressions.map(order => ({
                expression: this.bindExpression(order.expression, context),
                direction: order.order
            }));
        }

        // 8. Bind LIMIT/OFFSET
        let limit = null;
        let offset = null;
        if (limitClause) {
            limit = limitClause.limit ? this.bindExpression(limitClause.limit, context) : null;
            offset = limitClause.offset ? this.bindExpression(limitClause.offset, context) : null;
        }

        return {
            type: 'BoundSelect',
            from,
            where,
            groupBy,
            having,
            selectList,
            orderBy,
            limit,
            offset,
            isDistinct: node.distinct || false // distinct not yet in 600 lines of parser, possibly missing
        };
    }

    /**
     * Bind an INSERT statement.
     */
    bindInsert(node) {
        if (!this.catalog.hasTable(node.tableName)) {
            throw new ValidationError(`Table ${node.tableName} doesn't exist`);
        }
        const table = this.catalog.getTable(node.tableName);

        // Bind values
        const values = node.expressions
            .filter(exp => exp.type === 'ROW_DEFINITION')
            .map(row => row.expressions.map(expr => this.bindExpression(expr, new BindingContext())));

        // Validate value count and types against schema
        for (const row of values) {
            if (row.length > table.columns.length) {
                throw new ValidationError(`Number of values is bigger than the number of columns in the table ${node.tableName}`);
            }
            // Detailed type checking is complex due to type coercion (e.g. string -> date),
            // keeping it basic here and letting execution engine handle coercion for now.
        }

        return {
            type: 'BoundInsert',
            table: node.tableName,
            values
        };
    }

    bindUpdate(node) {
        const tableName = node.table.tableName;
        if (!this.catalog.hasTable(tableName)) {
            throw new ValidationError(`Table ${tableName} doesn't exist`);
        }
        const table = this.catalog.getTable(tableName);
        const context = new BindingContext();
        context.registerTable(node.table.alias || tableName, table);

        if (node.from) {
            this.bindFrom(node.from, context);
        }

        const updates = node.updates.map(update => ({
            column: update.column,
            value: this.bindExpression(update.value, context)
        }));

        const where = node.where ? this.bindExpression(node.where.expression, context) : null;

        return {
            type: 'BoundUpdate',
            table: tableName,
            alias: node.table.alias,
            updates,
            where
        };
    }

    bindDelete(node) {
        const tableName = node.table.tableName;

        if (!this.catalog.hasTable(tableName)) {
            throw new ValidationError(`Table ${tableName} doesn't exist`);
        }

        const context = new BindingContext();
        const tableDescriptor = this.catalog.getTable(tableName);
        context.registerTable(node.table.alias || tableName, tableDescriptor);

        // TODO: Handle USING clause if parsed

        const where = node.where ? this.bindExpression(node.where.expression, context) : null;

        return {
            type: 'BoundDelete',
            table: tableName,
            where
        };
    }


    /**
     * Bind a FROM clause.
     * Supports: Tables, Joins
     */
    bindFrom(node, context) {
        if (node.from.type === 'TABLE_REFERENCE') {
            const tableName = node.from.tableName;
            const alias = node.from.alias || tableName;

            if (!this.catalog.hasTable(tableName)) {
                throw new ValidationError(`Table ${tableName} doesn't exist`);
            }

            const table = this.catalog.getTable(tableName);
            context.registerTable(alias, table);

            return {
                type: 'BoundTable',
                table,
                alias
            };
        } else if (node.from.type === 'JOIN_CLAUSE') {
            const left = this.bindFrom({ from: node.from.left }, context);
            const right = this.bindFrom({ from: node.from.right }, context);

            let condition = null;
            if (node.from.condition) {
                if (node.from.condition.type === 'ON_CONDITION') {
                    condition = this.bindExpression(node.from.condition.expression, context);
                    if (condition.dataType !== 'BOOLEAN' && condition.dataType !== 'NULL') {
                        throw new ValidationError(`JOIN condition must evaluate to BOOLEAN, got ${condition.dataType}`);
                    }
                }
                // TODO: Bind USING/NATURAL
            }

            return {
                type: 'BoundJoin',
                joinType: node.from.joinType,
                left,
                right,
                condition
            };
        }

        throw new Error(`Unsupported FROM type: ${node.from.type}`);
    }

    /**
     * Bind an expression.
     * @returns {Object} { type: "Bound...", dataType: "INTEGER"|"BOOLEAN"|..., value: ..., ... }
     */
    bindExpression(expr, context) {
        if (!expr) return null;

        if (expr.type === 'ASTERISK' || (expr.type === 'SELECT_EXPRESSION' && expr.expression.type === 'ASTERISK')) {
            // Check context? Expansion happens at execution, but we can check if FROM exists
            // For now, allow it
            return { type: 'BoundStar', dataType: 'NULL' };
        }

        if (expr.type === 'SELECT_EXPRESSION') {
            return this.bindExpression(expr.expression, context);
        }

        if (expr.type === 'LITERAL') {
            const val = expr.value;
            let type = expr.dataType;
            if (typeof val === 'bigint') type = 'BIGINT';
            else if (type === 'NUMBER') type = 'INTEGER';

            return {
                type: 'BoundLiteral',
                dataType: type,
                value: val
            };
        }

        if (expr.type === 'TYPED_LITERAL') {
            return {
                type: 'BoundLiteral',
                dataType: expr.dataType,
                value: expr.value // Value is strictly validated at runtime/execution for now
            };
        }

        if (expr.type === 'IDENTIFIER') {
            // Unqualified Column reference
            const result = context.resolveColumn(expr.value);
            return {
                type: 'BoundColumnRef',
                dataType: result.column.dataType,
                table: result.table.name,
                column: result.column.name
            };
        }

        if (expr.type === 'SCOPED_IDENTIFIER') {
            // Qualified Column reference (table.column)
            const result = context.resolveColumn(expr.attribute, expr.table);
            return {
                type: 'BoundColumnRef',
                dataType: result.column.dataType,
                table: result.table.name,
                column: result.column.name
            };
        }

        if (expr.type === 'UNARY_EXPRESSION') {
            const right = this.bindExpression(expr.right, context);

            if (expr.operator === '-') {
                if (!isNumericType(right.dataType) && right.dataType !== 'NULL') {
                    throw new ValidationError(`Invalid operand type for unary minus: ${right.dataType}`);
                }
                return {
                    type: 'BoundUnaryExpression',
                    dataType: right.dataType, // Type doesn't change for negation
                    operator: expr.operator,
                    right
                };
            }

            if (expr.operator === 'NOT') {
                if (right.dataType !== 'BOOLEAN' && right.dataType !== 'NULL') {
                    throw new ValidationError(`Invalid operand type for NOT: ${right.dataType}`);
                }
                return {
                    type: 'BoundUnaryExpression',
                    dataType: 'BOOLEAN',
                    operator: 'NOT',
                    right
                };
            }
        }

        if (expr.type === 'BINARY_EXPRESSION') {
            const left = this.bindExpression(expr.left, context);
            const right = this.bindExpression(expr.right, context);

            if (['+', '-', '*', '/', 'MOD'].includes(expr.operator)) {
                if ((!isNumericType(left.dataType) && left.dataType !== 'NULL') ||
                    (!isNumericType(right.dataType) && right.dataType !== 'NULL')) {
                    throw new ValidationError(`Invalid operand types for ${expr.operator}: ${left.dataType}, ${right.dataType}`);
                }
                // Type inference rules (widening)
                // If either is Decimal/Numeric, result is Numeric. If Float, result is Float.
                let resultType = 'INTEGER';
                if (left.dataType === 'NUMERIC' || right.dataType === 'NUMERIC' ||
                    left.dataType === 'DECIMAL' || right.dataType === 'DECIMAL') {
                    resultType = 'NUMERIC';
                } else if (left.dataType === 'DOUBLE PRECISION' || right.dataType === 'DOUBLE PRECISION' ||
                    left.dataType === 'REAL' || right.dataType === 'REAL') {
                    resultType = 'DOUBLE PRECISION';
                } else if (left.dataType === 'BIGINT' || right.dataType === 'BIGINT') {
                    resultType = 'BIGINT';
                }

                return {
                    type: 'BoundBinaryExpression',
                    dataType: resultType,
                    operator: expr.operator,
                    left,
                    right
                };
            }

            if (['=', '!=', '<', '>', '<=', '>='].includes(expr.operator)) {
                // Compatibility check
                // TODO: Strict type checking?

                return {
                    type: 'BoundBinaryExpression',
                    dataType: 'BOOLEAN',
                    operator: expr.operator,
                    left,
                    right
                };
            }

            if (['AND', 'OR'].includes(expr.operator)) {
                if ((left.dataType !== 'BOOLEAN' && left.dataType !== 'NULL') ||
                    (right.dataType !== 'BOOLEAN' && right.dataType !== 'NULL')) {
                    throw new ValidationError(`Invalid operand types for ${expr.operator}: ${left.dataType}, ${right.dataType}`);
                }
                return {
                    type: 'BoundBinaryExpression',
                    dataType: 'BOOLEAN',
                    operator: expr.operator,
                    left,
                    right
                };
            }
        }

        if (expr.type === 'FUNCTION_CALL') {
            const args = expr.arguments.map(arg => {
                // Handle special ASTERISK case for COUNT(*)
                if (arg.type === 'ASTERISK') return { type: 'BoundStar', dataType: 'NULL' };
                return this.bindExpression(arg, context);
            });

            const funcName = expr.functionName;

            if (['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(funcName)) {
                // Aggregates
                let returnType = 'INTEGER'; // Default for COUNT
                if (funcName === 'SUM' || funcName === 'AVG') returnType = 'NUMERIC';
                if (funcName === 'MIN' || funcName === 'MAX') returnType = args[0].dataType;

                return {
                    type: 'BoundAggregate',
                    dataType: returnType,
                    functionName: funcName,
                    arguments: args
                };
            }

            // Scalar functions
            if (funcName === 'ABS') return { type: 'BoundFunction', dataType: args[0].dataType, functionName: funcName, arguments: args };
            if (funcName === 'MOD') return { type: 'BoundFunction', dataType: 'INTEGER', functionName: funcName, arguments: args };

            throw new ValidationError(`Unknown function: ${funcName}`);
        }

        // Pass through unknown types (fail-safe for now)
        return expr;
        // throw new Error(`Unsupported expression type: ${expr.type}`);
    }
}
