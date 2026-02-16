import ValidationError from '../errors/ValidationError.js';
import { BindingContext } from './BindingContext.js';

/**
 * The Binder performs semantic analysis on the AST.
 * It resolves table and column names, validates types, and produces a bound logical plan.
 */
export class Binder {
    constructor(catalog) {
        this.catalog = catalog;
    }

    bind(ast) {
        if (!ast) throw new Error("AST is null or undefined");

        switch (ast.type) {
            case 'SELECT_STATEMENT':
                return this.bindSelect(ast);
            case 'INSERT_INTO_EXPRESSION':
                return this.bindInsert(ast);
            case 'UPDATE_STATEMENT':
                return this.bindUpdate(ast);
            case 'DELETE_STATEMENT':
                return this.bindDelete(ast);
            default:
                // For now, pass through other statements (DDL, Transaction, etc.)
                // In a full system, everything would be bound.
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

        // 1. Bind FROM clause (populates context)
        const from = node.from ? this.bindFrom(node.from, context) : null;

        // 2. Bind WHERE clause
        const where = node.where ? this.bindExpression(node.where.expression, context) : null;
        if (where) {
            if (where.dataType !== 'BOOLEAN' && where.dataType !== 'NULL') {
                throw new ValidationError(`WHERE clause must evaluate to BOOLEAN, got ${where.dataType}`);
            }
        }

        // 3. Bind GROUP BY clause
        let groupBy = null;
        if (node.groupBy) {
            groupBy = node.groupBy.groupByExpressions.map(expr => this.bindExpression(expr, context));
        }

        // 4. Bind HAVING clause
        let having = null;
        if (node.having) {
            having = this.bindExpression(node.having.expression, context);
            if (having.dataType !== 'BOOLEAN' && having.dataType !== 'NULL') {
                throw new ValidationError(`HAVING clause must evaluate to BOOLEAN, got ${having.dataType}`);
            }
        }

        // 5. Bind SELECT list
        const selectList = (node.columns || []).map(se => {
            const boundEx = this.bindExpression(se.expression, context);
            return {
                boundExpression: boundEx,
                alias: se.alias ? se.alias.value : null
            };
        });

        // 6. Bind ORDER BY
        let orderBy = null;
        if (node.orderBy) {
            orderBy = node.orderBy.orderByExpressions.map(order => ({
                expression: this.bindExpression(order.expression, context),
                direction: order.order
            }));
        }

        // 7. Bind LIMIT/OFFSET
        let limit = null;
        let offset = null;
        if (node.limit) limit = this.bindExpression(node.limit, context);
        if (node.offset) offset = this.bindExpression(node.offset, context);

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
            isDistinct: node.distinct || false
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

        // Basic validation: Check column count (assuming generic INSERT without column list for now)
        // TODO: Handle INSERT INTO table (col1, col2) ...
        const expectedCols = table.columns.length;
        values.forEach(row => {
            if (row.length > expectedCols) {
                throw new ValidationError(`INSERT has ${row.length} expressions, target table has ${expectedCols} columns`);
            }

            // Pad with NULLs for missing columns (legacy behavior)
            while (row.length < expectedCols) {
                row.push({
                    type: 'BoundLiteral',
                    dataType: 'NULL',
                    value: null
                });
            }
        });

        // Type checking would happen here or during execution.
        // For now, we just bind the expressions.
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

        const context = new BindingContext();
        const tableDescriptor = this.catalog.getTable(tableName);
        context.registerTable(node.table.alias || tableName, tableDescriptor);

        // Bind SET clause
        const updates = node.updates.map(update => {
            const colName = update.column;
            // Validate column exists
            try {
                context.resolveColumn(colName, node.table.alias || tableName);
            } catch {
                throw new ValidationError(`Column ${colName} does not exist in ${tableName}`);
            }

            return {
                column: colName,
                value: this.bindExpression(update.value, context)
            };
        });

        const where = node.where ? this.bindExpression(node.where.expression, context) : null;

        return {
            type: 'BoundUpdate',
            table: tableName,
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

    bindFrom(node, context) {
        if (node.type === 'FROM_CLAUSE') {
            return this.bindFrom(node.from, context);
        }

        if (node.type === 'TABLE_REFERENCE') {
            const tableName = node.tableName;
            const alias = node.alias || tableName;

            if (!this.catalog.hasTable(tableName)) {
                throw new ValidationError(`Table '${tableName}' does not exist`);
            }

            const table = this.catalog.getTable(tableName);
            context.registerTable(alias, table);

            return {
                type: 'BoundTable',
                table: tableName,
                alias,
                columns: table.columns
            };
        }

        if (node.type === 'JOIN_CLAUSE') {
            const left = this.bindFrom(node.left, context);
            const right = this.bindFrom(node.right, context);

            let condition = null;
            if (node.condition) {
                if (node.condition.type === 'ON_CONDITION') {
                    condition = this.bindExpression(node.condition.expression, context);
                    if (condition.dataType !== 'BOOLEAN' && condition.dataType !== 'NULL') {
                        throw new ValidationError(`JOIN ON condition must evaluate to BOOLEAN`);
                    }
                }
                // TODO: Handle USING and NATURAL
            }

            return {
                type: 'BoundJoin',
                joinType: node.joinType,
                left,
                right,
                condition
            };
        }

        throw new Error(`Unsupported FROM node type: ${node.type}`);
    }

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

        if (expr.type === 'IDENTIFIER') {
            const col = context.resolveColumn(expr.value);
            return {
                type: 'BoundColumnRef',
                column: col.name,
                table: col.tableAlias || col.tableName,
                dataType: col.type
            };
        }

        if (expr.type === 'SCOPED_IDENTIFIER') {
            const col = context.resolveColumn(expr.attribute, expr.table);
            return {
                type: 'BoundColumnRef',
                column: col.name,
                table: col.tableAlias || col.tableName,
                dataType: col.type
            };
        }

        if (expr.type === 'BINARY_EXPRESSION') {
            const left = this.bindExpression(expr.left, context);
            const right = this.bindExpression(expr.right, context);

            // Simple type inference (strict for now)
            // TODO: Use TypeUtils to determine result type based on operator
            let resultType = left.dataType;
            const booleanOps = [
                '=', '<>', '<', '>', '<=', '>=', // Standard SQL ops
                'EQUAL', 'NOT_EQUAL', 'LESS_THAN', 'MORE_THAN', 'LESS_THAN_OR_EQUAL', 'GREATER_THAN_OR_EQUAL' // Token types
            ];

            if (booleanOps.includes(expr.operator)) {
                resultType = 'BOOLEAN';
            }

            return {
                type: 'BoundBinaryExpression',
                operator: expr.operator,
                left,
                right,
                dataType: resultType
            };
        }

        if (expr.type === 'FUNCTION_CALL') {
            const args = expr.arguments.map(arg => this.bindExpression(arg, context));
            // TODO: Validate function existence and argument types against catalog/system functions
            return {
                type: 'BoundFunction',
                name: expr.functionName,
                args,
                dataType: 'ANY' // generic for now
            };
        }

        if (expr.type === 'TYPED_LITERAL') {
            return {
                type: 'BoundLiteral',
                dataType: expr.dataType, // e.g. DATE, TIMESTAMP
                value: expr.value
            };
        }

        return expr; // Fallback for unknown types (validation only)
    }
}
