
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { BindingContext } from './BindingContext.js';
import { ExpressionBinder } from './ExpressionBinder.js';
import * as TypeSystem from './TypeSystem.js';

/**
 * The Binder performs semantic analysis on the AST.
 * It resolves table and column names, validates types, and produces a bound logical plan.
 */
export class Binder {
    constructor(catalog) {
        this.catalog = catalog;
        this.expressionBinder = new ExpressionBinder();
    }

    bind(ast) {
        if (!ast) return null;

        switch (ast.type) {
            case 'SELECT':
                return this.bindSelect(ast);
            case 'INSERT':
                return this.bindInsert(ast);
            case 'UPDATE':
                return this.bindUpdate(ast);
            case 'DELETE':
                return this.bindDelete(ast);
            default:
                // For DDL or unsupported types, pass AST as-is
                return ast;
        }
    }

    /**
     * Bind a SELECT statement.
     */
    bindSelect(node) {
        const context = new BindingContext(this.catalog);

        // 1. Bind FROM (populates context)
        const boundFrom = this.bindFrom(node.from, context);

        // 2. Map of aliases to bound expressions for ORDER BY/HAVING resolution
        const selectAliases = new Map();

        // 3. Bind SELECT list
        const boundSelectList = node.columns.map(col => {
            const boundExpr = this.expressionBinder.bindExpression(col.expression, context);

            const result = {
                type: 'BoundSelectExpression',
                expression: col.expression,
                boundExpression: boundExpr,
                alias: col.alias ? col.alias.value : null
            };

            if (result.alias) {
                selectAliases.set(result.alias.toLowerCase(), boundExpr);
            }
            return result;
        });

        // 4. Bind WHERE
        let boundWhere = null;
        if (node.where) {
            boundWhere = this.expressionBinder.bindExpression(node.where, context);
            if (!TypeSystem.isBoolean(boundWhere.dataType) && boundWhere.dataType !== 'NULL' && boundWhere.dataType !== 'UNKNOWN') {
                throw new ValidationError(`WHERE clause must be a boolean expression, but got ${boundWhere.dataType}`);
            }
        }

        // 5. Bind GROUP BY
        let boundGroupBy = null;
        if (node.groupBy) {
            boundGroupBy = node.groupBy.groupByExpressions.map(expr =>
                this.expressionBinder.bindExpression(expr, context)
            );
        }

        // 6. Bind HAVING
        let boundHaving = null;
        if (node.having) {
            boundHaving = this.expressionBinder.bindExpression(node.having, context);
            if (!TypeSystem.isBoolean(boundHaving.dataType) && boundHaving.dataType !== 'NULL' && boundHaving.dataType !== 'UNKNOWN') {
                throw new ValidationError(`HAVING clause must be a boolean expression, but got ${boundHaving.dataType}`);
            }
        }

        // 7. Validate Group By vs Select list / Having
        this.validateGroupBy(boundSelectList, boundGroupBy, boundHaving);

        // 8. Bind ORDER BY (can reference aliases)
        let boundOrderBy = null;
        if (node.orderBy) {
            boundOrderBy = node.orderBy.map(item => ({
                expression: this.expressionBinder.bindExpression(item.expression, context, selectAliases),
                direction: item.direction
            }));
        }

        // 9. Bind Limit / Offset
        let boundLimit = null;
        if (node.limit) {
            boundLimit = this.expressionBinder.bindExpression(node.limit, context);
            if (!TypeSystem.isNumeric(boundLimit.dataType) && boundLimit.dataType !== 'NULL') {
                throw new ValidationError(`LIMIT must be an integer, but got ${boundLimit.dataType}`);
            }
        }

        let boundOffset = null;
        if (node.offset) {
            boundOffset = this.expressionBinder.bindExpression(node.offset, context);
            if (!TypeSystem.isNumeric(boundOffset.dataType) && boundOffset.dataType !== 'NULL') {
                throw new ValidationError(`OFFSET must be an integer, but got ${boundOffset.dataType}`);
            }
        }

        return {
            type: 'BoundSelect',
            from: boundFrom,
            selectList: boundSelectList,
            where: boundWhere,
            groupBy: boundGroupBy,
            having: boundHaving,
            orderBy: boundOrderBy,
            limit: boundLimit,
            offset: boundOffset,
            hasAggregates: boundSelectList.some(s => this.expressionBinder.hasAggregates(s.boundExpression)) ||
                (boundHaving && this.expressionBinder.hasAggregates(boundHaving))
        };
    }

    bindInsert(node) {
        const table = this.catalog.getTable(node.tableName);
        if (!table) throw new ValidationError(`Table ${node.tableName} doesn't exist`);

        const values = node.values.map(row => {
            return row.map((val, i) => {
                const targetCol = table.columns[i];
                const boundVal = this.expressionBinder.bindExpression(val, new BindingContext(this.catalog));

                if (!TypeSystem.isCompatible(targetCol.dataType, boundVal.dataType)) {
                    throw new ValidationError(`Column ${targetCol.name} expects ${targetCol.dataType}, but got ${boundVal.dataType}`);
                }
                return boundVal;
            });
        });

        return {
            type: 'BoundInsert',
            table: node.tableName,
            values
        };
    }

    bindUpdate(node) {
        const context = new BindingContext(this.catalog);
        const table = this.catalog.getTable(node.tableName);
        if (!table) throw new ValidationError(`Table ${node.tableName} doesn't exist`);

        context.addTable(table);

        // Bind FROM/JOIN if exists (for UPDATE ... FROM)
        let boundFrom = null;
        if (node.from) {
            boundFrom = this.bindFrom(node.from, context);
        }

        const updates = node.updates.map(u => {
            const { column } = context.resolveColumn(typeof u.column === 'string' ? u.column : u.column.name);
            const value = this.expressionBinder.bindExpression(u.value, context);

            if (!TypeSystem.isCompatible(column.dataType, value.dataType)) {
                throw new ValidationError(`Column ${column.name} expects ${column.dataType}, but got ${value.dataType}`);
            }

            return { column, value };
        });

        let boundWhere = null;
        if (node.where) {
            boundWhere = this.expressionBinder.bindExpression(node.where, context);
        }

        return {
            type: 'BoundUpdate',
            table: node.tableName,
            updates,
            where: boundWhere,
            from: boundFrom
        };
    }

    bindDelete(node) {
        const context = new BindingContext(this.catalog);
        const table = this.catalog.getTable(node.tableName);
        if (!table) throw new ValidationError(`Table ${node.tableName} doesn't exist`);

        context.addTable(table);

        let boundUsing = null;
        if (node.using) {
            boundUsing = this.bindFrom(node.using, context);
        }

        let boundWhere = null;
        if (node.where) {
            boundWhere = this.expressionBinder.bindExpression(node.where, context);
        }

        return {
            type: 'BoundDelete',
            table: node.tableName,
            where: boundWhere,
            using: boundUsing
        };
    }

    bindFrom(node, context) {
        if (!node) return null;

        if (node.type === 'TABLE_REFERENCE') {
            const table = this.catalog.getTable(node.tableName);
            if (!table) throw new ValidationError(`Table ${node.tableName} doesn't exist`);
            context.addTable(table, node.alias);
            return {
                type: 'BoundTable',
                table: node.tableName,
                alias: node.alias,
                tableDescriptor: table
            };
        }

        if (node.type === 'JOIN_CLAUSE') {
            const left = this.bindFrom(node.left, context);
            const right = this.bindFrom(node.right, context);

            let condition = null;
            if (node.condition) {
                if (node.condition.type === 'ON_CONDITION') {
                    condition = this.expressionBinder.bindExpression(node.condition.expression, context);
                } else {
                    // TODO: handle USING/NATURAL
                    condition = node.condition;
                }
            }

            return {
                type: 'BoundJoin',
                left,
                right,
                joinType: node.joinType,
                condition
            };
        }

        return node;
    }

    validateGroupBy(columns, groupBy, having) {
        const expressionsToCheck = columns.map(c => c.boundExpression);
        if (having) expressionsToCheck.push(having);

        const groupExpressions = groupBy || [];
        const hasAggs = expressionsToCheck.some(e => this.expressionBinder.hasAggregates(e));

        if (!groupBy && !hasAggs) return;

        expressionsToCheck.forEach(expr => {
            if (!this.isValidGroupByExpression(expr, groupExpressions)) {
                let name = 'Expression';
                if (expr.type === 'BoundColumn') name = `Column '${expr.column}'`;
                throw new ValidationError(`${name} must appear in the GROUP BY clause or be used in an aggregate function`);
            }
        });
    }

    isValidGroupByExpression(expr, groupExpressions) {
        if (groupExpressions.some(g => this.expressionBinder.areBoundExpressionsEqual(expr, g))) return true;

        if (expr.type === 'BoundFunction' && expr.isAggregate) return true;
        if (expr.type === 'BoundLiteral') return true;

        if (expr.type === 'BoundBinaryExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions) &&
                this.isValidGroupByExpression(expr.right, groupExpressions);
        }
        if (expr.type === 'BoundUnaryExpression') {
            return this.isValidGroupByExpression(expr.right, groupExpressions);
        }
        if (expr.type === 'BoundFunction') {
            return expr.args.every(arg => this.isValidGroupByExpression(arg, groupExpressions));
        }

        return false;
    }
}
