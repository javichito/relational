import ValidationError from '../../execution-engine/errors/ValidationError.js';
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
            if (this.hasAggregates(where)) {
                throw new ValidationError("Aggregate functions are not allowed in WHERE clause");
            }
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

        const columns = [];
        (node.columns || []).forEach(se => {
            if (se.expression.type === 'ASTERISK') {
                const allCols = context.getAllColumns();
                allCols.forEach(col => {
                    columns.push({
                        boundExpression: {
                            type: 'BoundColumn',
                            column: col.column,
                            table: col.table,
                            dataType: col.dataType
                        },
                        alias: null // Implicitly the column name, handled by executor/output
                    });
                });
            } else if (se.expression.type === 'QUALIFIED_ASTERISK') {
                const targetTable = se.expression.table;
                const targetCols = context.getAllColumns(targetTable);
                targetCols.forEach(col => {
                    columns.push({
                        boundExpression: {
                            type: 'BoundColumn',
                            column: col.column,
                            table: col.table,
                            dataType: col.dataType
                        },
                        alias: null
                    });
                });
            } else {
                const boundEx = this.bindExpression(se.expression, context);
                columns.push({
                    boundExpression: boundEx,
                    alias: se.alias ? se.alias.value : null
                });
            }
        });

        // Collect aliases for ORDER BY
        const aliases = new Map();
        columns.forEach(item => {
            if (item.alias) {
                aliases.set(item.alias.toLowerCase(), item.boundExpression);
            }
        });

        // 6. Bind ORDER BY
        let orderBy = null;
        if (node.orderBy) {
            orderBy = node.orderBy.orderByExpressions.map(order => ({
                expression: this.bindExpression(order.expression, context, aliases),
                direction: order.order
            }));
        }

        // 7. Bind LIMIT/OFFSET
        let limit = null;
        let offset = null;
        if (node.limit) {
            limit = this.bindExpression(node.limit, context);
            if (limit.dataType !== 'INTEGER' && limit.dataType !== 'BIGINT' && limit.dataType !== 'NULL') {
                throw new ValidationError(`LIMIT must be an integer, got ${limit.dataType}`);
            }
        }
        if (node.offset) {
            offset = this.bindExpression(node.offset, context);
            if (offset.dataType !== 'INTEGER' && offset.dataType !== 'BIGINT' && offset.dataType !== 'NULL') {
                throw new ValidationError(`OFFSET must be an integer, got ${offset.dataType}`);
            }
        }

        const selectHasAggregates = columns.some(item => this.hasAggregates(item.boundExpression));
        this.validateGroupBy(columns, groupBy, having);

        return {
            type: 'BoundSelect',
            columns,
            from,
            where,
            groupBy,
            having,
            orderBy,
            limit,
            offset,
            hasAggregates: selectHasAggregates
        };
    }

    hasAggregates(expr) {
        if (!expr) return false;
        if (expr.type === 'BoundFunction' && expr.isAggregate) return true;
        if (expr.type === 'BoundFunction' && expr.args) return expr.args.some(arg => this.hasAggregates(arg));
        if (expr.children) return expr.children.some(c => this.hasAggregates(c));
        if (expr.left) return this.hasAggregates(expr.left);
        if (expr.right) return this.hasAggregates(expr.right);
        if (expr.expression) return this.hasAggregates(expr.expression);
        return false;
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

        const expectedCols = table.columns.length;
        // Type checking and padding
        values.forEach(row => {
            if (row.length > expectedCols) {
                throw new ValidationError(`INSERT has ${row.length} expressions, target table has ${expectedCols} columns`);
            }

            // Pad with NULLs for missing columns
            while (row.length < expectedCols) {
                row.push({
                    type: 'BoundLiteral',
                    dataType: 'NULL',
                    value: null
                });
            }

            // Validate compatibility
            row.forEach((boundExpr, i) => {
                const targetCol = table.columns[i];
                // Simple strict check for now. In a full system, we'd check for implicit casts.
                if (boundExpr.dataType !== 'NULL' && targetCol.dataType !== 'ANY' && boundExpr.dataType !== targetCol.dataType) {
                    // Allow some standard promotions
                    if (!this.isCompatible(targetCol.dataType, boundExpr.dataType)) {
                        throw new ValidationError(`Column '${targetCol.name}' is of type ${targetCol.dataType} but expression is of type ${boundExpr.dataType}`);
                    }
                }
            });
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

        // Bind FROM clause if present
        let from = null;
        if (node.from) {
            from = this.bindFrom(node.from, context);
        }

        // Bind SET clause
        const updates = node.updates.map(update => {
            const colName = update.column;
            // Validate column exists
            try {
                context.resolveColumn(colName, node.table.alias || tableName);
            } catch {
                throw new ValidationError(`Column ${colName} does not exist in ${tableName}`);
            }

            const boundValue = this.bindExpression(update.value, context);
            const columnDesc = context.resolveColumn(colName, node.table.alias || tableName).column;

            // Type validation
            if (boundValue.dataType !== 'NULL' && boundValue.dataType !== 'UNKNOWN' && columnDesc.dataType !== 'ANY' && boundValue.dataType !== columnDesc.dataType) {
                if (!this.isCompatible(columnDesc.dataType, boundValue.dataType)) {
                    throw new ValidationError(`Cannot assign type ${boundValue.dataType} to column ${colName} of type ${columnDesc.dataType}`);
                }
            }

            return {
                column: colName,
                value: boundValue
            };
        });

        const where = node.where ? this.bindExpression(node.where.expression, context) : null;
        const returning = node.returning ? this.bindReturning(node.returning, context) : null;

        return {
            type: 'BoundUpdate',
            table: tableName,
            from,
            updates,
            where,
            returning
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

        // Handle USING clause if parsed
        let using = null;
        if (node.using) {
            using = this.bindFrom(node.using, context);
        }

        const where = node.where ? this.bindExpression(node.where.expression, context) : null;
        const returning = node.returning ? this.bindReturning(node.returning, context) : null;

        return {
            type: 'BoundDelete',
            table: tableName,
            using,
            where,
            returning
        };
    }

    bindReturning(returningNode, context) {
        return returningNode.map(item => {
            const boundEx = this.bindExpression(item.expression, context);
            return {
                boundExpression: boundEx,
                alias: item.alias ? item.alias.value : null
            };
        });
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
                columns: table.columns,
                tableDescriptor: table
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
                } else if (node.condition.type === 'USING_CONDITION') {
                    // Validate columns exist in both sides
                    const columns = node.condition.columns;
                    columns.forEach(colName => {
                        const leftCol = left.columns.find(c => c.name.toLowerCase() === colName.toLowerCase());
                        const rightCol = right.columns.find(c => c.name.toLowerCase() === colName.toLowerCase());
                        if (!leftCol) throw new ValidationError(`Column ${colName} not found in left table of join`);
                        if (!rightCol) throw new ValidationError(`Column ${colName} not found in right table of join`);
                    });
                    condition = {
                        type: 'BoundJoinCondition',
                        conditionType: 'USING',
                        columns: columns
                    };
                } else if (node.condition.type === 'NATURAL_CONDITION') {
                    // Find common columns
                    const commonColumns = left.columns
                        .filter(lc => right.columns.some(rc => rc.name.toLowerCase() === lc.name.toLowerCase()))
                        .map(c => c.name);
                    condition = {
                        type: 'BoundJoinCondition',
                        conditionType: 'NATURAL',
                        columns: commonColumns
                    };
                }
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

    bindExpression(expr, context, aliases = null) {
        if (!expr) return null;

        if (expr.type === 'ASTERISK' || (expr.type === 'SELECT_EXPRESSION' && expr.expression.type === 'ASTERISK')) {
            // Check context? Expansion happens at execution, but we can check if FROM exists
            // For now, allow it
            return { type: 'BoundStar', dataType: 'NULL' };
        }

        if (expr.type === 'SELECT_EXPRESSION') {
            return this.bindExpression(expr.expression, context, aliases);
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
            // Check aliases first (e.g. for ORDER BY)
            if (aliases && aliases.has(expr.value.toLowerCase())) {
                return aliases.get(expr.value.toLowerCase());
            }

            const { table, column, alias } = context.resolveColumn(expr.value);
            return {
                type: 'BoundColumn',
                column: column.name,
                table: alias || table.name,
                dataType: column.dataType
            };
        }

        if (expr.type === 'SCOPED_IDENTIFIER') {
            const { table, column, alias } = context.resolveColumn(expr.attribute, expr.table);
            return {
                type: 'BoundColumn',
                column: column.name,
                table: alias || table.name,
                dataType: column.dataType
            };
        }

        if (expr.type === 'BINARY_EXPRESSION') {
            const left = this.bindExpression(expr.left, context, aliases);
            const right = this.bindExpression(expr.right, context, aliases);

            const booleanOps = [
                '=', '<>', '<', '>', '<=', '>=',
                'EQUAL', 'NOT_EQUAL', 'LESS_THAN', 'MORE_THAN', 'LESS_THAN_OR_EQUAL', 'GREATER_THAN_OR_EQUAL'
            ];

            const numericOps = ['+', '-', '*', '/', 'PLUS', 'MINUS', 'MULTIPLY', 'DIVIDE'];
            const logicalOps = ['AND', 'OR'];

            // Validation Helper
            const isNumeric = (type) => ['INTEGER', 'BIGINT', 'REAL', 'DOUBLE PRECISION', 'NUMERIC', 'SMALLINT', 'DECIMAL', 'INT'].includes(type);
            const isBoolean = (type) => type === 'BOOLEAN';
            const isText = (type) => ['VARCHAR', 'TEXT', 'CHAR', 'STRING', 'BPCHAR', 'CHARACTER', 'CHARACTER VARYING'].includes(type);
            const isTemporal = (type) => ['DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'INTERVAL'].includes(type);

            let dataType = 'UNKNOWN';

            if (logicalOps.includes(expr.operator)) {
                if ((!isBoolean(left.dataType) && left.dataType !== 'NULL' && left.dataType !== 'UNKNOWN') ||
                    (!isBoolean(right.dataType) && right.dataType !== 'NULL' && right.dataType !== 'UNKNOWN')) {
                    throw new ValidationError(`Invalid operand types for ${expr.operator}: ${left.dataType} and ${right.dataType}. Both must be BOOLEAN.`);
                }
                dataType = 'BOOLEAN';
            } else if (numericOps.includes(expr.operator)) {
                // Allow any combination of numeric types
                if (!isNumeric(left.dataType) || !isNumeric(right.dataType)) {
                    // Check for NULL/UNKNOWN
                    if ((left.dataType !== 'NULL' && left.dataType !== 'UNKNOWN') &&
                        (right.dataType !== 'NULL' && right.dataType !== 'UNKNOWN')) {
                        throw new ValidationError(`Invalid operand types for ${expr.operator}: ${left.dataType} and ${right.dataType}. Both must be numeric.`);
                    }
                }

                // Promotion logic
                if (left.dataType === 'DOUBLE PRECISION' || right.dataType === 'DOUBLE PRECISION') dataType = 'DOUBLE PRECISION';
                else if (left.dataType === 'REAL' || right.dataType === 'REAL') dataType = 'REAL';
                else if (left.dataType === 'NUMERIC' || right.dataType === 'NUMERIC' || left.dataType === 'DECIMAL' || right.dataType === 'DECIMAL') dataType = 'NUMERIC';
                else if (left.dataType === 'BIGINT' || right.dataType === 'BIGINT') dataType = 'BIGINT';
                else dataType = 'INTEGER';

            } else if (booleanOps.includes(expr.operator)) {
                // Comparison / Equality

                // Allow Unknown/Null to pass
                if (left.dataType === 'UNKNOWN' || right.dataType === 'UNKNOWN' || left.dataType === 'NULL' || right.dataType === 'NULL') {
                    dataType = 'BOOLEAN';
                } else if (isNumeric(left.dataType) && isNumeric(right.dataType)) {
                    dataType = 'BOOLEAN';
                } else if (isBoolean(left.dataType) && isBoolean(right.dataType)) {
                    dataType = 'BOOLEAN';
                } else if (isText(left.dataType) && isText(right.dataType)) {
                    dataType = 'BOOLEAN';
                } else if (isTemporal(left.dataType) && isTemporal(right.dataType)) {
                    if (left.dataType !== right.dataType) {
                        throw new ValidationError(`Cannot compare ${left.dataType} with ${right.dataType}`);
                    }
                    dataType = 'BOOLEAN';
                } else if (left.dataType === right.dataType) {
                    // Same type (e.g. custom types if any)
                    dataType = 'BOOLEAN';
                } else {
                    throw new ValidationError(`Invalid operand types for ${expr.operator}: ${left.dataType} and ${right.dataType}`);
                }
            }

            return {
                type: 'BoundBinaryExpression',
                operator: expr.operator,
                left,
                right,
                dataType
            };
        }

        if (expr.type === 'UNARY_EXPRESSION') {
            const right = this.bindExpression(expr.right, context, aliases);
            let dataType = right.dataType;

            if (expr.operator === 'NOT') {
                if (right.dataType !== 'BOOLEAN' && right.dataType !== 'NULL' && right.dataType !== 'UNKNOWN') {
                    throw new ValidationError(`Invalid operand type for NOT: ${right.dataType}. Must be BOOLEAN.`);
                }
                dataType = 'BOOLEAN';
            } else if (['-', '+', 'MINUS', 'PLUS'].includes(expr.operator)) {
                const isNumeric = (type) => ['INTEGER', 'BIGINT', 'REAL', 'DOUBLE PRECISION', 'NUMERIC'].includes(type);
                if (!isNumeric(right.dataType) && right.dataType !== 'NULL' && right.dataType !== 'UNKNOWN') {
                    throw new ValidationError(`Invalid operand type for unary ${expr.operator}: ${right.dataType}. Must be numeric.`);
                }
                // Keep same numeric type
            }

            return {
                type: 'BoundUnaryExpression',
                operator: expr.operator,
                right,
                dataType
            };
        }

        if (expr.type === 'FUNCTION_CALL') {
            const args = expr.arguments.map(arg => this.bindExpression(arg, context, aliases));

            const funcName = expr.functionName.toUpperCase();
            let dataType = 'ANY';

            if (funcName === 'COUNT') {
                dataType = 'INTEGER'; // or BIGINT
            } else if (funcName === 'AVG') {
                dataType = 'DOUBLE PRECISION';
            } else if (['SUM', 'MIN', 'MAX'].includes(funcName)) {
                if (args.length > 0) {
                    dataType = args[0].dataType;
                    // SUM of integers might be BigInt/Numeric in real DBs
                    if (funcName === 'SUM' && dataType === 'INTEGER') dataType = 'BIGINT';
                }
            } else if (funcName === 'MOD' || funcName === 'ABS') {
                if (args.length > 0) {
                    dataType = args[0].dataType;
                }
            }

            const isAgg = ['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(funcName);

            if (isAgg) {
                // Check for nested aggregates
                if (args.some(arg => this.hasAggregates(arg))) {
                    throw new ValidationError(`Aggregate function ${expr.functionName} cannot contain aggregate function calls`);
                }
            }

            return {
                type: 'BoundFunction',
                name: expr.functionName,
                args,
                dataType,
                isAggregate: isAgg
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


    validateGroupBy(columns, groupBy, having) {
        // If checking HAVING, add it to list
        const expressionsToCheck = columns.map(c => c.boundExpression);
        if (having) expressionsToCheck.push(having);

        const groupExpressions = groupBy || [];
        const hasAggs = expressionsToCheck.some(e => this.hasAggregates(e));

        if (!groupBy && !hasAggs) return; // Simple select, no validation needed

        expressionsToCheck.forEach(expr => {
            if (!this.isValidGroupByExpression(expr, groupExpressions)) {
                // Format error message nicely
                let name = 'Expression';
                if (expr.type === 'BoundColumn') name = `Column '${expr.column}'`;
                throw new ValidationError(`${name} must appear in the GROUP BY clause or be used in an aggregate function`);
            }
        });
    }

    isValidGroupByExpression(expr, groupExpressions) {
        // 1. Check if it matches a group expression
        if (groupExpressions.some(g => this.areBoundExpressionsEqual(expr, g))) return true;

        // 2. Check if aggregate (root level only check for recursion stop, but hasAggregates checks deep)
        // If the expression IS an aggregate, it's valid.
        if (expr.type === 'BoundFunction' && ['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(expr.name.toUpperCase())) return true;

        // 3. Literal
        if (expr.type === 'BoundLiteral') return true;

        // 4. Recursion for compound expressions (that are NOT aggregates themselves)
        if (expr.type === 'BoundBinaryExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions) && this.isValidGroupByExpression(expr.right, groupExpressions);
        }
        if (expr.type === 'BoundUnaryExpression') {
            return this.isValidGroupByExpression(expr.right, groupExpressions);
        }
        if (expr.type === 'BoundFunction') {
            // For non-aggregate functions (e.g. ABS(col)), args must be valid
            return expr.args.every(arg => this.isValidGroupByExpression(arg, groupExpressions));
        }

        // BoundColumn that didn't match step 1 is invalid
        return false;
    }

    areBoundExpressionsEqual(a, b) {
        if (a.type !== b.type) return false;

        if (a.type === 'BoundColumn') {
            return a.table === b.table && a.column === b.column;
        }
        if (a.type === 'BoundLiteral') {
            // Handle different number types loosely if needed, but safe to be strict for now
            return a.value === b.value;
        }
        if (a.type === 'BoundBinaryExpression') {
            return a.operator === b.operator &&
                this.areBoundExpressionsEqual(a.left, b.left) &&
                this.areBoundExpressionsEqual(a.right, b.right);
        }
        if (a.type === 'BoundUnaryExpression') {
            return a.operator === b.operator &&
                this.areBoundExpressionsEqual(a.right, b.right);
        }
        if (a.type === 'BoundFunction') {
            if (a.name !== b.name || a.args.length !== b.args.length) return false;
            return a.args.every((arg, i) => this.areBoundExpressionsEqual(arg, b.args[i]));
        }

        return false;
    }

    /**
     * Checks if two types are compatible for assignment.
     * @param {string} targetType
     * @param {string} sourceType
     * @returns {boolean}
     */
    isCompatible(targetType, sourceType) {
        if (!targetType || !sourceType) return true;
        if (targetType === sourceType) return true;
        if (targetType === 'ANY' || sourceType === 'NULL' || sourceType === 'UNKNOWN') return true;

        const numericTypes = ['INTEGER', 'SMALLINT', 'BIGINT', 'REAL', 'DOUBLE PRECISION', 'NUMERIC', 'DECIMAL', 'INT'];
        const stringTypes = ['VARCHAR', 'TEXT', 'STRING', 'BPCHAR', 'CHAR', 'CHARACTER', 'CHARACTER VARYING'];
        const temporalTypes = ['DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 'INTERVAL'];

        // Numeric vs Numeric
        if (numericTypes.includes(targetType) && numericTypes.includes(sourceType)) return true;

        // String vs String
        if (stringTypes.includes(targetType) && stringTypes.includes(sourceType)) return true;

        // String to Numeric (Implicit Cast)
        if (numericTypes.includes(targetType) && stringTypes.includes(sourceType)) return true;

        // String to Temporal (Implicit Cast)
        if (temporalTypes.includes(targetType) && stringTypes.includes(sourceType)) return true;

        return false;
    }
}
