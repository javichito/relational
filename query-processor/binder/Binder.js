
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { BindingContext } from './BindingContext.js';
import { ExpressionBinder } from './ExpressionBinder.js';
import * as TypeSystem from './TypeSystem.js';

/**
 * The Binder performs semantic analysis on the AST.
 * It resolves table and column names, validates types, and produces a bound logical plan.
 */
export class Binder {
    /**
     * Create a new Binder.
     * @param {import('../../catalog/Catalog.js').Catalog} catalog - The database catalog.
     * @param {string[]} [searchPath=['public']] - Schema search path for unqualified table resolution.
     */
    constructor(catalog, searchPath = ['public']) {
        this.catalog = catalog;
        this.searchPath = Array.isArray(searchPath) ? searchPath : ['public'];
        this.expressionBinder = new ExpressionBinder(this);
    }

    /**
     * Resolve a table by explicit schema name or by iterating the search path.
     * @param {string|null} schemaName - Explicit schema name, or null for search path resolution.
     * @param {string} tableName - Table name to resolve.
     * @returns {{ schema: string, table: import('../../catalog/TableDescriptor.js').TableDescriptor }}
     */
    resolveTable(schemaName, tableName) {
        if (schemaName) {
            const table = this.catalog.resolveTable(schemaName, tableName);
            if (!table) {
                throw new ValidationError(`Table ${schemaName}.${tableName} doesn't exist`);
            }
            return { schema: schemaName, table };
        }

        const effectiveSearchPath = this.searchPath.includes('pg_catalog')
            ? this.searchPath
            : [...this.searchPath, 'pg_catalog'];
        const resolved = this.catalog.resolveTableBySearchPath(tableName, effectiveSearchPath);
        if (!resolved) {
            throw new ValidationError(`Table ${tableName} doesn't exist`);
        }
        return resolved;
    }

    bind(ast) {
        if (!ast) return null;

        switch (ast.type) {
            case 'SELECT':
            case 'SELECT_STATEMENT':
                return this.bindSelect(ast);
            case 'INSERT':
            case 'INSERT_STATEMENT':
            case 'INSERT_INTO_EXPRESSION':
                return this.bindInsert(ast);
            case 'UPDATE':
            case 'UPDATE_STATEMENT':
                return this.bindUpdate(ast);
            case 'DELETE':
            case 'DELETE_STATEMENT':
                return this.bindDelete(ast);
            case 'EXPLAIN_STATEMENT':
                return {
                    type: 'EXPLAIN_STATEMENT',
                    analyze: ast.analyze,
                    statement: this.bind(ast.statement)
                };
            case 'SET_OPERATION':
                return this.bindSetOperation(ast);
            case 'CREATE_SCHEMA_STATEMENT':
            case 'DROP_SCHEMA_STATEMENT':
                if (ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
                    throw new ValidationError(`Cannot modify system schema ${ast.schemaName}`);
                }
                return ast;
            case 'CREATE_TABLE_EXPRESSION':
                if (ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
                    throw new ValidationError(`Cannot create table in system schema ${ast.schemaName}`);
                }
                return ast;
            case 'DROP_INDEX_STATEMENT':
                if (ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
                    throw new ValidationError(`Cannot drop index in system schema ${ast.schemaName}`);
                }
                return ast;
            case 'DROP_TABLE_EXPRESSION':
            case 'CREATE_INDEX_STATEMENT':
            case 'ANALYZE_STATEMENT': {
                const targetSchema = ast.schemaName || null;
                if (targetSchema === 'pg_catalog' || targetSchema === 'information_schema') {
                    throw new ValidationError(`Cannot modify virtual system table ${targetSchema}.${ast.tableName}`);
                }
                const effectivePath = this.searchPath.includes('pg_catalog')
                    ? this.searchPath
                    : [...this.searchPath, 'pg_catalog'];
                const resolved = targetSchema
                    ? { schema: targetSchema, table: this.catalog.resolveTable(targetSchema, ast.tableName) }
                    : this.catalog.resolveTableBySearchPath(ast.tableName, effectivePath);
                if (resolved?.table?.isVirtual) {
                    throw new ValidationError(`Cannot modify virtual system table ${resolved.schema}.${resolved.table.name}`);
                }
                return ast;
            }
            default:
                // For DDL or unsupported types, pass AST as-is
                return ast;
        }
    }

    /**
     * Bind a subquery SELECT within a parent scope.
     * Creates a child BindingContext so the subquery can see outer tables.
     * @param {Object} ast - Raw SELECT_STATEMENT AST.
     * @param {BindingContext} parentContext - The parent scope for column resolution.
     * @returns {Object} BoundSelect node.
     */
    bindSubquerySelect(ast, parentContext) {
        const context = new BindingContext(parentContext);

        const boundFrom = this.bindFrom(ast.from, context);

        const selectAliases = new Map();
        const boundSelectList = [];
        for (const col of ast.columns) {
            const expr = col.expression;
            if (expr.type === 'ASTERISK') {
                const expanded = context.getAllColumns();
                expanded.forEach(c => {
                    boundSelectList.push({
                        type: 'BoundSelectExpression',
                        expression: expr,
                        boundExpression: {
                            type: 'BoundColumn',
                            column: c.column,
                            table: c.table,
                            schema: c.schema,
                            dataType: c.dataType
                        },
                        alias: null
                    });
                });
            } else if (expr.type === 'QUALIFIED_ASTERISK') {
                const expanded = context.getAllColumns(expr.table, expr.schema || null);
                expanded.forEach(c => {
                    boundSelectList.push({
                        type: 'BoundSelectExpression',
                        expression: expr,
                        boundExpression: {
                            type: 'BoundColumn',
                            column: c.column,
                            table: c.table,
                            schema: c.schema,
                            dataType: c.dataType
                        },
                        alias: null
                    });
                });
            } else {
                const boundExpr = this.expressionBinder.bindExpression(expr, context);
                const result = {
                    type: 'BoundSelectExpression',
                    expression: expr,
                    boundExpression: boundExpr,
                    alias: col.alias ? col.alias.value : null
                };
                if (result.alias) {
                    selectAliases.set(result.alias.toLowerCase(), boundExpr);
                }
                boundSelectList.push(result);
            }
        }

        let boundWhere = null;
        if (ast.where) {
            const whereExpr = ast.where.type === 'WHERE_CLAUSE' ? ast.where.expression : ast.where;
            boundWhere = this.expressionBinder.bindExpression(whereExpr, context);
            if (!TypeSystem.isBoolean(boundWhere.dataType) && boundWhere.dataType !== 'NULL' && boundWhere.dataType !== 'UNKNOWN') {
                throw new ValidationError(`WHERE clause must be a boolean expression, but got ${boundWhere.dataType}`);
            }
            if (this.expressionBinder.hasAggregates(boundWhere)) {
                throw new ValidationError('Aggregate functions are not allowed in WHERE');
            }
        }

        let boundGroupBy = null;
        if (ast.groupBy) {
            boundGroupBy = ast.groupBy.groupByExpressions.map(expr =>
                this.expressionBinder.bindExpression(expr, context)
            );
        }

        let boundHaving = null;
        if (ast.having) {
            const havingExpr = ast.having.type === 'HAVING_CLAUSE' ? ast.having.expression : ast.having;
            boundHaving = this.expressionBinder.bindExpression(havingExpr, context);
            if (!TypeSystem.isBoolean(boundHaving.dataType) && boundHaving.dataType !== 'NULL' && boundHaving.dataType !== 'UNKNOWN') {
                throw new ValidationError(`HAVING clause must be a boolean expression, but got ${boundHaving.dataType}`);
            }
        }

        this.validateGroupBy(boundSelectList, boundGroupBy, boundHaving);

        let boundOrderBy = null;
        if (ast.orderBy) {
            const orderItems = ast.orderBy.type === 'ORDER_BY_CLAUSE' ? ast.orderBy.orderByExpressions : ast.orderBy;
            boundOrderBy = orderItems.map(item => ({
                expression: this.expressionBinder.bindExpression(item.expression, context, selectAliases),
                direction: item.direction || item.order || 'ASC'
            }));
        }

        let boundLimit = null;
        if (ast.limit) {
            boundLimit = this.expressionBinder.bindExpression(ast.limit, context);
            if (!TypeSystem.isNumeric(boundLimit.dataType) && boundLimit.dataType !== 'NULL') {
                throw new ValidationError(`LIMIT must be an integer, but got ${boundLimit.dataType}`);
            }
        }

        let boundOffset = null;
        if (ast.offset) {
            boundOffset = this.expressionBinder.bindExpression(ast.offset, context);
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
        const boundSelectList = [];
        for (const col of node.columns) {
            const expr = col.expression;
            if (expr.type === 'ASTERISK') {
                const expanded = context.getAllColumns();
                expanded.forEach(c => {
                    boundSelectList.push({
                        type: 'BoundSelectExpression',
                        expression: expr,
                        boundExpression: {
                            type: 'BoundColumn',
                            column: c.column,
                            table: c.table,
                            schema: c.schema,
                            dataType: c.dataType
                        },
                        alias: null
                    });
                });
            } else if (expr.type === 'QUALIFIED_ASTERISK') {
                const expanded = context.getAllColumns(expr.table, expr.schema || null);
                expanded.forEach(c => {
                    boundSelectList.push({
                        type: 'BoundSelectExpression',
                        expression: expr,
                        boundExpression: {
                            type: 'BoundColumn',
                            column: c.column,
                            table: c.table,
                            schema: c.schema,
                            dataType: c.dataType
                        },
                        alias: null
                    });
                });
            } else {
                const boundExpr = this.expressionBinder.bindExpression(expr, context);
                const result = {
                    type: 'BoundSelectExpression',
                    expression: expr,
                    boundExpression: boundExpr,
                    alias: col.alias ? col.alias.value : null
                };
                if (result.alias) {
                    selectAliases.set(result.alias.toLowerCase(), boundExpr);
                }
                boundSelectList.push(result);
            }
        }

        // 4. Bind WHERE
        let boundWhere = null;
        if (node.where) {
            const whereExpr = node.where.type === 'WHERE_CLAUSE' ? node.where.expression : node.where;
            boundWhere = this.expressionBinder.bindExpression(whereExpr, context);
            if (!TypeSystem.isBoolean(boundWhere.dataType) && boundWhere.dataType !== 'NULL' && boundWhere.dataType !== 'UNKNOWN') {
                throw new ValidationError(`WHERE clause must be a boolean expression, but got ${boundWhere.dataType}`);
            }
            if (this.expressionBinder.hasAggregates(boundWhere)) {
                throw new ValidationError('Aggregate functions are not allowed in WHERE');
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
            const havingExpr = node.having.type === 'HAVING_CLAUSE' ? node.having.expression : node.having;
            boundHaving = this.expressionBinder.bindExpression(havingExpr, context);
            if (!TypeSystem.isBoolean(boundHaving.dataType) && boundHaving.dataType !== 'NULL' && boundHaving.dataType !== 'UNKNOWN') {
                throw new ValidationError(`HAVING clause must be a boolean expression, but got ${boundHaving.dataType}`);
            }
        }

        // 7. Validate Group By vs Select list / Having
        this.validateGroupBy(boundSelectList, boundGroupBy, boundHaving);

        // 8. Bind ORDER BY (can reference aliases)
        let boundOrderBy = null;
        if (node.orderBy) {
            const orderItems = node.orderBy.type === 'ORDER_BY_CLAUSE' ? node.orderBy.orderByExpressions : node.orderBy;
            boundOrderBy = orderItems.map(item => ({
                expression: this.expressionBinder.bindExpression(item.expression, context, selectAliases),
                direction: item.direction || item.order || 'ASC'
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
        const { schema, table } = this.resolveTable(node.schemaName || null, node.tableName);
        if (table.isVirtual) {
            throw new ValidationError(`Cannot insert into virtual system table ${schema}.${table.name}`);
        }

        const hasExplicitColumns = !!node.columns;
        const rawRows = node.values || (node.expressions || []).filter(e => e.type === 'ROW_DEFINITION').map(e => e.expressions);
        const columns = node.columns || table.columns.map(c => c.name);

        const seen = new Set();
        const columnMap = columns.map(colName => {
            const normalizedName = colName.toLowerCase();
            if (seen.has(normalizedName)) {
                throw new ValidationError(`Column '${colName}' specified more than once`);
            }
            seen.add(normalizedName);
            const index = table.columns.findIndex(c => c.name.toLowerCase() === normalizedName);
            if (index === -1) throw new ValidationError(`Column ${colName} doesn't exist in table ${node.tableName}`);
            return { index, def: table.columns[index] };
        });

        const values = rawRows.map(row => {
            if (hasExplicitColumns && row.length !== columns.length) {
                throw new ValidationError(`Number of inserted values (${row.length}) does not match number of columns (${columns.length}) in table ${node.tableName}`);
            }
            if (row.length > table.columns.length) {
                throw new ValidationError(`Too many values (${row.length}) for table ${node.tableName} with ${table.columns.length} columns`);
            }

            const fullRow = Array.from({ length: table.columns.length }, () => ({ type: 'LITERAL', value: null, dataType: 'NULL' }));

            row.forEach((val, i) => {
                const targetColIndex = columnMap[i].index;
                const targetColDef = columnMap[i].def;
                const boundVal = this.expressionBinder.bindExpression(val, new BindingContext(this.catalog));

                if (!TypeSystem.isCompatible(targetColDef.dataType, boundVal.dataType)) {
                    throw new ValidationError(`Column ${targetColDef.name} expects ${targetColDef.dataType}, but got ${boundVal.dataType}`);
                }
                fullRow[targetColIndex] = boundVal;
            });

            return fullRow;
        });

        return {
            type: 'BoundInsert',
            schema,
            table: node.tableName,
            values
        };
    }

    bindUpdate(node) {
        const context = new BindingContext(this.catalog);
        const tableRef = typeof node.table === 'string' ? { tableName: node.table } : (node.table || {});
        const schemaName = node.schemaName || tableRef.schemaName || null;
        const name = node.tableName || tableRef.tableName;
        const alias = tableRef.alias || null;
        const { schema, table } = this.resolveTable(schemaName, name);
        if (table.isVirtual) {
            throw new ValidationError(`Cannot update virtual system table ${schema}.${table.name}`);
        }

        context.registerTable(alias || name, table, schema);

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

            return { column: column.name, value };
        });

        let boundWhere = null;
        if (node.where) {
            const whereExpr = node.where.type === 'WHERE_CLAUSE' ? node.where.expression : node.where;
            boundWhere = this.expressionBinder.bindExpression(whereExpr, context);
        }

        let boundReturning = null;
        if (node.returning) {
            boundReturning = node.returning.map(r => {
                const expr = r.type === 'SELECT_EXPRESSION' ? r.expression : r;
                const aliasValue = r.alias ? (typeof r.alias === 'string' ? r.alias : r.alias.value) : null;
                return {
                    boundExpression: this.expressionBinder.bindExpression(expr, context),
                    alias: aliasValue
                };
            });
        }

        return {
            type: 'BoundUpdate',
            schema,
            table: name,
            alias,
            tableDescriptor: table,
            updates,
            where: boundWhere,
            from: boundFrom,
            returning: boundReturning
        };
    }

    bindDelete(node) {
        const context = new BindingContext(this.catalog);
        const tableRef = typeof node.table === 'string' ? { tableName: node.table } : (node.table || {});
        const schemaName = node.schemaName || tableRef.schemaName || null;
        const name = node.tableName || tableRef.tableName;
        const alias = tableRef.alias || null;
        const { schema, table } = this.resolveTable(schemaName, name);
        if (table.isVirtual) {
            throw new ValidationError(`Cannot delete from virtual system table ${schema}.${table.name}`);
        }

        context.registerTable(alias || name, table, schema);

        let boundUsing = null;
        if (node.using) {
            boundUsing = this.bindFrom(node.using, context);
        }

        let boundWhere = null;
        if (node.where) {
            const whereExpr = node.where.type === 'WHERE_CLAUSE' ? node.where.expression : node.where;
            boundWhere = this.expressionBinder.bindExpression(whereExpr, context);
        }

        let boundReturning = null;
        if (node.returning) {
            boundReturning = node.returning.map(r => {
                const expr = r.type === 'SELECT_EXPRESSION' ? r.expression : r;
                const aliasValue = r.alias ? (typeof r.alias === 'string' ? r.alias : r.alias.value) : null;
                return {
                    boundExpression: this.expressionBinder.bindExpression(expr, context),
                    alias: aliasValue
                };
            });
        }

        return {
            type: 'BoundDelete',
            schema,
            table: name,
            alias,
            tableDescriptor: table,
            where: boundWhere,
            using: boundUsing,
            returning: boundReturning
        };
    }

    bindFrom(node, context) {
        if (!node) return null;

        if (node.type === 'FROM_CLAUSE') {
            return this.bindFrom(node.from, context);
        }

        if (node.type === 'TABLE_REFERENCE') {
            const { schema, table } = this.resolveTable(node.schemaName || null, node.tableName);
            context.registerTable(node.alias || node.tableName, table, schema);
            return {
                type: 'BoundTable',
                schema,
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
                    if (!TypeSystem.isBoolean(condition.dataType) && condition.dataType !== 'NULL' && condition.dataType !== 'UNKNOWN') {
                        throw new ValidationError(`JOIN condition must be a boolean expression, but got ${condition.dataType}`);
                    }
                } else {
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

    /**
     * Bind a SET_OPERATION node (UNION, INTERSECT, EXCEPT).
     * Validates that both sides produce the same number of columns with compatible types.
     * @param {Object} node - Raw SET_OPERATION AST node.
     * @returns {Object} BoundSetOperation node.
     */
    bindSetOperation(node) {
        const boundLeft = this.bind(node.left);
        const boundRight = this.bind(node.right);

        const leftColumns = this._getSetOperationColumns(boundLeft);
        const rightColumns = this._getSetOperationColumns(boundRight);

        if (leftColumns.length !== rightColumns.length) {
            throw new ValidationError(
                `Each ${node.operator} query must have the same number of columns`
            );
        }

        for (let i = 0; i < leftColumns.length; i++) {
            const leftType = leftColumns[i].dataType;
            const rightType = rightColumns[i].dataType;
            if (!TypeSystem.isCompatible(leftType, rightType)) {
                throw new ValidationError(
                    `${node.operator} types ${leftType} and ${rightType} cannot be matched`
                );
            }
        }

        return {
            type: 'BoundSetOperation',
            operator: node.operator,
            all: node.all,
            left: boundLeft,
            right: boundRight,
            selectList: leftColumns
        };
    }

    /**
     * Extracts the effective select list from a bound node for set operation validation.
     * @param {Object} boundNode - A BoundSelect or BoundSetOperation node.
     * @returns {Array} Array of objects with at least a dataType property.
     */
    _getSetOperationColumns(boundNode) {
        if (boundNode.type === 'BoundSelect') {
            return boundNode.selectList.map(s => ({
                dataType: s.boundExpression?.dataType || 'UNKNOWN',
                alias: s.alias,
                boundExpression: s.boundExpression
            }));
        }
        if (boundNode.type === 'BoundSetOperation') {
            return this._getSetOperationColumns(boundNode.left);
        }
        return [];
    }
}
