import processFromClause from './processFromClause.js';
import evaluateExpression from './evaluateExpression.js';
import ValidationError from './errors/ValidationError.js';
import DivisionByZeroError from './errors/DivisionByZeroError.js';

const tables = new Map();

export {ValidationError, DivisionByZeroError };

export default (ast) => {
    if (ast.type === 'CREATE_TABLE_EXPRESSION') {
        if (tables.has(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} already exists`);
        }

        tables.set(
            ast.tableName,
            {
                columns: ast.expressions
                    .filter(exp => exp.type === 'COLUMN_DEFINITION'),
                values: []
            }
        );
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'DROP_TABLE_EXPRESSION') {
        if (tables.has(ast.tableName)) {
            tables.delete(ast.tableName);
        } else {
            if (!ast.expressions.find(e => e.type === 'IF_DEFINITION')) {
                throw new ValidationError(`Table ${ast.tableName} doesn\'t exist`);
            }
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'INSERT_INTO_EXPRESSION') {
        if (tables.has(ast.tableName)) {
            const table = tables.get(ast.tableName);
            const rows = ast.expressions
                .filter(exp => exp.type === 'ROW_DEFINITION')
                .map(exp => exp.expressions.map(columnExpression => evaluateExpression(tables, columnExpression, [], [], [])));

            rows.forEach(row => {
                if (row.length > table.columns.length) {
                    throw new ValidationError(`Number of values is bigger than the number of columns in the table ${ast.tableName}`);
                }

                for (let i = 0; i < row.length; i++) {
                    const columnType = table.columns[i].dataType;
                    const value = row[i];
                    let valueType;
                    if (typeof value === 'number') {
                        valueType = 'INTEGER';
                    } else if (typeof value === 'boolean') {
                        valueType = 'BOOLEAN';
                    } else if (typeof value === 'string') {
                        valueType = 'STRING';
                    } else if (value === null) {
                        valueType = 'NULL';
                    }

                    if (columnType === 'INTEGER' && (valueType !== 'INTEGER' && valueType !== 'NULL')) {
                        throw new ValidationError(`Cannot insert ${valueType} into INTEGER column ${table.columns[i].name}`);
                    }
                    if (columnType === 'BOOLEAN' && (valueType !== 'BOOLEAN' && valueType !== 'NULL')) {
                        throw new ValidationError(`Cannot insert ${valueType} into BOOLEAN column ${table.columns[i].name}`);
                    }
                    if (columnType === 'STRING' && (valueType !== 'STRING' && valueType !== 'NULL')) {
                        throw new ValidationError(`Cannot insert ${valueType} into STRING column ${table.columns[i].name}`);
                    }
                }
            });

            table.values.push(...rows);
        } else {
            throw new ValidationError(`Table ${ast.tableName} doesn\'t exist`);
        }

        return `{"status":"ok"}\0`;
    } else {
        const fromClause = ast.expressions.find(exp => exp.type === 'FROM_CLAUSE');

        if (fromClause) {
            const { columns, rows } = processFromClause(fromClause, tables);

            const selectExpressions = ast.expressions.filter(exp => exp.type === 'SELECT_EXPRESSION');

            // Validate SELECT expressions against table schema even if table is empty
            if (rows.length === 0) {
                const dummyRow = {};
                columns.forEach(c => {
                    const tableName = c.tableAlias || c.tableName;
                    if (!dummyRow[tableName]) dummyRow[tableName] = [];
                    dummyRow[tableName].push(null);
                });
                for (const selectExp of selectExpressions) {
                    evaluateExpression(tables, selectExp.expression, dummyRow, columns, selectExpressions, fromClause);
                }
            }
            const whereClause = ast.expressions.find(exp => exp.type === 'WHERE_CLAUSE');

            // Validate WHERE clause expression against table schema even if table is empty
            if (whereClause && rows.length === 0) {
                const dummyRow = {};
                columns.forEach(c => {
                    const tableName = c.tableAlias || c.tableName;
                    if (!dummyRow[tableName]) dummyRow[tableName] = [];
                    dummyRow[tableName].push(null);
                });
                const conditionResult = evaluateExpression(tables, whereClause.expression, dummyRow, columns, [], fromClause);

                if (typeof conditionResult !== 'boolean' && conditionResult !== null) {
                    throw new ValidationError(`WHERE clause must evaluate to a boolean, but got ${typeof conditionResult}`);
                }
            }

            let filteredRows = rows.filter(row => {
                if (!whereClause) return true;
                const conditionResult = evaluateExpression(tables, whereClause.expression, row, columns, [], fromClause);
                if (typeof conditionResult !== 'boolean' && conditionResult !== null) {
                    throw new ValidationError(`WHERE clause must evaluate to a boolean, but got ${typeof conditionResult}`);
                }
                return conditionResult;
            });

            const orderByClause = ast.expressions.find(exp => exp.type === 'ORDER_BY_CLAUSE');

            // Validate ORDER BY clause expression against table schema even if table is empty
            if (orderByClause && rows.length === 0) {
                const dummyRow = {};
                columns.forEach(c => {
                    const tableName = c.tableAlias || c.tableName;
                    if (!dummyRow[tableName]) dummyRow[tableName] = [];
                    dummyRow[tableName].push(null);
                });
                for (const orderByExp of orderByClause.orderByExpressions) {
                    evaluateExpression(tables, orderByExp.expression, dummyRow, columns, [], fromClause);
                }
            }

            if (orderByClause) {
                filteredRows.sort((rowA, rowB) => {
                    for (const orderByExp of orderByClause.orderByExpressions) {
                        const valueA = evaluateExpression(tables, orderByExp.expression, rowA, columns, selectExpressions, fromClause, true);
                        const valueB = evaluateExpression(tables, orderByExp.expression, rowB, columns, selectExpressions, fromClause, true);

                        let comparison = 0;
                        if (valueA === null && valueB !== null) {
                            comparison = 1;
                        } else if (valueA !== null && valueB === null) {
                            comparison = -1;
                        } else if (valueA < valueB) {
                            comparison = -1;
                        } else if (valueA > valueB) {
                            comparison = 1;
                        }

                        if (orderByExp.order === 'DESC') {
                            comparison *= -1;
                        }

                        if (comparison !== 0) {
                            return comparison;
                        }
                    }
                    return 0;
                });
            }

            const limitClause = ast.expressions.find(exp => exp.type === 'LIMIT_CLAUSE');

            if (limitClause) {
                if (limitClause.limit.type === 'IDENTIFIER' || limitClause.offset.type === 'IDENTIFIER') {
                    throw new ValidationError('Expected a number or null but got an IDENTIFIER');
                }

                if (limitClause.limit.type === 'LITERAL' && !['NUMBER', 'NULL'].includes(limitClause.limit.dataType)) {
                    throw new ValidationError(`Expected a number or null but got a ${limitClause.limit.dataType}`);
                }

                if (limitClause.offset.type === 'LITERAL' && !['NUMBER', 'NULL'].includes(limitClause.offset.dataType)) {
                    throw new ValidationError(`Expected a number or null but got a ${limitClause.offset.dataType}`);
                }

                if (filteredRows.length) {
                    const offset = evaluateExpression(tables, limitClause.offset, filteredRows[0], columns, selectExpressions, fromClause) ?? 0;
                    const limit = evaluateExpression(tables, limitClause.limit, filteredRows[0], columns, selectExpressions, fromClause);

                    filteredRows = filteredRows.slice(offset, limit !== null ? (offset + limit) : undefined);
                }
            }

            const evaluatedRows = filteredRows.map(row => {
                return selectExpressions
                    .map(exp => evaluateExpression(tables, exp.expression, row, columns, selectExpressions, fromClause));
            });

            const columnNamesToReturn = ast.expressions
                .filter(exp => exp.type === 'SELECT_EXPRESSION')
                .map(exp => {
                    if (exp.alias) {
                        return exp.alias.value;
                    } else if (exp.expression.type === 'SCOPED_IDENTIFIER') {
                        return exp.expression.attribute.toLowerCase();
                    } else if (exp.expression.type === 'IDENTIFIER') {
                        return exp.expression.value;
                    } else {
                        return ''; // For literals or other expressions without a clear name
                    }
                });
            const columnNamesStr = columnNamesToReturn
                .map(column => `"${column}"`)
                .join(', ');
            const result = evaluatedRows
                .map(row => {
                    if (!Array.isArray(row)) {
                        row = [row];
                    }
                    return '[' + row.map(value => value ?? 'null').join(', ') + ']'
                })
                .join(', ');

            return `{"status":"ok","rows":[${result}],"column_names":[${columnNamesStr}]}\0`;
        } else {
            const values = ast.expressions.map(selectExpression => evaluateExpression(tables, selectExpression.expression));
            const columnNames = ast.expressions
                .filter(exp => exp.alias)
                .map(exp => `"${exp.alias.value}"`);
            const columnNamesStr = columnNames.join(', ');
            const result = values.map(value => value === null ? 'null' : value).join(', ');

            return `{"status":"ok","rows":[[${result}]],"column_names":[${columnNamesStr}]}\0`;
        }
    }
}
