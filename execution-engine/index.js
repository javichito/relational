import processFromClause from './processFromClause.js';
import evaluateExpression from './evaluateExpression.js';
import processGroupBy from './processGroupBy.js';
import isValidGroupByReference from './validateGroupBy.js';
import ValidationError from './errors/ValidationError.js';
import DivisionByZeroError from './errors/DivisionByZeroError.js';

const tables = new Map();

const hasAggregates = (node) => {
    if (!node) return false;
    if (Array.isArray(node)) return node.some(hasAggregates);
    if (node.type === 'FUNCTION_CALL' && ['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(node.functionName)) {
        return true;
    }
    if (node.expression) return hasAggregates(node.expression);
    if (node.expressions) return hasAggregates(node.expressions);
    if (node.expressions) return hasAggregates(node.expressions); // handles nested lists if any
    if (node.left) if (hasAggregates(node.left)) return true;
    if (node.right) if (hasAggregates(node.right)) return true;
    if (node.arguments) return hasAggregates(node.arguments);
    return false;
};

export { ValidationError, DivisionByZeroError };

import path from 'path';
import { fileURLToPath } from 'url';
import WalManager from '../storage/WalManager.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const absoluteDataPath = path.join(__dirname, '..', 'data');
const wal = new WalManager(absoluteDataPath);

// Replay WAL on startup
await wal.replay((entry) => {
    try {
        if (entry.type === 'CREATE_TABLE') {
            tables.set(
                entry.tableName,
                {
                    columns: entry.columns,
                    values: []
                }
            );
        } else if (entry.type === 'DROP_TABLE') {
            tables.delete(entry.tableName);
        } else if (entry.type === 'INSERT') {
            const table = tables.get(entry.tableName);
            if (table) {
                table.values.push(...entry.rows);
            }
        }
    } catch (e) {
        console.error('Error replaying WAL entry:', e);
    }
});

export default async (ast) => {
    if (ast.type === 'CHECKPOINT_STATEMENT') {
        await wal.checkpoint(tables);
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CREATE_TABLE_EXPRESSION') {
        if (tables.has(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} already exists`);
        }

        const columns = ast.expressions.filter(exp => exp.type === 'COLUMN_DEFINITION');

        // Log to WAL first
        await wal.log({
            type: 'CREATE_TABLE',
            tableName: ast.tableName,
            columns: columns
        });

        tables.set(
            ast.tableName,
            {
                columns: columns,
                values: []
            }
        );
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'DROP_TABLE_EXPRESSION') {
        if (tables.has(ast.tableName)) {
            // Log to WAL first
            await wal.log({
                type: 'DROP_TABLE',
                tableName: ast.tableName
            });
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

            // Log to WAL first
            await wal.log({
                type: 'INSERT',
                tableName: ast.tableName,
                rows: rows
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
                let dummyRow;
                if (fromClause && fromClause.from.type === 'JOIN_CLAUSE') {
                    dummyRow = {};
                    columns.forEach(c => {
                        const tableName = c.tableAlias || c.tableName;
                        if (!dummyRow[tableName]) dummyRow[tableName] = [];
                        dummyRow[tableName].push(null);
                    });
                } else {
                    dummyRow = columns.map(() => null);
                }

                const groupByClause = ast.expressions.find(exp => exp.type === 'GROUP_BY_CLAUSE');

                if (groupByClause || hasAggregates(selectExpressions)) {
                    dummyRow = { isGroup: true, rows: [dummyRow] };
                }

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
            const groupByClause = ast.expressions.find(exp => exp.type === 'GROUP_BY_CLAUSE');
            const havingClause = ast.expressions.find(exp => exp.type === 'HAVING_CLAUSE');
            const selectHasAggregates = hasAggregates(selectExpressions);

            if (groupByClause || selectHasAggregates) { // Strict validation if grouping or aggregation is present
                const groupByExpressions = groupByClause ? groupByClause.groupByExpressions : [];

                // Validate SELECT expressions
                for (const selectExp of selectExpressions) {
                    if (!isValidGroupByReference(selectExp.expression, groupByExpressions, columns)) {
                        // We need a better error message, but getting the name is hard without reconstruction
                        throw new ValidationError(`Expression not in GROUP BY key`);
                    }
                }

                // Validate HAVING clause
                if (havingClause) {
                    if (!isValidGroupByReference(havingClause.expression, groupByExpressions, columns)) {
                        throw new ValidationError(`HAVING clause expression not in GROUP BY key`);
                    }
                }

                // Validate ORDER BY clause
                if (orderByClause) {
                    for (const orderByExp of orderByClause.orderByExpressions) {
                        let exprToCheck = orderByExp.expression;

                        // Resolve alias if identifier
                        if (exprToCheck.type === 'IDENTIFIER') {
                            const aliasMatch = selectExpressions.find(se => se.alias && se.alias.value.toLowerCase() === exprToCheck.value.toLowerCase());
                            if (aliasMatch) {
                                exprToCheck = aliasMatch.expression;
                            }
                        }

                        if (!isValidGroupByReference(exprToCheck, groupByExpressions, columns)) {
                            throw new ValidationError(`ORDER BY expression not in GROUP BY key`);
                        }
                    }
                }
            }

            // Validate GROUP BY clause expression against table schema even if table is empty
            if (groupByClause && rows.length === 0) {
                const dummyRow = {};
                columns.forEach(c => {
                    const tableName = c.tableAlias || c.tableName;
                    if (!dummyRow[tableName]) dummyRow[tableName] = [];
                    dummyRow[tableName].push(null);
                });
                for (const groupByExp of groupByClause.groupByExpressions) {
                    evaluateExpression(tables, groupByExp, dummyRow, columns, selectExpressions, fromClause);
                }
            }

            // Validate HAVING clause expression against table schema even if table is empty
            if (havingClause && rows.length === 0) {
                const dummyRow = { isGroup: true, rows: [] }; // Mock group
                // We need to populate dummy rows inside so aggregates don't fail or return null effectively
                // Actually evaluateExpression on aggregates usually runs on rows.
                // But here we just want to validation column names.
                // The evaluateExpression for aggregates might fail if we pass empty rows?
                // Let's create a dummy row structure that mimics a group.
                // But wait, aggregates inside HAVING need to be validated too.
                // If we pass a dummy row to evaluateExpression, it validates columns.

                const innerDummyRow = {};
                columns.forEach(c => {
                    const tableName = c.tableAlias || c.tableName;
                    if (!innerDummyRow[tableName]) innerDummyRow[tableName] = [];
                    innerDummyRow[tableName].push(null);
                });
                dummyRow.rows = [innerDummyRow];

                const result = evaluateExpression(tables, havingClause.expression, dummyRow, columns, [], fromClause);
                if (typeof result !== 'boolean' && result !== null) {
                    throw new ValidationError(`HAVING clause must evaluate to a boolean, but got ${typeof result}`);
                }
            }

            if (groupByClause || selectHasAggregates || (havingClause && hasAggregates(havingClause.expression))) {
                filteredRows = processGroupBy(filteredRows, groupByClause, tables, columns, selectExpressions, fromClause);

                if (havingClause) {
                    filteredRows = filteredRows.filter(group => {
                        const result = evaluateExpression(tables, havingClause.expression, group, columns, [], fromClause);
                        if (typeof result !== 'boolean' && result !== null) {
                            throw new ValidationError(`HAVING clause must evaluate to a boolean, but got ${typeof result}`);
                        }
                        return result === true;
                    });
                }
            }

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

                if (hasAggregates(limitClause.limit) || hasAggregates(limitClause.offset)) {
                    throw new ValidationError('Aggregate function cannot be used in LIMIT/OFFSET');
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
