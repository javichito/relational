import processFromClause from './processFromClause.js';
import evaluateExpression from './evaluateExpression.js';
import processGroupBy from './processGroupBy.js';
import isValidGroupByReference from './validateGroupBy.js';
import ValidationError from './errors/ValidationError.js';
import DivisionByZeroError from './errors/DivisionByZeroError.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { randomUUID } from 'crypto';

const tables = new Map();

const hasAggregates = (node) => {
    if (!node) return false;
    if (Array.isArray(node)) return node.some(hasAggregates);
    if (node.type === 'FUNCTION_CALL' && ['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(node.functionName)) {
        return true;
    }
    if (node.expression) return hasAggregates(node.expression);
    if (node.expressions) return hasAggregates(node.expressions);
    if (node.left) if (hasAggregates(node.left)) return true;
    if (node.right) if (hasAggregates(node.right)) return true;
    if (node.arguments) return hasAggregates(node.arguments);
    return false;
};

export { ValidationError, DivisionByZeroError };

import path from 'path';
import { fileURLToPath } from 'url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const absoluteDataPath = path.join(__dirname, '..', 'data');

// Initialize LSM Tree
const lsm = new LSMTree(absoluteDataPath);
await lsm.open();

// Load Schemas from LSM on startup
{
    try {
        for await (const entry of lsm.scan('schema:', 'schema:~')) {
            const tableName = entry.key.split(':')[1];
            if (entry.value && entry.value.columns) {
                tables.set(tableName, {
                    columns: entry.value.columns,
                });
            } else {
                console.error(`Warning: Schema for ${tableName} is malformed`, entry.value);
            }
        }
    } catch (e) {
        console.error("Error loading schemas:", e);
    }
}

import Mutex from '../utils/Mutex.js';
const commitMutex = new Mutex();

export default async (ast, session = null) => {
    if (session && session.transaction && ['CREATE_TABLE_EXPRESSION', 'DROP_TABLE_EXPRESSION', 'CHECKPOINT_STATEMENT'].includes(ast.type)) {
        throw new ValidationError(`Cannot execute ${ast.type} inside a transaction`);
    }



    if (ast.type === 'BEGIN_TRANSACTION') {
        if (session && session.transaction) {
            throw new ValidationError('Transaction already in progress');
        }
        if (session) {
            session.transaction = { writes: [] };
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'COMMIT_TRANSACTION') {
        if (!session || !session.transaction) {
            throw new ValidationError('No active transaction');
        }

        return await commitMutex.runExclusive(async () => {
            const entries = [];
            for (const write of session.transaction.writes) {
                if (write.type === 'INSERT') {
                    for (const row of write.rows) {
                        const key = `row:${write.tableName}:${randomUUID()}`;
                        entries.push({ type: 'put', key, value: row });
                    }
                } else if (write.type === 'UPDATE') {
                    for (const update of write.updates) {
                        // OCC Validation
                        // eslint-disable-next-line no-await-in-loop
                        const currentVal = await lsm.get(update.key);
                        // JSON stringify comparison
                        if (JSON.stringify(currentVal) !== JSON.stringify(update.oldRow)) {
                            session.transaction = null;
                            throw new ValidationError('Serialization Error: Concurrent update detected');
                        }
                        entries.push({ type: 'put', key: update.key, value: update.row });
                    }
                }
            }
            if (entries.length > 0) {
                await lsm.batch(entries);
            }
            session.transaction = null;
            return `{"status":"ok"}\0`;
        });
    } else if (ast.type === 'ROLLBACK_TRANSACTION') {
        if (!session || !session.transaction) {
            throw new ValidationError('No active transaction');
        }
        session.transaction = null;
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CHECKPOINT_STATEMENT') {
        await lsm.checkpoint();
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'CREATE_TABLE_EXPRESSION') {
        if (tables.has(ast.tableName)) {
            throw new ValidationError(`Table ${ast.tableName} already exists`);
        }
        const columns = ast.expressions.filter(exp => exp.type === 'COLUMN_DEFINITION');
        await lsm.put(`schema:${ast.tableName}`, { columns });
        tables.set(ast.tableName, { columns: columns });
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'DROP_TABLE_EXPRESSION') {
        if (tables.has(ast.tableName)) {
            await lsm.delete(`schema:${ast.tableName}`);
            const keysToDelete = [];
            for await (const entry of lsm.scan(`row:${ast.tableName}:`, `row:${ast.tableName}:~`)) {
                keysToDelete.push(entry.key);
            }
            const deleteEntries = keysToDelete.map(k => ({ type: 'del', key: k }));
            if (deleteEntries.length > 0) await lsm.batch(deleteEntries);
            tables.delete(ast.tableName);
        } else {
            if (!ast.expressions.find(e => e.type === 'IF_DEFINITION')) {
                throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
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

            if (session && session.transaction) {
                // Ensure rows are cloned if needed, but they are primitive values usually
                session.transaction.writes.push({
                    type: 'INSERT',
                    tableName: ast.tableName,
                    rows: rows
                });
            } else {
                const entries = rows.map(r => ({
                    type: 'put',
                    key: `row:${ast.tableName}:${randomUUID()}`,
                    value: r
                }));
                await lsm.batch(entries);
            }
        } else {
            throw new ValidationError(`Table ${ast.tableName} doesn't exist`);
        }
        return `{"status":"ok"}\0`;
    } else if (ast.type === 'UPDATE_STATEMENT') {
        const tableName = ast.table.tableName;
        if (!tables.has(tableName)) {
            throw new ValidationError(`Table ${tableName} doesn't exist`);
        }
        const table = tables.get(tableName);
        const tableAlias = ast.table.alias || tableName;

        let fromData = { rows: [], columns: [] };
        if (ast.from) {
            fromData = await processFromClause(ast.from, tables, lsm);
        }

        const targetRows = [];

        for await (const entry of lsm.scan(`row:${tableName}:`, `row:${tableName}:~`)) {
            targetRows.push(entry);
        }

        const updates = [];
        const returningRows = [];
        const returningCols = [];

        for (let i = 0; i < targetRows.length; i++) {
            const entry = targetRows[i];
            const row = entry.value;
            const key = entry.key;

            let shouldUpdate = false;
            let contextRow = null;
            let evaluationFromClause = null;

            if (ast.from) {
                // eslint-disable-next-line no-await-in-loop
                const fromData = await processFromClause(ast.from, tables, lsm);
                evaluationFromClause = {
                    from: {
                        type: 'JOIN_CLAUSE',
                        joinType: 'INNER JOIN',
                        left: { type: 'TABLE_REFERENCE', tableName, alias: ast.table.alias },
                        right: ast.from.from,
                        condition: null
                    }
                };

                for (const joinRow of fromData.rows) {
                    const fromTableKey = ast.from.from.alias || ast.from.from.tableName;
                    const combinedRow = {
                        [tableAlias]: row,
                        [fromTableKey]: joinRow
                    };

                    const combinedColumns = [
                        ...table.columns.map(c => ({ ...c, tableName, tableAlias })),
                        ...fromData.columns
                    ];

                    if (ast.where) {
                        const conditionResult = evaluateExpression(tables, ast.where.expression, combinedRow, combinedColumns, [], evaluationFromClause);
                        if (conditionResult) {
                            shouldUpdate = true;
                            contextRow = combinedRow;
                            break;
                        }
                    } else {
                        shouldUpdate = true;
                        contextRow = combinedRow;
                        break;
                    }
                }
            } else {
                const combinedColumns = table.columns.map(c => ({ ...c, tableName, tableAlias }));
                evaluationFromClause = {
                    from: { type: 'TABLE_REFERENCE', tableName, alias: ast.table.alias }
                };

                if (ast.where) {
                    const conditionResult = evaluateExpression(tables, ast.where.expression, row, combinedColumns, [], evaluationFromClause);
                    if (conditionResult) {
                        shouldUpdate = true;
                        contextRow = row;
                    }
                } else {
                    shouldUpdate = true;
                    contextRow = row;
                }
            }

            if (shouldUpdate) {
                const newRow = [...row];
                let combinedColumns = table.columns.map(c => ({ ...c, tableName, tableAlias }));
                if (ast.from) {
                    combinedColumns = [...combinedColumns, ...fromData.columns];
                }

                for (const update of ast.updates) {
                    const colName = update.column;
                    const colIndex = table.columns.findIndex(c => c.name === colName);
                    if (colIndex === -1) {
                        throw new ValidationError(`Column ${colName} does not exist in table ${tableName}`);
                    }
                    const colDef = table.columns[colIndex];

                    let newValue;
                    if (update.value.type === 'DEFAULT') {
                        newValue = null;
                    } else {
                        newValue = evaluateExpression(tables, update.value, contextRow, combinedColumns, [], evaluationFromClause);
                    }

                    if (colDef.dataType === 'INTEGER' && typeof newValue !== 'number' && newValue !== null) {
                        throw new ValidationError(`Invalid type for ${colName}`);
                    }

                    newRow[colIndex] = newValue;
                }

                updates.push({ key: key, row: newRow, oldRow: row });

                if (ast.returning) {
                    const returnRowContext = ast.from ? { [tableAlias]: newRow } : newRow;
                    const row = [];

                    ast.returning.forEach(exp => {
                        const val = evaluateExpression(tables, exp.expression, returnRowContext, combinedColumns, [], evaluationFromClause);
                        if (i === 0) {
                            const name = exp.alias ? exp.alias.value : (exp.expression.type === 'IDENTIFIER' ? exp.expression.value : '?column?');
                            if (!returningCols.includes(name) && returningCols.length < ast.returning.length) returningCols.push(name);
                        }
                        if (exp.expression.type === 'ASTERISK') {
                            table.columns.forEach((_col, idx) => {
                                row.push(newRow[idx]);
                            });
                        } else {
                            row.push(val);
                        }
                    });
                    returningRows.push(row);
                }
            }
        }

        if (updates.length > 0) {
            if (session && session.transaction) {
                session.transaction.writes.push({
                    type: 'UPDATE',
                    tableName: tableName,
                    updates: updates
                });
            } else {
                const entries = updates.map(u => ({ type: 'put', key: u.key, value: u.row }));
                await lsm.batch(entries);
            }
        }

        if (ast.returning) {
            const response = {
                status: 'ok',
                rows: returningRows,
                column_names: returningCols
            };
            return `${JSON.stringify(response)}\0`;
        }

        return `{"status":"ok"}\0`;
    } else {
        const fromClause = ast.expressions.find(exp => exp.type === 'FROM_CLAUSE');

        if (fromClause) {
            const { columns, rows } = await processFromClause(fromClause, tables, lsm);

            const rawSelectExpressions = ast.expressions.filter(exp => exp.type === 'SELECT_EXPRESSION');
            const selectExpressions = [];
            for (const exp of rawSelectExpressions) {
                if (exp.expression.type === 'ASTERISK') {
                    columns.forEach(col => {
                        selectExpressions.push({
                            type: 'SELECT_EXPRESSION',
                            expression: {
                                type: 'SCOPED_IDENTIFIER',
                                table: col.tableAlias || col.tableName,
                                attribute: col.name
                            }
                        });
                    });
                } else {
                    selectExpressions.push(exp);
                }
            }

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

            if (groupByClause || selectHasAggregates) {
                const groupByExpressions = groupByClause ? groupByClause.groupByExpressions : [];

                for (const selectExp of selectExpressions) {
                    if (!isValidGroupByReference(selectExp.expression, groupByExpressions, columns)) {
                        throw new ValidationError(`Expression not in GROUP BY key`);
                    }
                }

                if (havingClause) {
                    if (!isValidGroupByReference(havingClause.expression, groupByExpressions, columns)) {
                        throw new ValidationError(`HAVING clause expression not in GROUP BY key`);
                    }
                }

                if (orderByClause) {
                    for (const orderByExp of orderByClause.orderByExpressions) {
                        let exprToCheck = orderByExp.expression;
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

            // General Validation for ORDER BY (even without GROUP BY)
            if (orderByClause) {
                for (const orderByExp of orderByClause.orderByExpressions) {
                    let exprToCheck = orderByExp.expression;
                    if (exprToCheck.type === 'IDENTIFIER') {
                        const aliasMatch = selectExpressions.find(se => se.alias && se.alias.value.toLowerCase() === exprToCheck.value.toLowerCase());
                        if (aliasMatch) {
                            exprToCheck = aliasMatch.expression; // It's valid if it matches an alias
                        } else {
                            // Check if it matches a column in 'columns'
                            const colMatch = columns.some(c => c.name === exprToCheck.value);
                            if (!colMatch) {
                                throw new ValidationError(`ORDER BY column '${exprToCheck.value}' does not exist`);
                            }
                        }
                    }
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
                        return '';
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
                    return '[' + row.map(value => (value === null || value === undefined) ? 'null' : JSON.stringify(value)).join(', ') + ']'
                })
                .join(', ');

            return `{"status":"ok","rows":[${result}],"column_names":[${columnNamesStr}]}\0`;
        } else {
            const values = ast.expressions.map(selectExpression => evaluateExpression(tables, selectExpression.expression));
            const columnNames = ast.expressions
                .filter(exp => exp.alias)
                .map(exp => `"${exp.alias.value}"`);
            const columnNamesStr = columnNames.join(', ');
            const result = values.map(value => value === null ? 'null' : JSON.stringify(value)).join(', ');

            return `{"status":"ok","rows":[[${result}]],"column_names":[${columnNamesStr}]}\0`;
        }
    }
}
