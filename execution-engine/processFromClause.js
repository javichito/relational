import getExpressionDataType from "./getExpressionDataType.js";
import ValidationError from "./errors/ValidationError.js";
import evaluateExpression from "./evaluateExpression.js";

const processFromClause = async (fromClause, tables, lsm) => {
    if (fromClause.from.type === 'TABLE_REFERENCE') {
        const tableName = fromClause.from.tableName;

        if (!tables.has(tableName)) {
            throw new ValidationError(`Table ${tableName} doesn't exist`);
        }

        const table = tables.get(tableName);
        const tableAlias = fromClause.from.alias;

        // Fetch rows from LSM
        const rows = [];
        // Scan range: row:<tableName>:<min> to row:<tableName>:<max>
        // We use '~' as a high character for range end
        try {
            for await (const entry of lsm.scan(`row:${tableName}:`, `row:${tableName}:~`)) {
                rows.push(entry.value);
            }
        } catch (e) {
            console.error(`Error scanning table ${tableName}:`, e);
            throw e;
        }

        return {
            columns: table.columns.map(c => ({ ...c, tableName, tableAlias })),
            rows: rows
        };
    }

    if (fromClause.from.type === 'JOIN_CLAUSE') {
        if (fromClause.from.left.type === 'TABLE_REFERENCE' &&
            fromClause.from.right.type === 'TABLE_REFERENCE' &&
            fromClause.from.left.tableName === fromClause.from.right.tableName &&
            !fromClause.from.right.alias) {
            throw new ValidationError(`Table name '${fromClause.from.right.tableName}' specified more than once`);
        }

        const leftData = await processFromClause({ from: fromClause.from.left }, tables, lsm);
        const rightData = await processFromClause({ from: fromClause.from.right }, tables, lsm);

        const joinedRows = [];
        const joinedColumns = [...leftData.columns, ...rightData.columns];

        if (fromClause.from.condition && fromClause.from.condition.type === 'ON_CONDITION') {
            const conditionType = getExpressionDataType(fromClause.from.condition.expression, joinedColumns, fromClause, [], tables);
            if (conditionType !== 'BOOLEAN' && conditionType !== 'NULL') {
                throw new ValidationError(`JOIN condition must be a boolean expression, but got ${conditionType}`);
            }
        }

        for (const leftRow of leftData.rows) {
            let matchFound = false;
            for (const rightRow of rightData.rows) {
                const leftKey = fromClause.from.left.alias || fromClause.from.left.tableName;
                const rightKey = fromClause.from.right.alias || fromClause.from.right.tableName;
                const combinedRow = { [leftKey]: leftRow, [rightKey]: rightRow };
                let conditionResult = false;
                if (fromClause.from.condition.type === 'ON_CONDITION') {
                    conditionResult = evaluateExpression(tables, fromClause.from.condition.expression, combinedRow, joinedColumns, [], fromClause);
                    if (typeof conditionResult !== 'boolean' && conditionResult !== null) {
                        throw new ValidationError(`JOIN condition must be a boolean expression, but got ${typeof conditionResult}`);
                    }
                } else if (fromClause.from.condition.type === 'USING_CONDITION') {
                    conditionResult = fromClause.from.condition.columns.every(colName => {
                        const leftTable = fromClause.from.left.tableName;
                        const rightTable = fromClause.from.right.tableName;
                        const leftTableData = tables.get(leftTable);
                        const rightTableData = tables.get(rightTable);
                        const leftColIndex = leftTableData.columns.findIndex(c => c.name === colName);
                        const rightColIndex = rightTableData.columns.findIndex(c => c.name === colName);
                        return combinedRow[leftTable][leftColIndex] === combinedRow[rightTable][rightColIndex];
                    });
                } else if (fromClause.from.condition.type === 'NATURAL_CONDITION') {
                    const leftTable = fromClause.from.left.tableName;
                    const rightTable = fromClause.from.right.tableName;
                    const leftTableData = tables.get(leftTable);
                    const rightTableData = tables.get(rightTable);
                    const commonColumns = leftTableData.columns.filter(lc => rightTableData.columns.some(rc => rc.name === lc.name));
                    conditionResult = commonColumns.every(col => {
                        const leftColIndex = leftTableData.columns.findIndex(c => c.name === col.name);
                        const rightColIndex = rightTableData.columns.findIndex(c => c.name === col.name);
                        return combinedRow[leftTable][leftColIndex] === combinedRow[rightTable][rightColIndex];
                    });
                }

                if (conditionResult) {
                    joinedRows.push(combinedRow);
                    matchFound = true;
                }
            }

            if (!matchFound) {
                if (fromClause.from.joinType === 'LEFT') {
                    const rightTableName = fromClause.from.right.alias || fromClause.from.right.tableName;
                    const nullRightRow = { [rightTableName]: new Array(rightData.columns.length).fill(null) };
                    const leftTableName = fromClause.from.left.alias || fromClause.from.left.tableName;
                    joinedRows.push({ [leftTableName]: leftRow, ...nullRightRow });
                } else if (fromClause.from.joinType === 'FULL') {
                    const rightTableName = fromClause.from.right.alias || fromClause.from.right.tableName;
                    const nullRightRow = { [rightTableName]: new Array(rightData.columns.length).fill(null) };
                    const leftTableName = fromClause.from.left.alias || fromClause.from.left.tableName;
                    joinedRows.push({ [leftTableName]: leftRow, ...nullRightRow });
                }
            }
        }

        if (fromClause.from.joinType === 'RIGHT' || fromClause.from.joinType === 'FULL') {
            for (const rightRow of rightData.rows) {
                let matchFound = false;
                for (const leftRow of leftData.rows) {
                    const leftTableName = fromClause.from.left.alias || fromClause.from.left.tableName;
                    const rightTableName = fromClause.from.right.alias || fromClause.from.right.tableName;
                    const combinedRow = { [leftTableName]: leftRow, [rightTableName]: rightRow };
                    let conditionResult = false;
                    if (fromClause.from.condition.type === 'ON_CONDITION') {
                        conditionResult = evaluateExpression(tables, fromClause.from.condition.expression, combinedRow, joinedColumns, [], fromClause);
                        if (typeof conditionResult !== 'boolean' && conditionResult !== null) {
                            throw new ValidationError(`JOIN condition must be a boolean expression, but got ${typeof conditionResult}`);
                        }
                    } else if (fromClause.from.condition.type === 'USING_CONDITION') {
                        conditionResult = fromClause.from.condition.columns.every(colName => {
                            const leftTable = fromClause.from.left.tableName;
                            const rightTable = fromClause.from.right.tableName;
                            const leftTableData = tables.get(leftTable);
                            const rightTableData = tables.get(rightTable);
                            const leftColIndex = leftTableData.columns.findIndex(c => c.name === colName);
                            const rightColIndex = rightTableData.columns.findIndex(c => c.name === colName);
                            return combinedRow[leftTable][leftColIndex] === combinedRow[rightTable][rightColIndex];
                        });
                    } else if (fromClause.from.condition.type === 'NATURAL_CONDITION') {
                        const leftTable = fromClause.from.left.tableName;
                        const rightTable = fromClause.from.right.tableName;
                        const leftTableData = tables.get(leftTable);
                        const rightTableData = tables.get(rightTable);
                        const commonColumns = leftTableData.columns.filter(lc => rightTableData.columns.some(rc => rc.name === lc.name));
                        conditionResult = commonColumns.every(col => {
                            const leftColIndex = leftTableData.columns.findIndex(c => c.name === col.name);
                            const rightColIndex = rightTableData.columns.findIndex(c => c.name === col.name);
                            return combinedRow[leftTable][leftColIndex] === combinedRow[rightTable][rightColIndex];
                        });
                    }

                    if (conditionResult) {
                        matchFound = true;
                        break;
                    }
                }

                if (!matchFound) {
                    const leftTableName = fromClause.from.left.alias || fromClause.from.left.tableName;
                    const nullLeftRow = { [leftTableName]: new Array(leftData.columns.length).fill(null) };
                    const rightTableName = fromClause.from.right.alias || fromClause.from.right.tableName;
                    joinedRows.push({ ...nullLeftRow, [rightTableName]: rightRow });
                }
            }
        }

        return { columns: joinedColumns, rows: joinedRows };
    }

    throw new Error(`Unknown FROM clause type: ${fromClause.from.type}`);
}

export default processFromClause;
