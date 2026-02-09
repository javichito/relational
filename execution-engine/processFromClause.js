import ValidationError from "./errors/ValidationError.js";
import getExpressionDataType from "./getExpressionDataType.js";
import evaluateExpression from "./evaluateExpression.js";
import { fromStorageRow } from "./ValueUtils.js";

/**
 * Process FROM clause and return an iterator over rows.
 * @param {Object} fromClause - FROM clause AST node
 * @param {Map} tables - Table schemas
 * @param {import('../storage/lsm/LSMTree.js').LSMTree} lsm - Primary LSM
 * @param {Object} [indexAccess] - Optional index access info from IndexManager.analyzeWhereForIndex
 * @param {import('../storage/lsm/SecondaryIndex.js').SecondaryIndex} indexAccess.index - Index to use
 * @param {any} indexAccess.value - Value to lookup
 * @param {import('../storage/lsm/IndexManager.js').IndexManager} indexAccess.indexManager - IndexManager for lookup
 */
const processFromClause = async (fromClause, tables, lsm, indexAccess = null) => {
    if (fromClause.from.type === 'TABLE_REFERENCE') {
        const tableName = fromClause.from.tableName;

        if (!tables.has(tableName)) {
            throw new ValidationError(`Table ${tableName} doesn't exist`);
        }

        const table = tables.get(tableName);
        const tableAlias = fromClause.from.alias;

        // Check if we can use index access
        if (indexAccess && indexAccess.index && indexAccess.index.indexDef.tableName === tableName) {
            // Use index scan instead of table scan
            const iterator = (async function* () {
                try {
                    for await (const row of indexAccess.indexManager.lookupByIndex(
                        indexAccess.index,
                        indexAccess.value,
                        table,
                        tableName,
                        lsm
                    )) {
                        yield fromStorageRow(row);
                    }
                } catch (e) {
                    console.error(`Error scanning index ${indexAccess.index.indexDef.name}:`, e);
                    throw e;
                }
            })();

            return {
                columns: table.columns.map(c => ({ ...c, tableName, tableAlias })),
                iterator: iterator,
                usedIndex: indexAccess.index.indexDef.name
            };
        }

        // Default: full table scan
        const iterator = (async function* () {
            try {
                for await (const entry of lsm.scan(`row:${tableName}:`, `row:${tableName}:~`)) {
                    yield fromStorageRow(entry.value);
                }
            } catch (e) {
                console.error(`Error scanning table ${tableName}:`, e);
                throw e;
            }
        })();

        return {
            columns: table.columns.map(c => ({ ...c, tableName, tableAlias })),
            iterator: iterator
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

        const joinedColumns = [...leftData.columns, ...rightData.columns];

        // Static Type Validation for ON condition
        if (fromClause.from.condition && fromClause.from.condition.type === 'ON_CONDITION') {
            const conditionType = getExpressionDataType(
                fromClause.from.condition.expression,
                joinedColumns,
                fromClause,
                [],
                tables
            );
            if (conditionType !== 'BOOLEAN' && conditionType !== 'NULL') {
                throw new ValidationError(`JOIN condition must evaluate to a boolean, but got ${conditionType}`);
            }
        }

        // Materialize Right Side (Nested Loop Join Requirement)
        // Optimization: In a real DB, we could stream both if sorted, or hash join.
        // For now, we must buffer one side.
        // Materialize Right Side (Nested Loop Join Requirement)
        const rightRows = [];
        for await (const r of rightData.iterator) rightRows.push(r);

        const matchedRightIndices = new Set();

        const iterator = (async function* () {
            for await (const leftRow of leftData.iterator) {
                let matchFound = false;

                // Need index to track visited
                for (let i = 0; i < rightRows.length; i++) {
                    const rightRow = rightRows[i];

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
                        yield combinedRow;
                        matchFound = true;
                        matchedRightIndices.add(i);
                    }
                }

                if (!matchFound) {
                    if (fromClause.from.joinType === 'LEFT' || fromClause.from.joinType === 'FULL') {
                        const rightTableName = fromClause.from.right.alias || fromClause.from.right.tableName;
                        const nullRightRow = { [rightTableName]: new Array(rightData.columns.length).fill(null) };
                        const leftTableName = fromClause.from.left.alias || fromClause.from.left.tableName;
                        yield { [leftTableName]: leftRow, ...nullRightRow };
                    }
                }
            }

            // RIGHT / FULL JOIN remainder
            if (fromClause.from.joinType === 'RIGHT' || fromClause.from.joinType === 'FULL') {
                for (let i = 0; i < rightRows.length; i++) {
                    if (!matchedRightIndices.has(i)) {
                        const rightRow = rightRows[i];
                        const leftTableName = fromClause.from.left.alias || fromClause.from.left.tableName;
                        const nullLeftRow = { [leftTableName]: new Array(leftData.columns.length).fill(null) };
                        const rightTableName = fromClause.from.right.alias || fromClause.from.right.tableName;
                        yield { ...nullLeftRow, [rightTableName]: rightRow };
                    }
                }
            }
        })();

        return { columns: joinedColumns, iterator: iterator };
    }

    throw new Error(`Unknown FROM clause type: ${fromClause.from.type}`);
}

export default processFromClause;
