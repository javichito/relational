import ValidationError from "./errors/ValidationError.js";
import getExpressionDataType from "./getExpressionDataType.js";
import evaluateExpression from "./evaluateExpression.js";
import { fromStorageRow } from "./ValueUtils.js";
import { buildRowScanRange } from "../storage/lsm/keyUtils.js";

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
const processFromClause = async (node, tables, lsm, indexAccess = null) => {
    const fromNode = node.from || node;
    const type = fromNode.type;

    if (type === 'TABLE_REFERENCE' || type === 'BoundTable') {
        const tableName = fromNode.tableName || fromNode.table;
        const tableAlias = fromNode.alias;
        const explicitSchema = fromNode.schema || fromNode.schemaName || null;
        const lookupKey = explicitSchema ? `${explicitSchema}.${tableName}` : tableName;

        if (!tables.has(lookupKey)) {
            throw new ValidationError(`Table ${explicitSchema ? `${explicitSchema}.` : ''}${tableName} doesn't exist`);
        }

        const table = tables.get(lookupKey);
        const schemaName = explicitSchema ?? table?.schema ?? 'public';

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
                        lsm,
                        schemaName
                    )) {
                        yield fromStorageRow(row);
                    }
                } catch (e) {
                    console.error(`Error scanning index ${indexAccess.index.indexDef.name}:`, e);
                    throw e;
                }
            })();

            return {
                columns: (fromNode.columns || table.columns).map(c => ({ ...c, schemaName, tableName, tableAlias })),
                iterator: iterator,
                usedIndex: indexAccess.index.indexDef.name
            };
        }

        // Default: full table scan
        const { startKey, endKey } = buildRowScanRange(tableName, schemaName);
        const iterator = (async function* () {
            try {
                for await (const entry of lsm.scan(startKey, endKey)) {
                    yield fromStorageRow(entry.value);
                }
            } catch (e) {
                console.error(`Error scanning table ${tableName}:`, e);
                throw e;
            }
        })();

        return {
            columns: (fromNode.columns || table.columns).map(c => ({ ...c, schemaName, tableName, tableAlias })),
            iterator: iterator
        };
    }

    if (type === 'JOIN_CLAUSE' || type === 'BoundJoin') {
        const leftNode = fromNode.left;
        const rightNode = fromNode.right;

        // Self-join check (legacy logic)
        if (type === 'JOIN_CLAUSE') {
            if (leftNode.type === 'TABLE_REFERENCE' &&
                rightNode.type === 'TABLE_REFERENCE' &&
                leftNode.tableName === rightNode.tableName &&
                !rightNode.alias) {
                throw new ValidationError(`Table name '${rightNode.tableName}' specified more than once`);
            }
        }

        const leftData = await processFromClause(leftNode, tables, lsm);
        const rightData = await processFromClause(rightNode, tables, lsm);

        const joinedColumns = [...leftData.columns, ...rightData.columns];

        // Static Type Validation for ON condition (legacy)
        if (type === 'JOIN_CLAUSE' && fromNode.condition && fromNode.condition.type === 'ON_CONDITION') {
            const conditionType = getExpressionDataType(
                fromNode.condition.expression,
                joinedColumns,
                node,
                [],
                tables
            );
            if (conditionType !== 'BOOLEAN' && conditionType !== 'NULL') {
                throw new ValidationError(`JOIN condition must evaluate to a boolean, but got ${conditionType}`);
            }
        }

        // Materialize Right Side
        const rightRows = [];
        for await (const r of rightData.iterator) rightRows.push(r);

        const matchedRightIndices = new Set();
        const joinType = fromNode.joinType;

        const iterator = (async function* () {
            const leftDataIter = leftData.iterator;
            for await (const leftRow of leftDataIter) {
                let matchFound = false;

                for (let i = 0; i < rightRows.length; i++) {
                    const rightRow = rightRows[i];

                    const leftKey = leftNode.alias || leftNode.table || leftNode.tableName;
                    const rightKey = rightNode.alias || rightNode.table || rightNode.tableName;
                    const combinedRow = { [leftKey]: leftRow, [rightKey]: rightRow };

                    let conditionResult = false;
                    const condition = fromNode.condition;

                    if (condition) {
                        if (type === 'BoundJoin' && condition.type !== 'BoundJoinCondition') {
                            // Standard Bound Expression (ON condition)
                            conditionResult = evaluateExpression(tables, condition, combinedRow, joinedColumns, [], fromNode);
                        } else if (condition.type === 'BoundJoinCondition') {
                            // USING or NATURAL (resolved columns)
                            conditionResult = condition.columns.every(colName => {
                                const leftColIndex = leftData.columns.findIndex(c => c.name.toLowerCase() === colName.toLowerCase());
                                const rightColIndex = rightData.columns.findIndex(c => c.name.toLowerCase() === colName.toLowerCase());
                                return combinedRow[leftKey][leftColIndex] === combinedRow[rightKey][rightColIndex];
                            });
                        } else if (condition.type === 'ON_CONDITION') {
                            conditionResult = evaluateExpression(tables, condition.expression, combinedRow, joinedColumns, [], node);
                        } else if (condition.type === 'USING_CONDITION') {
                            conditionResult = condition.columns.every(colName => {
                                const leftTable = leftNode.tableName;
                                const rightTable = rightNode.tableName;
                                const leftTableData = tables.get(leftTable);
                                const rightTableData = tables.get(rightTable);
                                const leftColIndex = leftTableData.columns.findIndex(c => c.name === colName);
                                const rightColIndex = rightTableData.columns.findIndex(c => c.name === colName);
                                return combinedRow[leftTable][leftColIndex] === combinedRow[rightTable][rightColIndex];
                            });
                        } else if (condition.type === 'NATURAL_CONDITION') {
                            const leftTable = leftNode.tableName;
                            const rightTable = rightNode.tableName;
                            const leftTableData = tables.get(leftTable);
                            const rightTableData = tables.get(rightTable);
                            const commonColumns = leftTableData.columns.filter(lc => rightTableData.columns.some(rc => rc.name === lc.name));
                            conditionResult = commonColumns.every(col => {
                                const leftColIndex = leftTableData.columns.findIndex(c => c.name === col.name);
                                const rightColIndex = rightTableData.columns.findIndex(c => c.name === col.name);
                                return combinedRow[leftTable][leftColIndex] === combinedRow[rightTable][rightColIndex];
                            });
                        }
                    } else {
                        // Cartesian product (CROSS JOIN)
                        conditionResult = true;
                    }

                    if (conditionResult) {
                        yield combinedRow;
                        matchFound = true;
                        matchedRightIndices.add(i);
                    }
                }

                if (!matchFound) {
                    if (joinType === 'LEFT' || joinType === 'FULL') {
                        const rightTableName = rightNode.alias || rightNode.table || rightNode.tableName;
                        const nullRightRow = { [rightTableName]: new Array(rightData.columns.length).fill(null) };
                        const leftTableName = leftNode.alias || leftNode.table || leftNode.tableName;
                        yield { [leftTableName]: leftRow, ...nullRightRow };
                    }
                }
            }

            if (joinType === 'RIGHT' || joinType === 'FULL') {
                for (let i = 0; i < rightRows.length; i++) {
                    if (!matchedRightIndices.has(i)) {
                        const rightRow = rightRows[i];
                        const leftTableName = leftNode.alias || leftNode.table || leftNode.tableName;
                        const nullLeftRow = { [leftTableName]: new Array(leftData.columns.length).fill(null) };
                        const rightTableName = rightNode.alias || rightNode.table || rightNode.tableName;
                        yield { ...nullLeftRow, [rightTableName]: rightRow };
                    }
                }
            }
        })();

        return { columns: joinedColumns, iterator: iterator };
    }

    throw new Error(`Unknown FROM clause type: ${type}`);
};

export default processFromClause;
