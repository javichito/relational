/**
 * Cost-model for physical plan operators.
 *
 * Cost constants are aligned with PostgreSQL defaults to produce
 * reasonable relative comparisons between SeqScan and IndexScan.
 * Absolute values are meaningless — only relative ordering matters.
 */

const SEQ_PAGE_COST = 1.0;
// LSM-tree random reads are only marginally costlier than sequential
// (no disk seek penalty). PostgreSQL uses 1.1 for SSDs; 1.5 accounts
// for the extra memtable + SSTable lookups in our LSM.
const RANDOM_PAGE_COST = 1.5;
const CPU_TUPLE_COST = 0.01;
const CPU_INDEX_TUPLE_COST = 0.005;
const CPU_OPERATOR_COST = 0.0025;
// Hash-table allocation startup cost keeps tiny joins on NestedLoopJoin while
// allowing O(N + M) HashJoin to dominate once cross-product pairs grow past ~1,000.
const HASH_BUILD_STARTUP = 10.0;
const HASH_BUILD_PER_ROW = 0.05;
const HASH_PROBE_PER_ROW = 0.02;
const MERGE_JOIN_STARTUP = 2.0;
const MERGE_JOIN_PER_ROW = 0.015;
// Materializing and sorting an unsorted join input carries setup overhead above hash build
// so Sort+MergeJoin wins when a large input is already pre-ordered and the other is small,
// while O(N+M) HashJoin remains preferred for medium/unsorted joins.
const SORT_MERGE_MATERIALIZE_STARTUP = 15.0;

export {
    SEQ_PAGE_COST,
    RANDOM_PAGE_COST,
    CPU_TUPLE_COST,
    CPU_INDEX_TUPLE_COST,
    CPU_OPERATOR_COST,
    HASH_BUILD_STARTUP,
    HASH_BUILD_PER_ROW,
    HASH_PROBE_PER_ROW,
    MERGE_JOIN_STARTUP,
    MERGE_JOIN_PER_ROW,
    SORT_MERGE_MATERIALIZE_STARTUP
};

/**
 * Estimate the total cost of a sequential table scan.
 *
 * @param {number} rowCount - Estimated total rows in the table
 * @returns {number}
 */
export function estimateSeqScanCost(rowCount) {
    return (rowCount * SEQ_PAGE_COST) + (rowCount * CPU_TUPLE_COST);
}

/**
 * Estimate the total cost of an index scan for a given selectivity.
 * Index scans incur random I/O per row but touch fewer rows overall;
 * index-only scans avoid primary LSM heap fetches completely.
 *
 * @param {number} rowCount - Total rows in the table
 * @param {number} selectivity - Fraction of rows the index scan returns
 * @param {boolean} [indexOnly=false] - True when satisfied solely from index key/INCLUDE entries
 * @returns {number}
 */
export function estimateIndexScanCost(rowCount, selectivity, indexOnly = false) {
    const matchingRows = rowCount * selectivity;
    if (indexOnly) {
        return matchingRows * (RANDOM_PAGE_COST * 0.5 + CPU_INDEX_TUPLE_COST);
    }
    const indexCost = matchingRows * (RANDOM_PAGE_COST + CPU_INDEX_TUPLE_COST);
    const heapFetchCost = matchingRows * CPU_TUPLE_COST;
    return indexCost + heapFetchCost;
}

/**
 * Estimate the total cost of a primary key point lookup or ordered primary key range scan.
 * Primary key scans read directly from the primary LSM-tree without an extra secondary-index
 * lookup hop, so they are strictly cheaper than both sequential scans and secondary index scans.
 *
 * @param {number} rowCount - Total rows in the table
 * @param {number} selectivity - Fraction of rows matched by the predicate
 * @param {boolean} [exactMatch=false] - Whether the scan is an O(1) point lookup
 * @param {number} [probeCount=1] - Number of point probes for multi-point IN lookups
 * @returns {number}
 */
export function estimatePkScanCost(rowCount, selectivity, exactMatch = false, probeCount = 1) {
    if (exactMatch) {
        return 0.25 * Math.max(1, probeCount);
    }
    return estimateIndexScanCost(rowCount, selectivity) * 0.8;
}

/**
 * Estimate cost of applying a filter on top of an input.
 *
 * @param {number} inputRows - Rows entering the filter
 * @returns {number}
 */
export function estimateFilterCost(inputRows) {
    return inputRows * CPU_OPERATOR_COST;
}

/**
 * Estimate cost of an in-memory sort.
 *
 * @param {number} rowCount - Number of rows to sort
 * @returns {number}
 */
export function estimateSortCost(rowCount) {
    if (rowCount <= 1) return 0;
    return rowCount * Math.log2(rowCount) * CPU_OPERATOR_COST + rowCount * CPU_TUPLE_COST;
}

/**
 * Estimate cost of a nested-loop join.
 *
 * @param {number} leftRows - Rows from left input
 * @param {number} rightRows - Rows from right input
 * @returns {number}
 */
export function estimateNLJCost(leftRows, rightRows) {
    return (leftRows * rightRows * CPU_TUPLE_COST) + (leftRows + rightRows) * CPU_TUPLE_COST;
}

/**
 * Estimate cost of a hash join (startup allocation + O(N + M) build and probe).
 *
 * @param {number} leftRows - Estimated rows from left input
 * @param {number} rightRows - Estimated rows from right input
 * @param {boolean} [swapBuildSide=false] - True when building hash table on left instead of right
 * @returns {number}
 */
export function estimateHashJoinCost(leftRows, rightRows, swapBuildSide = false) {
    const buildRows = swapBuildSide ? leftRows : rightRows;
    const probeRows = swapBuildSide ? rightRows : leftRows;
    return HASH_BUILD_STARTUP + (buildRows * HASH_BUILD_PER_ROW) + (probeRows * HASH_PROBE_PER_ROW);
}

/**
 * Estimate cost of a streaming sort-merge join over two already-ordered inputs.
 *
 * @param {number} leftRows - Estimated rows from left input
 * @param {number} rightRows - Estimated rows from right input
 * @returns {number}
 */
export function estimateMergeJoinCost(leftRows, rightRows) {
    return MERGE_JOIN_STARTUP + (leftRows + rightRows) * MERGE_JOIN_PER_ROW;
}

/**
 * Estimate combined cost of sorting any unordered input(s) plus streaming MergeJoin.
 *
 * @param {number} leftRows - Estimated rows from left input
 * @param {number} rightRows - Estimated rows from right input
 * @param {boolean} leftOrdered - Whether left input is already ordered on join keys
 * @param {boolean} rightOrdered - Whether right input is already ordered on join keys
 * @returns {number}
 */
export function estimateSortMergeJoinCost(leftRows, rightRows, leftOrdered, rightOrdered) {
    let sortCost = 0;
    if (!leftOrdered) {
        sortCost += SORT_MERGE_MATERIALIZE_STARTUP + estimateSortCost(leftRows);
    }
    if (!rightOrdered) {
        sortCost += SORT_MERGE_MATERIALIZE_STARTUP + estimateSortCost(rightRows);
    }
    return sortCost + estimateMergeJoinCost(leftRows, rightRows);
}

function _collectLeafScanNodes(node, out = []) {
    if (!node) return out;
    if (node.tableName && (!node.children || node.children.length === 0)) {
        out.push(node);
        return out;
    }
    for (const child of node.children || []) {
        _collectLeafScanNodes(child, out);
    }
    return out;
}

function _matchLeafForColumn(expr, leafNodes) {
    const colLower = expr.column.toLowerCase();
    if (expr.table) {
        const tblLower = expr.table.toLowerCase();
        const schemaLower = expr.schema ? expr.schema.toLowerCase() : null;
        for (const leaf of leafNodes) {
            const leafSchema = (leaf.tableDescriptor?.schema ?? 'public').toLowerCase();
            if (schemaLower && leafSchema !== schemaLower) continue;
            const aliasLower = leaf.alias?.toLowerCase();
            const tableLower = leaf.tableName?.toLowerCase();
            if (aliasLower === tblLower || tableLower === tblLower) {
                return leaf;
            }
        }
        return null;
    }
    for (const leaf of leafNodes) {
        const cols = leaf.tableDescriptor?.columns;
        if (Array.isArray(cols) && cols.some(c => c.name?.toLowerCase() === colLower)) {
            return leaf;
        }
    }
    return null;
}

function _lookupColumnDistinctStats(expr, leafNodes, catalog) {
    if (!expr || expr.type !== 'BoundColumn' || !expr.column || !catalog || leafNodes.length === 0) {
        return null;
    }
    const leaf = _matchLeafForColumn(expr, leafNodes);
    if (!leaf) return null;

    const td = leaf.tableDescriptor;
    const schemaName = td?.schema ?? 'public';
    const tableName = td?.name ?? leaf.tableName;
    if (!tableName) return null;

    const colName = expr.column.toLowerCase();
    const statsKey = `${schemaName}.${tableName}`;
    const colStats = catalog.getColumnStats?.(statsKey)?.get(colName);
    if (colStats && typeof colStats.nDistinct === 'number' && colStats.nDistinct > 0) {
        return { nDistinct: colStats.nDistinct, nullFrac: colStats.nullFrac || 0 };
    }

    const pkCols = typeof td?.getPrimaryKeyColumns === 'function'
        ? td.getPrimaryKeyColumns()
        : (td?.primaryKey ? [td.primaryKey] : []);
    const isSinglePk = pkCols.length === 1 && pkCols[0].toLowerCase() === colName;
    const hasUniqueIndex = !isSinglePk && (catalog.getIndexesForTable?.(tableName, schemaName) || []).some(
        idx => idx.unique && Array.isArray(idx.columns) && idx.columns.length === 1 && idx.columns[0].toLowerCase() === colName
    );
    if (isSinglePk || hasUniqueIndex) {
        const rowCount = catalog.getRowCount?.(statsKey) ?? 0;
        return { nDistinct: Math.max(1, rowCount), nullFrac: 0 };
    }

    return null;
}

function _countAndConjuncts(expr) {
    if (!expr) return 0;
    if (expr.type === 'BoundBinaryExpression' && expr.operator === 'AND') {
        return _countAndConjuncts(expr.left) + _countAndConjuncts(expr.right);
    }
    return 1;
}

/**
 * Estimate output row cardinality of joining two subtrees using System R / Selinger
 * join selectivity formulas backed by column `nDistinct` / `nullFrac` stats and PK uniqueness.
 *
 * @param {Object} params
 * @param {number} params.leftRows - Estimated rows from left input
 * @param {number} params.rightRows - Estimated rows from right input
 * @param {Array<Object>} [params.leftKeys=[]] - Bound equi-join key expressions on left input
 * @param {Array<Object>} [params.rightKeys=[]] - Bound equi-join key expressions on right input
 * @param {Object|null} [params.residualCondition=null] - Remaining non-equi join predicate
 * @param {boolean} [params.hasJoinCondition=false] - Whether any join predicate is present
 * @param {Object|null} [params.leftNode=null] - Left physical plan subtree
 * @param {Object|null} [params.rightNode=null] - Right physical plan subtree
 * @param {Object|null} [params.catalog=null] - Catalog instance for statistics lookup
 * @returns {number}
 */
export function estimateJoinRows({
    leftRows,
    rightRows,
    leftKeys = [],
    rightKeys = [],
    residualCondition = null,
    hasJoinCondition = false,
    leftNode = null,
    rightNode = null,
    catalog = null
}) {
    if (!Number.isFinite(leftRows) || !Number.isFinite(rightRows) || leftRows <= 0 || rightRows <= 0) {
        return 0;
    }

    const cartesian = leftRows * rightRows;
    if (!hasJoinCondition && leftKeys.length === 0 && !residualCondition) {
        return cartesian;
    }

    if (leftKeys.length > 0) {
        const leftLeaves = _collectLeafScanNodes(leftNode);
        const rightLeaves = _collectLeafScanNodes(rightNode);
        let combinedSel = 1.0;

        for (let i = 0; i < leftKeys.length; i++) {
            const leftStats = _lookupColumnDistinctStats(leftKeys[i], leftLeaves, catalog);
            const rightStats = _lookupColumnDistinctStats(rightKeys[i], rightLeaves, catalog);

            let pairSel;
            if (leftStats && rightStats) {
                pairSel = ((1 - leftStats.nullFrac) * (1 - rightStats.nullFrac)) /
                    Math.max(leftStats.nDistinct, rightStats.nDistinct, 1);
            } else if (leftStats) {
                pairSel = (1 - leftStats.nullFrac) / Math.max(leftStats.nDistinct, 1);
            } else if (rightStats) {
                pairSel = (1 - rightStats.nullFrac) / Math.max(rightStats.nDistinct, 1);
            } else {
                pairSel = Math.max(0.001, Math.min(1.0, 1 / Math.max(leftRows, rightRows, 1)));
            }
            combinedSel *= pairSel;
        }

        if (residualCondition) {
            const residualCount = _countAndConjuncts(residualCondition);
            combinedSel *= 0.33 ** residualCount;
        }

        return Math.max(1, Math.min(cartesian, cartesian * combinedSel));
    }

    const nonEquiCount = Math.max(1, _countAndConjuncts(residualCondition));
    return Math.max(1, cartesian * (0.33 ** nonEquiCount));
}

/**
 * Recursively annotate a physical plan tree with estimated costs.
 * Each node receives an `estimatedCost` property representing the
 * cumulative cost of that node and all its descendants.
 *
 * @param {Object} physicalNode - Root of the physical plan tree
 * @param {Object} catalog - Catalog instance for statistics access
 * @param {Function} classifyFn - Optimizer.classifyPredicate bound method
 */
export function annotateCosts(physicalNode, catalog, classifyFn, visited = new WeakSet()) {
    if (!physicalNode || visited.has(physicalNode)) return;
    visited.add(physicalNode);

    for (const child of physicalNode.children || []) {
        if (child) {
            annotateCosts(child, catalog, classifyFn, visited);
        }
    }

    const childCost = (physicalNode.children || []).reduce(
        (sum, c) => sum + (c?.estimatedCost || 0), 0
    );

    let ownCost = 0;

    switch (physicalNode.type) {
        case 'PhysicalSeqScan': {
            const schemaName = physicalNode.tableDescriptor?.schema ?? 'public';
            const rowCount = catalog.getRowCount(`${schemaName}.${physicalNode.tableName}`);
            ownCost = estimateSeqScanCost(rowCount);
            break;
        }
        case 'PhysicalVirtualScan': {
            const rowCount = _estimateVirtualRows(physicalNode, catalog);
            ownCost = rowCount * CPU_TUPLE_COST;
            break;
        }
        case 'PhysicalDerivedScan': {
            if (physicalNode.subqueryPlan) {
                annotateCosts(physicalNode.subqueryPlan, catalog, classifyFn, visited);
                ownCost = (physicalNode.subqueryPlan.estimatedCost || 0) + CPU_TUPLE_COST;
            } else {
                ownCost = 10 * CPU_TUPLE_COST;
            }
            break;
        }
        case 'PhysicalTableFunctionScan': {
            ownCost = 10 * CPU_TUPLE_COST;
            break;
        }
        case 'PhysicalIndexScan': {
            const schemaName = physicalNode.tableDescriptor?.schema ?? 'public';
            const rowCount = catalog.getRowCount(`${schemaName}.${physicalNode.tableName}`);
            const selectivity = physicalNode.estimatedSelectivity ?? 0.1;
            ownCost = estimateIndexScanCost(rowCount, selectivity, Boolean(physicalNode.indexOnly));
            break;
        }
        case 'PhysicalPkScan': {
            const schemaName = physicalNode.tableDescriptor?.schema ?? 'public';
            const rowCount = catalog.getRowCount(`${schemaName}.${physicalNode.tableName}`);
            const isExactIn = Boolean(physicalNode.scanBounds?.isInScan && physicalNode.scanBounds?.inFullExact);
            const exactMatch = Boolean(physicalNode.scanBounds?.exactMatch || isExactIn);
            const probeCount = isExactIn ? (physicalNode.scanBounds.inValues?.length || 1) : 1;
            const selectivity = physicalNode.estimatedSelectivity ?? (exactMatch ? 0.1 : 0.33);
            ownCost = estimatePkScanCost(rowCount, selectivity, exactMatch, probeCount);
            break;
        }
        case 'PhysicalBitmapOrScan': {
            const schemaName = physicalNode.tableDescriptor?.schema ?? 'public';
            const rowCount = catalog.getRowCount(`${schemaName}.${physicalNode.tableName}`);
            let branchCost = 0;
            for (const branch of physicalNode.branchScans || []) {
                annotateCosts(branch, catalog, classifyFn, visited);
                branchCost += Math.max(0, branch.estimatedCost || 0);
            }
            const estimatedRows = rowCount * (physicalNode.estimatedSelectivity ?? 0.25);
            ownCost = branchCost + (estimatedRows * CPU_OPERATOR_COST * 2);
            break;
        }
        case 'PhysicalFilter': {
            const inputRows = estimateInputRows(physicalNode.children[0], catalog);
            ownCost = estimateFilterCost(inputRows);
            break;
        }
        case 'PhysicalSort': {
            const inputRows = estimateInputRows(physicalNode.children[0], catalog);
            ownCost = estimateSortCost(inputRows);
            break;
        }
        case 'PhysicalNestedLoopJoin': {
            const leftRows = estimateInputRows(physicalNode.children[0], catalog);
            const rightRows = estimateInputRows(physicalNode.children[1], catalog);
            ownCost = estimateNLJCost(leftRows, rightRows);
            break;
        }
        case 'PhysicalHashJoin': {
            const leftRows = estimateInputRows(physicalNode.children[0], catalog);
            const rightRows = estimateInputRows(physicalNode.children[1], catalog);
            ownCost = estimateHashJoinCost(leftRows, rightRows, physicalNode.swapBuildSide);
            break;
        }
        case 'PhysicalHashSemiJoin': {
            const leftRows = estimateInputRows(physicalNode.children[0], catalog);
            const rightRows = estimateInputRows(physicalNode.children[1], catalog);
            if (!physicalNode.useProjectedRightKey && (!physicalNode.leftKeys || physicalNode.leftKeys.length === 0)) {
                ownCost = CPU_TUPLE_COST + (leftRows * CPU_TUPLE_COST);
            } else {
                ownCost = estimateHashJoinCost(leftRows, rightRows, false);
            }
            break;
        }
        case 'PhysicalHashAntiJoin': {
            const leftRows = estimateInputRows(physicalNode.children[0], catalog);
            const rightRows = estimateInputRows(physicalNode.children[1], catalog);
            if (physicalNode.antiJoinMode === 'NOT_EXISTS' && (!physicalNode.leftKeys || physicalNode.leftKeys.length === 0)) {
                ownCost = CPU_TUPLE_COST + (leftRows * CPU_TUPLE_COST);
            } else {
                ownCost = estimateHashJoinCost(leftRows, rightRows, false);
            }
            break;
        }
        case 'PhysicalMergeJoin': {
            const leftRows = estimateInputRows(physicalNode.children[0], catalog);
            const rightRows = estimateInputRows(physicalNode.children[1], catalog);
            ownCost = estimateMergeJoinCost(leftRows, rightRows);
            break;
        }
        case 'PhysicalDistinct': {
            const inputRows = estimateInputRows(physicalNode.children[0], catalog);
            ownCost = HASH_BUILD_STARTUP + (inputRows * HASH_BUILD_PER_ROW);
            break;
        }
        case 'PhysicalDistinctOn': {
            const inputRows = estimateInputRows(physicalNode.children[0], catalog);
            // Streaming O(1)-memory deduplication over ordered input incurs per-row key comparison cost.
            ownCost = inputRows * CPU_OPERATOR_COST * Math.max(1, physicalNode.distinctOnExpressions?.length || 1);
            break;
        }
        case 'PhysicalProject':
        case 'PhysicalLimit':
        case 'PhysicalAggregate':
        case 'PhysicalLockRows':
        case 'PhysicalUpdate':
        case 'PhysicalDelete': {
            const inputRows = estimateInputRows(physicalNode.children[0], catalog);
            ownCost = inputRows * CPU_OPERATOR_COST;
            break;
        }
        case 'PhysicalWindowAgg': {
            const inputRows = physicalNode.children[0] ? estimateInputRows(physicalNode.children[0], catalog) : 1;
            const winCount = Math.max(1, physicalNode.windowSpecs?.length || 1);
            ownCost = inputRows * (CPU_OPERATOR_COST * winCount + CPU_TUPLE_COST);
            break;
        }
        default:
            break;
    }

    physicalNode.estimatedCost = childCost + ownCost;
}

/**
 * Rough row-count estimate for a physical node, used during join selection and cost annotation.
 *
 * @param {Object} node - Physical plan node
 * @param {Object} catalog - Catalog instance
 * @returns {number}
 */
export function estimateInputRows(node, catalog) {
    if (!node || !catalog) return 0;
    if (typeof node.estimatedRows === 'number' && Number.isFinite(node.estimatedRows)) {
        return node.estimatedRows;
    }
    if (node.type === 'PhysicalSeqScan') {
        const schemaName = node.tableDescriptor?.schema ?? 'public';
        return catalog.getRowCount(`${schemaName}.${node.tableName}`);
    }
    if (node.type === 'PhysicalIndexScan') {
        const schemaName = node.tableDescriptor?.schema ?? 'public';
        const rowCount = catalog.getRowCount(`${schemaName}.${node.tableName}`);
        return rowCount * (node.estimatedSelectivity ?? 0.1);
    }
    if (node.type === 'PhysicalPkScan') {
        if (node.scanBounds?.exactMatch) {
            return 1;
        }
        if (node.scanBounds?.isInScan && node.scanBounds?.inFullExact) {
            const schemaName = node.tableDescriptor?.schema ?? 'public';
            const rowCount = catalog.getRowCount(`${schemaName}.${node.tableName}`);
            const probeCount = node.scanBounds.inValues?.length || 1;
            return rowCount > 0 ? Math.min(rowCount, probeCount) : probeCount;
        }
        const schemaName = node.tableDescriptor?.schema ?? 'public';
        const rowCount = catalog.getRowCount(`${schemaName}.${node.tableName}`);
        return rowCount * (node.estimatedSelectivity ?? 0.33);
    }
    if (node.type === 'PhysicalBitmapOrScan') {
        const schemaName = node.tableDescriptor?.schema ?? 'public';
        const rowCount = catalog.getRowCount(`${schemaName}.${node.tableName}`);
        return rowCount * (node.estimatedSelectivity ?? 0.25);
    }
    if (node.type === 'PhysicalVirtualScan') {
        return _estimateVirtualRows(node, catalog);
    }
    // Filters reduce rows; conservative 33% passthrough
    if (node.type === 'PhysicalFilter') {
        return estimateInputRows(node.children[0], catalog) * 0.33;
    }
    if (node.type === 'PhysicalDistinct' || node.type === 'PhysicalDistinctOn') {
        const inputRows = estimateInputRows(node.children[0], catalog);
        return inputRows > 0 ? Math.max(1, inputRows * 0.5) : 0;
    }
    if (node.type === 'PhysicalHashSemiJoin' || node.type === 'PhysicalHashAntiJoin') {
        const leftRows = estimateInputRows(node.children[0], catalog);
        return leftRows > 0 ? Math.max(1, leftRows * 0.5) : 0;
    }
    // Pass-through nodes
    if (node.children && node.children.length > 0) {
        return estimateInputRows(node.children[0], catalog);
    }
    return 0;
}

/**
 * Estimate row count for a virtual system table scan.
 * @param {Object} node - PhysicalVirtualScan node
 * @param {Object} catalog - Catalog instance
 * @returns {number}
 */
function _estimateVirtualRows(node, catalog) {
    if (!catalog) return 10;
    const schemaCount = catalog.schemas?.size || 3;
    let tableCount = 0;
    for (const s of catalog.schemas?.values() || []) {
        tableCount += s.tables?.size || 0;
    }
    if (node.tableName === 'pg_namespace' || node.tableName === 'schemata') return schemaCount;
    if (node.tableName === 'pg_attribute' || node.tableName === 'columns') return tableCount * 5;
    if (node.tableName === 'pg_index') return catalog.indexes?.size || 1;
    if (node.tableName === 'pg_type') return 15;
    return tableCount;
}
