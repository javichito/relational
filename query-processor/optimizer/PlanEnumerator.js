/**
 * Generates alternative physical plans for filter+scan combinations.
 *
 * For each LogicalFilter → LogicalScan subtree, the enumerator produces:
 *  1. A SeqScan + Filter baseline
 *  2. An IndexScan (+ optional residual filter) for every applicable index
 *
 * The caller (Optimizer) picks the lowest-cost candidate.
 */

import {
    PhysicalSeqScan,
    PhysicalFilter,
    PhysicalIndexScan,
    PhysicalPkScan
} from '../physical-plan/index.js';

import {
    estimateSeqScanCost,
    estimateIndexScanCost,
    estimatePkScanCost,
    estimateFilterCost
} from './CostModel.js';

import { estimatePredicateSelectivity } from './SelectivityEstimator.js';

const ORDER_PRESERVING_COMPOSITE_PK_TYPES = new Set([
    'SMALLINT',
    'INTEGER',
    'INT',
    'BIGINT',
    'TEXT',
    'VARCHAR',
    'CHAR',
    'NUMERIC',
    'DECIMAL',
    'REAL',
    'FLOAT4',
    'DOUBLE PRECISION',
    'DOUBLE',
    'FLOAT',
    'FLOAT8',
    'BOOLEAN',
    'BOOL',
    'DATE',
    'TIME',
    'TIMESTAMP',
    'TIMESTAMPTZ'
]);
const ORDER_PRESERVING_PK_TYPES = ORDER_PRESERVING_COMPOSITE_PK_TYPES;

/**
 * Converts a predicate bound value (either a literal or a `BoundParameter` AST node)
 * into a value or `{ __isBoundParameter: true, index, dataType }` marker for `PhysicalPkScan`.
 * @param {*} val - Bound value from `matchIndexToPredicates`
 * @returns {*}
 */
function toPkScanBoundValue(val) {
    if (val === null || val === undefined) {
        return null;
    }
    if (typeof val === 'object' && (val.type === 'BoundParameter' || val.type === 'PARAMETER')) {
        return {
            __isBoundParameter: true,
            type: 'BoundParameter',
            index: val.index,
            dataType: val.dataType
        };
    }
    return val;
}

/**
 * @typedef {Object} PlanCandidate
 * @property {import('../physical-plan/index.js').PhysicalNode} node - Root of the physical subtree
 * @property {number} cost - Estimated total cost
 */

/**
 * Enumerate physical plan candidates for a filter sitting on top of a scan.
 *
 * @param {Object} condition - The filter condition (bound expression)
 * @param {Object} scanNode - The LogicalScan node
 * @param {Object} catalog - Catalog instance for statistics and index lookup
 * @param {Function} matchIndexFn - Optimizer.matchIndexToPredicates bound
 * @param {Function} extractPredicatesFn - Optimizer.extractPredicates bound
 * @param {Function} buildResidualFn - Optimizer.buildResidualCondition bound
 * @param {Function} hasTopLevelOrFn - Optimizer.hasTopLevelOr bound
 * @param {Function} classifyFn - Optimizer.classifyPredicate bound
 * @returns {PlanCandidate[]} Array of plan candidates sorted ascending by cost
 */
export function enumerateFilterScanPlans(
    condition, scanNode, catalog,
    matchIndexFn, extractPredicatesFn, buildResidualFn, hasTopLevelOrFn, _classifyFn
) {
    const tableName = scanNode.tableName;
    const schemaName = scanNode.tableDescriptor?.schema ?? 'public';
    const statsKey = `${schemaName}.${tableName}`;
    const rowCount = catalog.getRowCount(statsKey);
    const colStatsMap = catalog.getColumnStats(statsKey);
    const candidates = [];

    // Candidate 1: SeqScan + Filter (always available)
    const seqScan = new PhysicalSeqScan(scanNode.tableName, scanNode.alias, scanNode.tableDescriptor);
    const seqScanWithFilter = new PhysicalFilter(seqScan, condition);
    const seqCost = estimateSeqScanCost(rowCount) + estimateFilterCost(rowCount);
    candidates.push({ node: seqScanWithFilter, cost: seqCost });

    // Candidate 2..N: PkScan and IndexScan for applicable primary key / secondary indexes
    if (!hasTopLevelOrFn(condition)) {
        const predicates = extractPredicatesFn(condition);
        if (predicates.length > 0) {
            const pkColNames = (!scanNode.tableDescriptor?.hasUncommittedPk && typeof scanNode.tableDescriptor?.getPrimaryKeyColumns === 'function')
                ? scanNode.tableDescriptor.getPrimaryKeyColumns()
                : ((!scanNode.tableDescriptor?.hasUncommittedPk && scanNode.tableDescriptor?.primaryKey) ? [scanNode.tableDescriptor.primaryKey] : []);
            const pkColDefs = pkColNames
                .map(name => scanNode.tableDescriptor?.columns?.find(c => c.name.toLowerCase() === name.toLowerCase()))
                .filter(Boolean);

            if (pkColDefs.length > 0 && pkColDefs.length === pkColNames.length) {
                const syntheticPkDesc = {
                    name: '__pk__',
                    columns: pkColDefs.map(c => c.name),
                    unique: true
                };
                const pkMatch = matchIndexFn(syntheticPkDesc, predicates, scanNode.tableDescriptor);
                if (pkMatch) {
                    const isExact = Boolean(pkMatch.scanBounds.exactMatch);
                    const eqCount = pkMatch.scanBounds.eqCount ?? 0;
                    const hasRange = !isExact && (
                        pkMatch.scanBounds.startValues.length > eqCount ||
                        pkMatch.scanBounds.endValues.length > eqCount
                    );
                    const rangeColDef = hasRange ? pkColDefs[eqCount] : null;
                    const allowedOrderTypes = pkColDefs.length === 1
                        ? ORDER_PRESERVING_PK_TYPES
                        : ORDER_PRESERVING_COMPOSITE_PK_TYPES;
                    const supportsRange = !rangeColDef ||
                        allowedOrderTypes.has((rangeColDef.dataType || 'TEXT').toUpperCase());

                    if (isExact || supportsRange) {
                        let pkSelectivity = 1.0;
                        for (const coveredPred of pkMatch.coveredPredicates) {
                            pkSelectivity *= estimatePredicateSelectivity(coveredPred, colStatsMap);
                        }

                        const startValues = pkMatch.scanBounds.startValues.map(toPkScanBoundValue);
                        const endValues = pkMatch.scanBounds.endValues.map(toPkScanBoundValue);

                        const pkScanBounds = isExact
                            ? {
                                exactMatch: true,
                                eqCount: pkColDefs.length,
                                values: startValues,
                                startValues,
                                endValues,
                                startInclusive: true,
                                endInclusive: true
                            }
                            : {
                                exactMatch: false,
                                eqCount,
                                values: null,
                                startValues,
                                endValues,
                                startInclusive: pkMatch.scanBounds.startInclusive,
                                endInclusive: pkMatch.scanBounds.endInclusive
                            };

                        const pkScan = new PhysicalPkScan(
                            scanNode.tableName,
                            scanNode.alias,
                            scanNode.tableDescriptor,
                            pkColDefs,
                            pkScanBounds
                        );
                        pkScan.estimatedSelectivity = pkSelectivity;

                        // Both exact equality and prefix/range predicates on a primary key are fully
                        // enforced by PhysicalPkScan's key bounds (primary keys are never NULL).
                        const residualCondition = buildResidualFn(condition, pkMatch.coveredPredicates);
                        const effectiveRowCount = rowCount > 0 ? rowCount : 1;
                        const pkCost = estimatePkScanCost(effectiveRowCount, pkSelectivity, isExact);

                        let candidateNode;
                        let totalCost = pkCost;

                        if (residualCondition) {
                            candidateNode = new PhysicalFilter(pkScan, residualCondition);
                            totalCost += estimateFilterCost(
                                isExact ? 1 : effectiveRowCount * pkSelectivity
                            );
                        } else {
                            candidateNode = pkScan;
                        }

                        // Ensure PhysicalPkScan wins against SeqScan even when rowCount === 0 on a newly created table
                        if (rowCount === 0) {
                            totalCost = -0.01;
                        }

                        candidates.push({
                            node: candidateNode,
                            cost: totalCost,
                            isUnique: isExact,
                            isPrimaryKey: true
                        });
                    }
                }
            }

            const indexes = (catalog.getIndexesForTable(tableName, schemaName) || [])
                .filter(idx => !idx.isUncommitted);
            for (const indexDesc of indexes) {
                const match = matchIndexFn(indexDesc, predicates, scanNode.tableDescriptor);
                if (!match) continue;

                // Selectivity from all predicates this index covers (EQ + range)
                let indexSelectivity = 1.0;
                for (const coveredPred of match.coveredPredicates) {
                    indexSelectivity *= estimatePredicateSelectivity(coveredPred, colStatsMap);
                }

                const indexScan = new PhysicalIndexScan(
                    scanNode.tableName, scanNode.alias, scanNode.tableDescriptor,
                    match.indexDescriptor, match.scanBounds
                );
                indexScan.estimatedSelectivity = indexSelectivity;

                const residualCondition = buildResidualFn(condition, match.exactPredicates);
                const idxCost = estimateIndexScanCost(rowCount, indexSelectivity);

                let candidateNode;
                let totalCost = idxCost;

                if (residualCondition) {
                    candidateNode = new PhysicalFilter(indexScan, residualCondition);
                    totalCost += estimateFilterCost(rowCount * indexSelectivity);
                } else {
                    candidateNode = indexScan;
                }

                candidates.push({
                    node: candidateNode,
                    cost: totalCost,
                    isUnique: match.isUnique
                });
            }
        }
    }

    // Prefer primary key scans and unique index matches when costs are very close
    candidates.sort((a, b) => {
        const costDiff = a.cost - b.cost;
        if (Math.abs(costDiff) < 0.001) {
            if (a.isPrimaryKey && !b.isPrimaryKey) return -1;
            if (b.isPrimaryKey && !a.isPrimaryKey) return 1;
            if (b.isUnique && !a.isUnique) return 1;
            if (a.isUnique && !b.isUnique) return -1;
        }
        return costDiff;
    });

    return candidates;
}
