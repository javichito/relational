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
    PhysicalIndexScan
} from '../physical-plan/index.js';

import {
    estimateSeqScanCost,
    estimateIndexScanCost,
    estimateFilterCost
} from './CostModel.js';

import { estimatePredicateSelectivity } from './SelectivityEstimator.js';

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

    // Candidate 2..N: IndexScan for each applicable index
    if (!hasTopLevelOrFn(condition)) {
        const predicates = extractPredicatesFn(condition);
        if (predicates.length > 0) {
            const indexes = catalog.getIndexesForTable(tableName, schemaName);
            for (const indexDesc of (indexes || [])) {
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

    // Prefer unique index matches when costs are very close
    candidates.sort((a, b) => {
        const costDiff = a.cost - b.cost;
        if (Math.abs(costDiff) < 0.001 && b.isUnique && !a.isUnique) return 1;
        if (Math.abs(costDiff) < 0.001 && a.isUnique && !b.isUnique) return -1;
        return costDiff;
    });

    return candidates;
}
