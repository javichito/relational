/**
 * Generates alternative physical plans for filter+scan combinations.
 *
 * For each LogicalFilter → LogicalScan subtree, the enumerator produces:
 *  1. A SeqScan + Filter baseline
 *  2. A PkScan (+ optional residual filter) when primary key bounds apply
 *  3. An IndexScan / Index Only Scan (+ optional residual filter) for every applicable index
 *  4. A BitmapOrScan for indexable OR disjunctions
 *
 * The caller (Optimizer) picks the lowest-cost candidate.
 */

import {
    PhysicalSeqScan,
    PhysicalFilter,
    PhysicalIndexScan,
    PhysicalBitmapOrScan,
    PhysicalPkScan
} from '../physical-plan/index.js';

import {
    estimateSeqScanCost,
    estimateIndexScanCost,
    estimatePkScanCost,
    estimateFilterCost,
    estimateSortCost,
    CPU_OPERATOR_COST
} from './CostModel.js';

import { estimatePredicateSelectivity } from './SelectivityEstimator.js';
import { combineConjuncts, containsVolatileFunction } from './PredicatePushdown.js';
import { canIndexServeOnly } from '../../storage/lsm/SecondaryIndex.js';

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
const MAX_BITMAP_OR_DEPTH = 2;
const MAX_BITMAP_OR_BRANCHES = 64;

function splitOrDisjuncts(expr, out = []) {
    if (!expr) return out;
    if (expr.type === 'BoundBinaryExpression' && expr.operator === 'OR') {
        splitOrDisjuncts(expr.left, out);
        splitOrDisjuncts(expr.right, out);
    } else {
        out.push(expr);
    }
    return out;
}

function splitAndConjuncts(expr, out = []) {
    if (!expr) return out;
    if (expr.type === 'BoundBinaryExpression' && expr.operator === 'AND') {
        splitAndConjuncts(expr.left, out);
        splitAndConjuncts(expr.right, out);
    } else {
        out.push(expr);
    }
    return out;
}

/**
 * Collects column names referenced inside a residual filter expression.
 * Returns `false` if the expression contains a subquery, star, or unknown AST node.
 *
 * @param {Object|null} expr
 * @param {Set<string>} outCols
 * @returns {boolean}
 */
function collectResidualExprColumns(expr, outCols) {
    if (!expr || typeof expr !== 'object') return true;
    switch (expr.type) {
        case 'BoundLiteral':
        case 'BoundParameter':
            return true;
        case 'BoundColumn':
            if ((expr.outerLevel || 0) === 0 && expr.column) {
                outCols.add(expr.column.toLowerCase());
            }
            return true;
        case 'BoundBinaryExpression':
            return collectResidualExprColumns(expr.left, outCols) &&
                collectResidualExprColumns(expr.right, outCols);
        case 'BoundUnaryExpression':
            return collectResidualExprColumns(expr.operand || expr.right, outCols);
        case 'BoundFunction':
        case 'BoundFunctionCall':
            return (expr.args || expr.arguments || []).every(a => collectResidualExprColumns(a, outCols)) &&
                (!Array.isArray(expr.orderBy) || expr.orderBy.every(o => collectResidualExprColumns(o?.expression, outCols))) &&
                (!expr.filter || collectResidualExprColumns(expr.filter, outCols));
        case 'BoundCastExpression':
            return collectResidualExprColumns(expr.expression, outCols);
        case 'BoundAtTimeZoneExpression':
            return collectResidualExprColumns(expr.expression, outCols) &&
                collectResidualExprColumns(expr.timezone, outCols);
        case 'BoundCoalesceExpression':
            return (expr.arguments || []).every(a => collectResidualExprColumns(a, outCols));
        case 'BoundNullIfExpression':
            return collectResidualExprColumns(expr.left, outCols) &&
                collectResidualExprColumns(expr.right, outCols);
        case 'BoundCaseExpression':
            return collectResidualExprColumns(expr.baseExpression, outCols) &&
                (expr.cases || []).every(c =>
                    collectResidualExprColumns(c.condition, outCols) &&
                    collectResidualExprColumns(c.result, outCols)
                ) &&
                collectResidualExprColumns(expr.elseResult, outCols);
        case 'BoundBetweenExpression':
            return collectResidualExprColumns(expr.left, outCols) &&
                collectResidualExprColumns(expr.lowerBound, outCols) &&
                collectResidualExprColumns(expr.upperBound, outCols);
        case 'BoundIsNullExpression':
        case 'BoundIsBooleanTestExpression':
            return collectResidualExprColumns(expr.left, outCols);
        case 'BoundIsDistinctFromExpression':
            return collectResidualExprColumns(expr.left, outCols) &&
                collectResidualExprColumns(expr.right, outCols);
        case 'BoundInListExpression':
            return collectResidualExprColumns(expr.left, outCols) &&
                (expr.values || []).every(v => collectResidualExprColumns(v, outCols));
        case 'BoundArrayQuantifiedExpression':
            return collectResidualExprColumns(expr.left, outCols) &&
                collectResidualExprColumns(expr.arrayExpr, outCols);
        case 'BoundArrayLiteral':
            return (expr.elements || []).every(el => collectResidualExprColumns(el, outCols));
        case 'BoundSubscriptExpression':
            return collectResidualExprColumns(expr.target, outCols) &&
                collectResidualExprColumns(expr.index, outCols);
        case 'BoundLikeExpression':
            return collectResidualExprColumns(expr.left || expr.expression, outCols) &&
                collectResidualExprColumns(expr.right || expr.pattern, outCols);
        default:
            return false;
    }
}

/**
 * Checks whether an index scan can run as an Index-Only Scan covering all output
 * and residual-filter columns without primary LSM heap fetches.
 *
 * @param {Object} indexDesc
 * @param {Object} tableDescriptor
 * @param {Set<string>|null} requiredColumns
 * @param {Object|null} residualCondition
 * @returns {boolean}
 */
export function canUseIndexOnlyScan(indexDesc, tableDescriptor, requiredColumns, residualCondition) {
    if (requiredColumns === null || requiredColumns === undefined) {
        return false;
    }
    const allNeeded = new Set(requiredColumns);
    if (residualCondition) {
        if (!collectResidualExprColumns(residualCondition, allNeeded)) {
            return false;
        }
    }
    return canIndexServeOnly(indexDesc, tableDescriptor, allNeeded);
}

function getUnderlyingScanNode(physicalNode) {
    let cur = physicalNode;
    while (cur && cur.type === 'PhysicalFilter') {
        cur = cur.children[0];
    }
    return cur;
}

function isIndexBackedCandidate(candidate) {
    const scan = getUnderlyingScanNode(candidate?.node);
    return Boolean(
        scan &&
        (scan.type === 'PhysicalPkScan' || scan.type === 'PhysicalIndexScan' || scan.type === 'PhysicalBitmapOrScan')
    );
}

function getCandidateSelectivity(candidate) {
    const scan = getUnderlyingScanNode(candidate?.node);
    return scan?.estimatedSelectivity ?? 0.25;
}

/**
 * Attempts to construct a cost-estimated PhysicalBitmapOrScan candidate for an OR disjunction
 * (with optional trailing AND residual predicate) when every disjunct branch can use an index.
 */
function buildBitmapOrCandidate(
    orCondition, residualAndCondition, scanNode, catalog, rowCount,
    matchIndexFn, extractPredicatesFn, buildResidualFn, hasTopLevelOrFn, classifyFn, depth,
    requiredColumns
) {
    if (depth > MAX_BITMAP_OR_DEPTH || containsVolatileFunction(orCondition)) return null;

    const branches = splitOrDisjuncts(orCondition);
    if (branches.length < 2 || branches.length > MAX_BITMAP_OR_BRANCHES) {
        return null;
    }

    let branchReqCols = requiredColumns;
    if (branchReqCols !== null && branchReqCols !== undefined && residualAndCondition) {
        const extended = new Set(branchReqCols);
        branchReqCols = collectResidualExprColumns(residualAndCondition, extended) ? extended : null;
    }

    const branchNodes = [];
    let branchCostSum = 0;
    let combinedSelectivity = 0;

    for (const branchExpr of branches) {
        const branchCandidates = enumerateFilterScanPlans(
            branchExpr,
            scanNode,
            catalog,
            matchIndexFn,
            extractPredicatesFn,
            buildResidualFn,
            hasTopLevelOrFn,
            classifyFn,
            depth + 1,
            branchReqCols
        );
        const bestIndexed = branchCandidates.find(isIndexBackedCandidate);
        if (!bestIndexed) {
            return null;
        }
        branchNodes.push(bestIndexed.node);
        branchCostSum += Math.max(0, bestIndexed.cost);
        combinedSelectivity += getCandidateSelectivity(bestIndexed);
    }

    const clampedSelectivity = Math.min(1.0, combinedSelectivity);
    const effectiveRows = rowCount > 0 ? rowCount : 1;
    const dedupRows = effectiveRows * clampedSelectivity;

    const bitmapOrNode = new PhysicalBitmapOrScan(
        scanNode.tableName,
        scanNode.alias,
        scanNode.tableDescriptor,
        branchNodes
    );
    bitmapOrNode.estimatedSelectivity = clampedSelectivity;

    let totalCost = branchCostSum + (dedupRows * CPU_OPERATOR_COST * 2);
    let rootNode = bitmapOrNode;

    if (residualAndCondition) {
        rootNode = new PhysicalFilter(bitmapOrNode, residualAndCondition);
        totalCost += estimateFilterCost(dedupRows);
    }

    // Preserve empty-table index preference parity with PhysicalPkScan (-0.01) only when all branches were tiny
    if (rowCount === 0 && branchCostSum === 0) {
        totalCost = -0.005;
    }

    return {
        node: rootNode,
        cost: totalCost
    };
}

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
 * @param {number} [depth=0] - Recursion depth for BitmapOrScan enumeration
 * @param {Set<string>|null} [requiredColumns=null] - Required column names for Index-Only Scan detection
 * @returns {PlanCandidate[]} Array of plan candidates sorted ascending by cost
 */
export function enumerateFilterScanPlans(
    condition, scanNode, catalog,
    matchIndexFn, extractPredicatesFn, buildResidualFn, hasTopLevelOrFn, classifyFn,
    depth = 0,
    requiredColumns = null,
    desiredOrder = null,
    canSatisfyOrderFn = null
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

    // Candidate 2..N: PkScan and IndexScan for applicable primary key / secondary indexes, or BitmapOrScan for ORs
    if (hasTopLevelOrFn(condition)) {
        const bitmapOr = buildBitmapOrCandidate(
            condition,
            null,
            scanNode,
            catalog,
            rowCount,
            matchIndexFn,
            extractPredicatesFn,
            buildResidualFn,
            hasTopLevelOrFn,
            classifyFn,
            depth,
            requiredColumns
        );
        if (bitmapOr) {
            candidates.push(bitmapOr);
        }
    } else {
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
                    const isInScan = Boolean(pkMatch.scanBounds.isInScan);
                    const isExact = Boolean(pkMatch.scanBounds.exactMatch);
                    const eqCount = pkMatch.scanBounds.eqCount ?? 0;
                    const allowedOrderTypes = pkColDefs.length === 1
                        ? ORDER_PRESERVING_PK_TYPES
                        : ORDER_PRESERVING_COMPOSITE_PK_TYPES;

                    if (isInScan) {
                        const inFullExact = Boolean(pkMatch.scanBounds.inFullExact);
                        const inColDef = pkColDefs[eqCount];
                        const supportsIn = inFullExact ||
                            !inColDef ||
                            allowedOrderTypes.has((inColDef.dataType || 'TEXT').toUpperCase());

                        if (supportsIn) {
                            let pkSelectivity = 1.0;
                            for (const coveredPred of pkMatch.coveredPredicates) {
                                pkSelectivity *= estimatePredicateSelectivity(coveredPred, colStatsMap);
                            }

                            const prefixValues = (pkMatch.scanBounds.prefixValues || []).map(toPkScanBoundValue);
                            const inValues = (pkMatch.scanBounds.inValues || []).map(toPkScanBoundValue);

                            const pkScanBounds = {
                                isInScan: true,
                                exactMatch: false,
                                inFullExact,
                                eqCount,
                                prefixValues,
                                inValues
                            };

                            const pkScan = new PhysicalPkScan(
                                scanNode.tableName,
                                scanNode.alias,
                                scanNode.tableDescriptor,
                                pkColDefs,
                                pkScanBounds
                            );
                            pkScan.estimatedSelectivity = pkSelectivity;

                            const residualCondition = buildResidualFn(
                                condition,
                                pkMatch.pkExactPredicates || pkMatch.coveredPredicates
                            );
                            const effectiveRowCount = rowCount > 0 ? rowCount : 1;
                            const probeCount = inValues.length || 1;
                            const pkCost = estimatePkScanCost(effectiveRowCount, pkSelectivity, inFullExact, probeCount);

                            let candidateNode;
                            let totalCost = pkCost;

                            if (residualCondition) {
                                candidateNode = new PhysicalFilter(pkScan, residualCondition);
                                totalCost += estimateFilterCost(
                                    inFullExact ? Math.min(effectiveRowCount, probeCount) : effectiveRowCount * pkSelectivity
                                );
                            } else {
                                candidateNode = pkScan;
                            }

                            if (rowCount === 0) {
                                totalCost = -0.01;
                            }

                            candidates.push({
                                node: candidateNode,
                                cost: totalCost,
                                isUnique: false,
                                isPrimaryKey: true
                            });
                        }
                    } else {
                        const hasRange = !isExact && (
                            pkMatch.scanBounds.startValues.length > eqCount ||
                            pkMatch.scanBounds.endValues.length > eqCount
                        );
                        const rangeColDef = hasRange ? pkColDefs[eqCount] : null;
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

                            // Exact equality, BETWEEN, and comparison range predicates on a primary key are
                            // fully enforced by PhysicalPkScan's bounds, whereas LIKE_PREFIX keeps a residual LIKE filter.
                            const residualCondition = buildResidualFn(
                                condition,
                                pkMatch.pkExactPredicates || pkMatch.coveredPredicates
                            );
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
            }

            const indexes = (catalog.getIndexesForTable(tableName, schemaName) || [])
                .filter(idx => !idx.isUncommitted);
            for (const indexDesc of indexes) {
                const match = matchIndexFn(indexDesc, predicates, scanNode.tableDescriptor, condition);
                if (!match) continue;

                // Selectivity from all predicates this index covers (EQ + IS NULL + IN + BETWEEN + range + LIKE)
                let indexSelectivity = 1.0;
                for (const coveredPred of match.coveredPredicates) {
                    indexSelectivity *= estimatePredicateSelectivity(coveredPred, colStatsMap);
                }

                const residualCondition = buildResidualFn(condition, match.exactPredicates);
                const indexOnly = canUseIndexOnlyScan(
                    match.indexDescriptor,
                    scanNode.tableDescriptor,
                    requiredColumns,
                    residualCondition
                );

                const indexScan = new PhysicalIndexScan(
                    scanNode.tableName, scanNode.alias, scanNode.tableDescriptor,
                    match.indexDescriptor, match.scanBounds, indexOnly
                );
                indexScan.estimatedSelectivity = indexSelectivity;

                const idxCost = estimateIndexScanCost(rowCount, indexSelectivity, indexOnly);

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
                    isUnique: match.isUnique,
                    indexOnly
                });
            }
        }

        // Also check OR-inside-AND conjuncts (e.g. `(a = 10 OR b = 20) AND unindexed = 1`)
        const conjuncts = splitAndConjuncts(condition);
        for (let i = 0; i < conjuncts.length; i++) {
            const conj = conjuncts[i];
            if (!hasTopLevelOrFn(conj)) continue;
            const remainingConjuncts = conjuncts.filter((_, idx) => idx !== i);
            const residualAnd = combineConjuncts(remainingConjuncts);
            const bitmapOr = buildBitmapOrCandidate(
                conj,
                residualAnd,
                scanNode,
                catalog,
                rowCount,
                matchIndexFn,
                extractPredicatesFn,
                buildResidualFn,
                hasTopLevelOrFn,
                classifyFn,
                depth,
                requiredColumns
            );
            if (bitmapOr) {
                candidates.push(bitmapOr);
            }
        }
    }

    if (Array.isArray(desiredOrder) && desiredOrder.length > 0 && typeof canSatisfyOrderFn === 'function') {
        for (const cand of candidates) {
            const satisfies = canSatisfyOrderFn(cand.node, desiredOrder);
            cand.satisfiesOrder = satisfies;
            if (!satisfies) {
                const scan = getUnderlyingScanNode(cand.node);
                const estRows = scan?.type === 'PhysicalSeqScan'
                    ? rowCount
                    : Math.max(0, rowCount * (scan?.estimatedSelectivity ?? 0.1));
                cand.sortPenalty = Math.max(0.01, estimateSortCost(estRows));
                cand.cost += cand.sortPenalty;
            } else {
                cand.sortPenalty = 0;
            }
        }
    }

    // Prefer primary key scans, order-matching scans, index-only scans, and unique index matches when costs are very close
    candidates.sort((a, b) => {
        const costDiff = a.cost - b.cost;
        if (Math.abs(costDiff) < 0.001) {
            if (a.satisfiesOrder && !b.satisfiesOrder) return -1;
            if (b.satisfiesOrder && !a.satisfiesOrder) return 1;
            if (a.isPrimaryKey && !b.isPrimaryKey) return -1;
            if (b.isPrimaryKey && !a.isPrimaryKey) return 1;
            if (a.indexOnly && !b.indexOnly) return -1;
            if (b.indexOnly && !a.indexOnly) return 1;
            if (b.isUnique && !a.isUnique) return 1;
            if (a.isUnique && !b.isUnique) return -1;
        }
        return costDiff;
    });

    return candidates;
}
