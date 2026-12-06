import {
    PhysicalNestedLoopJoin,
    PhysicalHashJoin,
    PhysicalMergeJoin,
    PhysicalSort
} from '../physical-plan/index.js';
import {
    CPU_TUPLE_COST,
    estimateNLJCost,
    estimateHashJoinCost,
    estimateMergeJoinCost,
    estimateSortMergeJoinCost,
    estimateJoinRows
} from './CostModel.js';
import {
    analyzeBoundExpression,
    matchesSubtreeTable,
    combineConjuncts
} from './PredicatePushdown.js';

export const DP_MAX_RELATIONS = 8;
const MAX_INTERESTING_ORDERS_PER_SUBSET = 4;

/**
 * Computes population count (number of set bits) of a non-negative 32-bit integer bitmask.
 *
 * @param {number} mask
 * @returns {number}
 */
function popcount(mask) {
    let x = mask | 0;
    x -= (x >>> 1) & 0x55555555;
    x = (x & 0x33333333) + ((x >>> 2) & 0x33333333);
    return (((x + (x >>> 4)) & 0x0f0f0f0f) * 0x01010101) >>> 24;
}

/**
 * Merges two subtree table metadata objects into a single descriptor for the joined subtree.
 *
 * @param {Object} leftInfo
 * @param {Object} rightInfo
 * @returns {{ qualified: Set<string>, bare: Set<string>, untypedBare: Set<string>, hasSchemas: boolean }}
 */
function mergeTableInfo(leftInfo, rightInfo) {
    return {
        qualified: new Set([...(leftInfo?.qualified || []), ...(rightInfo?.qualified || [])]),
        bare: new Set([...(leftInfo?.bare || []), ...(rightInfo?.bare || [])]),
        untypedBare: new Set([...(leftInfo?.untypedBare || []), ...(rightInfo?.untypedBare || [])]),
        hasSchemas: Boolean(leftInfo?.hasSchemas || rightInfo?.hasSchemas)
    };
}

/**
 * Computes a deterministic sort-order signature string for an ordered MergeJoin output so
 * DP subsets can retain both the cheapest unordered plan and distinct ordered plans.
 *
 * @param {Array<Object>} leftKeys
 * @param {Array<Object>} rightKeys
 * @returns {string}
 */
function formatOrderSignature(leftKeys, rightKeys) {
    const formatKeyList = (keys) => keys.map((k) => {
        if (!k || k.type !== 'BoundColumn') return '?';
        const tbl = k.table ? `${k.table.toLowerCase()}.` : '';
        return `${tbl}${String(k.column || '').toLowerCase()}`;
    }).join(',');
    return `ord:${formatKeyList(leftKeys)}|${formatKeyList(rightKeys)}`;
}

/**
 * Determines whether candidate `a` is strictly preferred over `b` at equal order signature.
 *
 * @param {{ cost: number, rows: number, tieKey?: number }} a
 * @param {{ cost: number, rows: number, tieKey?: number }} b
 * @returns {boolean}
 */
function isPlanBetter(a, b) {
    if (!b) return true;
    const costDiff = a.cost - b.cost;
    if (Math.abs(costDiff) > 1e-9) {
        return costDiff < 0;
    }
    const rowDiff = a.rows - b.rows;
    if (Math.abs(rowDiff) > 1e-9) {
        return rowDiff < 0;
    }
    return (a.tieKey ?? 0) < (b.tieKey ?? 0);
}

/**
 * Builds candidate physical join plans (`NestedLoopJoin`, `HashJoin`, `MergeJoin`) for a pair
 * of planned subtrees connected by `bridgingPreds`, selecting the lowest-cost algorithm while
 * also exposing an interesting-order `MergeJoin` alternative when applicable.
 *
 * @param {Object} leftEntry
 * @param {Object} rightEntry
 * @param {Array<Object>} bridgingPreds
 * @param {Object} optimizer
 * @param {Object} catalog
 * @param {number} [tieKey=0]
 * @returns {Array<Object>}
 */
function buildJoinCandidates(leftEntry, rightEntry, bridgingPreds, optimizer, catalog, tieKey = 0) {
    const joinCond = combineConjuncts(bridgingPreds);
    const joinType = joinCond ? 'INNER' : 'CROSS';
    const { leftKeys, rightKeys, residualCondition } = joinCond
        ? optimizer.extractEquiJoinKeys(joinCond, leftEntry.tableInfo, rightEntry.tableInfo)
        : { leftKeys: [], rightKeys: [], residualCondition: null };

    const outRows = estimateJoinRows({
        leftRows: leftEntry.rows,
        rightRows: rightEntry.rows,
        leftKeys,
        rightKeys,
        residualCondition,
        hasJoinCondition: Boolean(joinCond),
        leftNode: leftEntry.node,
        rightNode: rightEntry.node,
        catalog
    });

    const combinedInfo = mergeTableInfo(leftEntry.tableInfo, rightEntry.tableInfo);
    const baseCost = leftEntry.cost + rightEntry.cost;
    const nlOwnCost = estimateNLJCost(leftEntry.rows, rightEntry.rows);
    const nlCost = baseCost + nlOwnCost;

    let bestNode = null;
    let bestCost = nlCost;
    let mergeAlternative = null;

    if (leftKeys.length > 0) {
        const swapBuildSide = leftEntry.rows < rightEntry.rows;
        const hashOwnCost = estimateHashJoinCost(leftEntry.rows, rightEntry.rows, swapBuildSide);
        const hashCost = baseCost + hashOwnCost;

        const leftOrdered = optimizer.isNodeOrderedByKeys(leftEntry.node, leftKeys);
        const rightOrdered = optimizer.isNodeOrderedByKeys(rightEntry.node, rightKeys);

        if (leftOrdered && rightOrdered) {
            const mergeOwnCost = estimateMergeJoinCost(leftEntry.rows, rightEntry.rows);
            const mergeCost = baseCost + mergeOwnCost;
            const mergeNode = new PhysicalMergeJoin(
                leftEntry.node,
                rightEntry.node,
                leftKeys,
                rightKeys,
                'INNER',
                residualCondition
            );
            mergeNode.estimatedRows = outRows;
            mergeNode.estimatedCost = mergeCost;

            const orderSig = formatOrderSignature(leftKeys, rightKeys);
            if (mergeOwnCost < nlOwnCost && mergeOwnCost <= hashOwnCost) {
                bestNode = mergeNode;
                bestCost = mergeCost;
                mergeAlternative = {
                    node: mergeNode,
                    tableInfo: combinedInfo,
                    rows: outRows,
                    cost: mergeCost,
                    orderSig,
                    tieKey
                };
            } else {
                // Retain ordered MergeJoin alongside an unordered cheaper plan so downstream
                // joins on the same key can exploit the preserved sort order.
                mergeAlternative = {
                    node: mergeNode,
                    tableInfo: combinedInfo,
                    rows: outRows,
                    cost: mergeCost,
                    orderSig,
                    tieKey
                };
            }
        } else {
            const sortMergeOwnCost = estimateSortMergeJoinCost(
                leftEntry.rows,
                rightEntry.rows,
                leftOrdered,
                rightOrdered
            );
            if (sortMergeOwnCost < nlOwnCost && sortMergeOwnCost <= hashOwnCost) {
                const mergeLeft = leftOrdered
                    ? leftEntry.node
                    : new PhysicalSort(leftEntry.node, leftKeys.map(k => ({ expression: k, order: 'ASC' })));
                const mergeRight = rightOrdered
                    ? rightEntry.node
                    : new PhysicalSort(rightEntry.node, rightKeys.map(k => ({ expression: k, order: 'ASC' })));
                const mergeCost = baseCost + sortMergeOwnCost;
                const mergeNode = new PhysicalMergeJoin(
                    mergeLeft,
                    mergeRight,
                    leftKeys,
                    rightKeys,
                    'INNER',
                    residualCondition
                );
                mergeNode.estimatedRows = outRows;
                mergeNode.estimatedCost = mergeCost;
                bestNode = mergeNode;
                bestCost = mergeCost;
                mergeAlternative = {
                    node: mergeNode,
                    tableInfo: combinedInfo,
                    rows: outRows,
                    cost: mergeCost,
                    orderSig: formatOrderSignature(leftKeys, rightKeys),
                    tieKey
                };
            }
        }

        if (!bestNode && hashOwnCost < nlOwnCost) {
            bestNode = new PhysicalHashJoin(
                leftEntry.node,
                rightEntry.node,
                leftKeys,
                rightKeys,
                'INNER',
                residualCondition,
                swapBuildSide
            );
            bestCost = hashCost;
        }
    }

    if (!bestNode) {
        bestNode = new PhysicalNestedLoopJoin(leftEntry.node, rightEntry.node, joinCond, joinType);
        bestCost = nlCost;
    }

    bestNode.estimatedRows = outRows;
    bestNode.estimatedCost = bestCost;

    const results = [{
        node: bestNode,
        tableInfo: combinedInfo,
        rows: outRows,
        cost: bestCost,
        orderSig: '',
        tieKey
    }];

    if (mergeAlternative && mergeAlternative.node !== bestNode) {
        results.push(mergeAlternative);
    }

    return results;
}

/**
 * Disjoint-set union-find over `0..n-1` used to split disconnected join graphs
 * into independent connected components before DP/greedy optimization.
 *
 * @param {number} n
 * @param {Array<{ leafIndices: number[] }>} mappedPreds
 * @returns {Array<{ leafIndices: number[], preds: Array<Object> }>}
 */
function partitionConnectedComponents(n, mappedPreds) {
    const parent = Array.from({ length: n }, (_, i) => i);
    const find = (x) => {
        let root = x;
        while (parent[root] !== root) {
            parent[root] = parent[parent[root]];
            root = parent[root];
        }
        return root;
    };
    const union = (a, b) => {
        const ra = find(a);
        const rb = find(b);
        if (ra !== rb) {
            parent[rb] = ra;
        }
    };

    for (const pred of mappedPreds) {
        const first = pred.leafIndices[0];
        for (let i = 1; i < pred.leafIndices.length; i++) {
            union(first, pred.leafIndices[i]);
        }
    }

    const byRoot = new Map();
    for (let i = 0; i < n; i++) {
        const root = find(i);
        let group = byRoot.get(root);
        if (!group) {
            group = { leafIndices: [], preds: [] };
            byRoot.set(root, group);
        }
        group.leafIndices.push(i);
    }

    for (const pred of mappedPreds) {
        const root = find(pred.leafIndices[0]);
        byRoot.get(root).preds.push(pred);
    }

    return Array.from(byRoot.values()).sort((a, b) => a.leafIndices[0] - b.leafIndices[0]);
}

/**
 * Dynamic-programming and greedy cost-based join enumerator for contiguous `INNER` / `CROSS`
 * join subtrees, preserving outer-join boundaries handled as atomic leaves by `Optimizer`.
 */
export class JoinEnumerator {
    /**
     * @param {Object} optimizer - Optimizer instance exposing `extractEquiJoinKeys` and `isNodeOrderedByKeys`
     * @param {Object} catalog - Catalog instance providing table/column statistics
     * @param {number} [maxDpRelations=DP_MAX_RELATIONS] - Maximum component size for exact bitmask DP
     */
    constructor(optimizer, catalog, maxDpRelations = DP_MAX_RELATIONS) {
        this.optimizer = optimizer;
        this.catalog = catalog;
        this.maxDpRelations = maxDpRelations;
    }

    /**
     * Find the lowest-cost physical join tree and algorithm assignment across `leaves`.
     * Uses exact bottom-up bitmask DP (left-deep and bushy trees) for connected components
     * up to `maxDpRelations`, switching to connected greedy selection for larger join graphs.
     *
     * @param {Object} params
     * @param {Array<{ node: Object, tableInfo: Object, rows: number, cost: number }>} params.leaves
     * @param {Array<Object>} params.predicates
     * @returns {{ node: Object|null, abovePreds: Array<Object> }}
     */
    enumerate({ leaves, predicates = [] }) {
        if (!leaves || leaves.length === 0) {
            return { node: null, abovePreds: [...predicates] };
        }
        if (leaves.length === 1) {
            return { node: leaves[0].node, abovePreds: [...predicates] };
        }

        const leafCount = leaves.length;
        const mappedPreds = [];
        const abovePreds = [];

        for (const expr of predicates) {
            const { tableRefs, hasSubquery, hasOuterRef, unpushable } = analyzeBoundExpression(expr);
            if (hasSubquery || hasOuterRef || unpushable || tableRefs.length === 0) {
                abovePreds.push(expr);
                continue;
            }

            const matchedLeafSet = new Set();
            let allRefsMatched = true;
            for (const ref of tableRefs) {
                let refMatched = false;
                for (let j = 0; j < leafCount; j++) {
                    if (matchesSubtreeTable(ref, leaves[j].tableInfo)) {
                        matchedLeafSet.add(j);
                        refMatched = true;
                    }
                }
                if (!refMatched) {
                    allRefsMatched = false;
                    break;
                }
            }

            if (!allRefsMatched || matchedLeafSet.size < 2) {
                abovePreds.push(expr);
                continue;
            }

            mappedPreds.push({
                expr,
                leafSet: matchedLeafSet,
                leafIndices: Array.from(matchedLeafSet).sort((a, b) => a - b)
            });
        }

        const components = partitionConnectedComponents(leafCount, mappedPreds);
        const componentEntries = components.map((comp) => {
            if (comp.leafIndices.length === 1) {
                const idx = comp.leafIndices[0];
                const leaf = leaves[idx];
                return {
                    node: leaf.node,
                    tableInfo: leaf.tableInfo,
                    rows: leaf.rows,
                    cost: leaf.cost,
                    minLeafIdx: idx
                };
            }
            const entry = comp.leafIndices.length <= this.maxDpRelations
                ? this._enumerateComponentDp(comp, leaves)
                : this._enumerateComponentGreedy(comp, leaves);
            return { ...entry, minLeafIdx: comp.leafIndices[0] };
        });

        if (componentEntries.length === 1) {
            return { node: componentEntries[0].node, abovePreds };
        }

        // Order disconnected components smallest-cardinality first before forming CROSS joins
        // so intermediate Cartesian row counts stay minimal.
        componentEntries.sort((a, b) => {
            if (Math.abs(a.rows - b.rows) > 1e-9) return a.rows - b.rows;
            if (Math.abs(a.cost - b.cost) > 1e-9) return a.cost - b.cost;
            return a.minLeafIdx - b.minLeafIdx;
        });

        let combined = componentEntries[0];
        for (let i = 1; i < componentEntries.length; i++) {
            const candidates = buildJoinCandidates(
                combined,
                componentEntries[i],
                [],
                this.optimizer,
                this.catalog,
                i
            );
            combined = candidates[0];
        }

        return { node: combined.node, abovePreds };
    }

    _enumerateComponentDp(component, globalLeaves) {
        const compIndices = component.leafIndices;
        const k = compIndices.length;
        const globalToLocal = new Map();
        for (let i = 0; i < k; i++) {
            globalToLocal.set(compIndices[i], i);
        }

        const localPreds = component.preds.map((p) => {
            let reqMask = 0;
            for (const gIdx of p.leafIndices) {
                reqMask |= (1 << globalToLocal.get(gIdx));
            }
            return { expr: p.expr, reqMask };
        });

        const totalMask = (1 << k) - 1;
        /** @type {Array<Map<string, Object>|null>} */
        const dp = new Array(1 << k).fill(null);
        for (let i = 0; i < k; i++) {
            const leaf = globalLeaves[compIndices[i]];
            const mask = 1 << i;
            const entryMap = new Map();
            entryMap.set('', {
                node: leaf.node,
                tableInfo: leaf.tableInfo,
                rows: leaf.rows,
                cost: leaf.cost,
                orderSig: '',
                tieKey: mask
            });
            dp[mask] = entryMap;
        }

        const masksBySize = Array.from({ length: k + 1 }, () => []);
        const maskSize = new Uint8Array(1 << k);
        for (let mask = 1; mask <= totalMask; mask++) {
            const sz = popcount(mask);
            maskSize[mask] = sz;
            if (sz >= 2) {
                masksBySize[sz].push(mask);
            }
        }

        const insertPlan = (entryMap, cand) => {
            const key = cand.orderSig || '';
            const existing = entryMap.get(key);
            if (!existing && key !== '' && entryMap.size >= MAX_INTERESTING_ORDERS_PER_SUBSET) {
                return;
            }
            if (isPlanBetter(cand, existing)) {
                entryMap.set(key, cand);
            }
        };

        const evaluateSplit = (mask, s1, s2, requireConnected, entryMap) => {
            const leftMap = dp[s1];
            const rightMap = dp[s2];
            if (!leftMap || !rightMap || leftMap.size === 0 || rightMap.size === 0) {
                return;
            }

            const bridgingPreds = [];
            for (const pred of localPreds) {
                if (
                    (pred.reqMask & mask) === pred.reqMask &&
                    (pred.reqMask & s1) !== 0 &&
                    (pred.reqMask & s2) !== 0
                ) {
                    bridgingPreds.push(pred.expr);
                }
            }
            if (requireConnected && bridgingPreds.length === 0) {
                return;
            }

            const sz1 = maskSize[s1];
            const sz2 = maskSize[s2];
            const putS1Left = sz1 > sz2 || (sz1 === sz2 && s1 < s2);
            const leftEntries = putS1Left ? leftMap.values() : rightMap.values();
            const rightEntries = putS1Left ? rightMap.values() : leftMap.values();
            const tieKey = putS1Left ? s1 : s2;

            for (const leftEntry of leftEntries) {
                for (const rightEntry of rightEntries) {
                    const candidates = buildJoinCandidates(
                        leftEntry,
                        rightEntry,
                        bridgingPreds,
                        this.optimizer,
                        this.catalog,
                        tieKey
                    );
                    for (const cand of candidates) {
                        insertPlan(entryMap, { ...cand, orderSig: '' });
                        if (cand.orderSig) {
                            insertPlan(entryMap, cand);
                        }
                    }
                }
            }
        };

        for (let size = 2; size <= k; size++) {
            for (const mask of masksBySize[size]) {
                const entryMap = new Map();

                for (let s1 = (mask - 1) & mask; s1 > 0; s1 = (s1 - 1) & mask) {
                    const s2 = mask ^ s1;
                    if (s1 > s2) continue;
                    evaluateSplit(mask, s1, s2, true, entryMap);
                }

                // Only synthesize intermediate CROSS products when a 3+-table hyperedge predicate
                // strictly spans this subset and cannot bind until later joins combine it.
                if (entryMap.size === 0) {
                    const insideHyperedge = localPreds.some(
                        p => (p.reqMask & mask) === mask && p.reqMask !== mask
                    );
                    if (insideHyperedge) {
                        for (let s1 = (mask - 1) & mask; s1 > 0; s1 = (s1 - 1) & mask) {
                            const s2 = mask ^ s1;
                            if (s1 > s2) continue;
                            evaluateSplit(mask, s1, s2, false, entryMap);
                        }
                    }
                }

                if (entryMap.size > 0) {
                    dp[mask] = entryMap;
                }
            }
        }

        const rootMap = dp[totalMask];
        let best = null;
        for (const entry of rootMap.values()) {
            if (isPlanBetter(entry, best)) {
                best = entry;
            }
        }
        return best;
    }

    _enumerateComponentGreedy(component, globalLeaves) {
        const compIndices = component.leafIndices;
        let anchorGlobalIdx = compIndices[0];
        for (let i = 1; i < compIndices.length; i++) {
            const idx = compIndices[i];
            const cur = globalLeaves[idx];
            const best = globalLeaves[anchorGlobalIdx];
            if (
                cur.rows < best.rows ||
                (Math.abs(cur.rows - best.rows) <= 1e-9 && cur.cost < best.cost)
            ) {
                anchorGlobalIdx = idx;
            }
        }

        const joinedSet = new Set([anchorGlobalIdx]);
        const remaining = new Set(compIndices.filter(idx => idx !== anchorGlobalIdx));
        const usedPredIndices = new Set();

        const anchorLeaf = globalLeaves[anchorGlobalIdx];
        let currentPlan = {
            node: anchorLeaf.node,
            tableInfo: anchorLeaf.tableInfo,
            rows: anchorLeaf.rows,
            cost: anchorLeaf.cost
        };

        while (remaining.size > 0) {
            const connectedCandidates = [];
            for (const candIdx of remaining) {
                const bridgingIdx = [];
                for (let pIdx = 0; pIdx < component.preds.length; pIdx++) {
                    if (usedPredIndices.has(pIdx)) continue;
                    const pred = component.preds[pIdx];
                    if (!pred.leafSet.has(candIdx)) continue;
                    let allOtherJoined = true;
                    for (const neededIdx of pred.leafIndices) {
                        if (neededIdx !== candIdx && !joinedSet.has(neededIdx)) {
                            allOtherJoined = false;
                            break;
                        }
                    }
                    if (allOtherJoined) {
                        bridgingIdx.push(pIdx);
                    }
                }
                if (bridgingIdx.length > 0) {
                    connectedCandidates.push({ candIdx, bridgingIdx });
                }
            }

            const pool = connectedCandidates.length > 0
                ? connectedCandidates
                : Array.from(remaining, candIdx => ({ candIdx, bridgingIdx: [] }));

            let bestChoice = null;
            for (const item of pool) {
                const candLeaf = globalLeaves[item.candIdx];
                const bridgingPreds = item.bridgingIdx.map(pIdx => component.preds[pIdx].expr);
                const joinedVariants = buildJoinCandidates(
                    currentPlan,
                    {
                        node: candLeaf.node,
                        tableInfo: candLeaf.tableInfo,
                        rows: candLeaf.rows,
                        cost: candLeaf.cost
                    },
                    bridgingPreds,
                    this.optimizer,
                    this.catalog,
                    item.candIdx
                );
                const chosen = joinedVariants[0];
                const score = chosen.cost + chosen.rows * CPU_TUPLE_COST;

                if (
                    !bestChoice ||
                    score < bestChoice.score - 1e-9 ||
                    (Math.abs(score - bestChoice.score) <= 1e-9 && chosen.cost < bestChoice.plan.cost - 1e-9) ||
                    (Math.abs(score - bestChoice.score) <= 1e-9 &&
                        Math.abs(chosen.cost - bestChoice.plan.cost) <= 1e-9 &&
                        item.candIdx < bestChoice.candIdx)
                ) {
                    bestChoice = {
                        candIdx: item.candIdx,
                        bridgingIdx: item.bridgingIdx,
                        plan: chosen,
                        score
                    };
                }
            }

            for (const pIdx of bestChoice.bridgingIdx) {
                usedPredIndices.add(pIdx);
            }
            joinedSet.add(bestChoice.candIdx);
            remaining.delete(bestChoice.candIdx);
            currentPlan = bestChoice.plan;
        }

        return currentPlan;
    }
}

/**
 * Convenience entry point selecting the optimal join ordering and physical join algorithms
 * for a list of optimized base/outer-join subtrees and conjunctive join predicates.
 *
 * @param {Object} params
 * @param {Array<{ node: Object, tableInfo: Object, rows: number, cost: number }>} params.leaves
 * @param {Array<Object>} params.predicates
 * @param {Object} params.optimizer
 * @param {Object} params.catalog
 * @param {number} [params.maxDpRelations=DP_MAX_RELATIONS]
 * @returns {{ node: Object|null, abovePreds: Array<Object> }}
 */
export function enumerateJoinOrder({
    leaves,
    predicates = [],
    optimizer,
    catalog,
    maxDpRelations = DP_MAX_RELATIONS
}) {
    const enumerator = new JoinEnumerator(optimizer, catalog, maxDpRelations);
    return enumerator.enumerate({ leaves, predicates });
}
