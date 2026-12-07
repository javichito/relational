import fs from 'fs';
import path from 'path';
import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import { serializeKeyValue } from '../../execution-engine/ValueUtils.js';
import { parseWorkMemBytes } from '../../execution-engine/GucRegistry.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { analyzeBoundExpression } from '../optimizer/PredicatePushdown.js';
import { PhysicalNode } from './PhysicalNode.js';
import {
    createSpillDir,
    createSpillBudget,
    estimateValueBytes,
    hashPartitionIndex,
    serializeSpillValue as serializeSpillRow,
    deserializeSpillValue as deserializeSpillRow,
    SpillFileWriter,
    readSpillRecords,
    closeAllWriters
} from './SpillUtils.js';

export { parseWorkMemBytes };

const GRACE_HASH_PARTITIONS = 16;
const ENTRY_OVERHEAD_BYTES = 96;
const MAX_SPILL_DEPTH = 4;

/**
 * Collects row-key and column-count metadata for every leaf scan under a physical subtree.
 * Walking all leaf scans ensures outer-join NULL padding creates per-table NULL arrays
 * even when a join child is itself a nested multi-table join.
 *
 * @param {PhysicalNode} node - Root of the left or right child subtree
 * @param {Array<{ rowKey: string, colCount: number }>} [specs=[]] - Accumulator
 * @returns {Array<{ rowKey: string, colCount: number }>}
 */
function collectSubtreeTableSpecs(node, specs = []) {
    if (!node) return specs;
    if (node.type === 'PhysicalHashSemiJoin' || node.type === 'PhysicalHashAntiJoin') {
        return collectSubtreeTableSpecs(node.children?.[0], specs);
    }
    if (node.tableName && (!node.children || node.children.length === 0)) {
        const schema = node.tableDescriptor?.schema;
        const rowKey = node.alias
            ? node.alias
            : (schema ? `${schema}.${node.tableName}` : node.tableName);
        const colCount = node.tableDescriptor?.columns?.length || 0;
        specs.push({ rowKey, colCount });
        return specs;
    }
    for (const child of node.children || []) {
        collectSubtreeTableSpecs(child, specs);
    }
    return specs;
}

/**
 * Builds a NULL-padded side object for unmatched outer-join rows.
 *
 * @param {Array<{ rowKey: string, colCount: number }>} specs - Leaf table specs on the unmatched side
 * @param {string|null} fallbackKey - Fallback row key if no scan metadata was present
 * @param {number} fallbackColCount - Fallback column count from execution context
 * @returns {Object}
 */
function buildNullSideObject(specs, fallbackKey, fallbackColCount) {
    if (specs.length > 0) {
        const obj = {};
        for (const spec of specs) {
            const count = spec.colCount > 0 ? spec.colCount : (fallbackColCount || 0);
            obj[spec.rowKey] = new Array(count).fill(null);
        }
        return obj;
    }
    return { [fallbackKey]: new Array(fallbackColCount || 0).fill(null) };
}

/**
 * Estimates total bytes consumed by a single hash-table build entry and its key.
 *
 * @param {Array|Object} row - Build-side row
 * @param {string} hashKey - Serialized hash key (empty string for NULL-key outer rows)
 * @returns {number}
 */
function estimateBuildEntryBytes(row, hashKey) {
    return ENTRY_OVERHEAD_BYTES + (hashKey.length * 2 + 32) + estimateValueBytes(row);
}

/**
 * PhysicalHashJoin - Cost-based equi-join operator supporting INNER, LEFT, RIGHT,
 * and FULL joins, multi-column equi-join keys, optional residual non-equi predicates,
 * build-side swapping for INNER joins, and automatic `work_mem` Grace Hash Join
 * spill-to-disk partitioning.
 */
export class PhysicalHashJoin extends PhysicalNode {
    /**
     * @param {PhysicalNode} left - Left child physical operator
     * @param {PhysicalNode} right - Right child physical operator
     * @param {Array<Object>|Object} leftKeys - Bound equi-join key expression(s) for left child
     * @param {Array<Object>|Object} rightKeys - Bound equi-join key expression(s) for right child
     * @param {'INNER'|'LEFT'|'RIGHT'|'FULL'} [joinType='INNER'] - SQL join type
     * @param {Object|null} [residualCondition=null] - Remaining non-equi join conjuncts
     * @param {boolean} [swapBuildSide=false] - When true on INNER join, build on left and probe with right
     */
    constructor(left, right, leftKeys, rightKeys, joinType = 'INNER', residualCondition = null, swapBuildSide = false) {
        super('PhysicalHashJoin', [left, right]);
        this.leftKeys = Array.isArray(leftKeys) ? leftKeys : [leftKeys];
        this.rightKeys = Array.isArray(rightKeys) ? rightKeys : [rightKeys];
        const normalizedType = (!joinType || joinType === 'INNER JOIN') ? 'INNER' : joinType;
        this.joinType = normalizedType;
        this.residualCondition = residualCondition || null;
        // Swapping build/probe is restricted to INNER joins so outer-join NULL padding remains simple and exact.
        this.swapBuildSide = this.joinType === 'INNER' && Boolean(swapBuildSide);
        this.lastExecutionStats = null;
    }

    /**
     * Returns the EXPLAIN label for this hash join operator.
     *
     * @returns {string}
     */
    toString() {
        return `HashJoin (${this.joinType || 'INNER'})`;
    }

    /**
     * Executes the hash join in memory when build state fits in `work_mem`,
     * transparently transitioning to a Grace Hash Join partitioned on disk otherwise.
     *
     * @param {Object} ctx - Execution context
     * @yields {Object} Merged table-keyed join row
     */
    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;
        const leftSpecs = collectSubtreeTableSpecs(leftChild);
        const rightSpecs = collectSubtreeTableSpecs(rightChild);
        const leftRowKey = leftSpecs.length === 1 ? leftSpecs[0].rowKey : null;
        const rightRowKey = rightSpecs.length === 1 ? rightSpecs[0].rowKey : null;

        const buildChild = this.swapBuildSide ? leftChild : rightChild;
        const probeChild = this.swapBuildSide ? rightChild : leftChild;
        const buildKeys = this.swapBuildSide ? this.leftKeys : this.rightKeys;
        const probeKeys = this.swapBuildSide ? this.rightKeys : this.leftKeys;
        const buildRowKey = this.swapBuildSide ? leftRowKey : rightRowKey;
        const probeRowKey = this.swapBuildSide ? rightRowKey : leftRowKey;

        const emitUnmatchedProbe = !this.swapBuildSide && (this.joinType === 'LEFT' || this.joinType === 'FULL');
        const emitUnmatchedBuild = !this.swapBuildSide && (this.joinType === 'RIGHT' || this.joinType === 'FULL');

        const rawWorkMem = ctx.workMem ?? ctx.gucs?.getOrNull('work_mem');
        const workMemBytes = parseWorkMemBytes(rawWorkMem);
        const spillBudget = createSpillBudget(ctx);

        const buildKeysHaveSubquery = Boolean(ctx.subqueryExecutor) && buildKeys.some(k => analyzeBoundExpression(k).hasSubquery);
        const probeKeysHaveSubquery = Boolean(ctx.subqueryExecutor) && probeKeys.some(k => analyzeBoundExpression(k).hasSubquery);
        const residualHasSubquery = Boolean(ctx.subqueryExecutor && this.residualCondition) &&
            analyzeBoundExpression(this.residualCondition).hasSubquery;

        const wrapRow = (row, singleKey) => (
            Array.isArray(row) && singleKey !== null ? { [singleKey]: row } : row
        );

        const combineRows = (buildRow, probeRow) => {
            const leftRow = this.swapBuildSide ? buildRow : probeRow;
            const rightRow = this.swapBuildSide ? probeRow : buildRow;
            return {
                ...(Array.isArray(leftRow) ? { [leftRowKey]: leftRow } : leftRow),
                ...(Array.isArray(rightRow) ? { [rightRowKey]: rightRow } : rightRow)
            };
        };

        const buildUnmatchedProbeRow = (probeRow) => ({
            ...(Array.isArray(probeRow) ? { [leftRowKey]: probeRow } : probeRow),
            ...buildNullSideObject(rightSpecs, rightRowKey, ctx.rightColumnCount)
        });

        const buildUnmatchedBuildRow = (buildRow) => ({
            ...buildNullSideObject(leftSpecs, leftRowKey, ctx.leftColumnCount),
            ...(Array.isArray(buildRow) ? { [rightRowKey]: buildRow } : buildRow)
        });

        const evalSingleExpr = (expr, evalRow, useAsync) => {
            if (useAsync) {
                return evaluateExpressionAsync(
                    ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
                    ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                );
            }
            return evaluateExpression(
                ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, false, ctx.session, ctx.params
            );
        };

        const computeHashKey = async (row, keys, singleKey, useAsync) => {
            const wrapped = wrapRow(row, singleKey);
            const evalRow = ctx.outerRow ? { ...ctx.outerRow, ...wrapped } : wrapped;
            if (keys.length === 1) {
                const val = useAsync
                    ? await evalSingleExpr(keys[0], evalRow, true)
                    : evalSingleExpr(keys[0], evalRow, false);
                if (val === null || val === undefined) {
                    return null;
                }
                return serializeKeyValue(val);
            }
            const tuple = new Array(keys.length);
            for (let i = 0; i < keys.length; i++) {
                const val = useAsync
                    // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves subquery ordering
                    ? await evalSingleExpr(keys[i], evalRow, true)
                    : evalSingleExpr(keys[i], evalRow, false);
                if (val === null || val === undefined) {
                    return null;
                }
                tuple[i] = val;
            }
            return serializeKeyValue(tuple);
        };

        const passesResidual = async (combinedRow) => {
            if (!this.residualCondition) return true;
            const evalRow = ctx.outerRow ? { ...ctx.outerRow, ...combinedRow } : combinedRow;
            const res = residualHasSubquery
                ? await evalSingleExpr(this.residualCondition, evalRow, true)
                : evalSingleExpr(this.residualCondition, evalRow, false);
            return Boolean(res);
        };

        let hashTable = new Map();
        let unmatchedBuildNullRows = [];
        let buildMemBytes = 0;
        let buildRowCount = 0;
        let probeRowCount = 0;
        let spilled = false;
        let spillDir = null;
        let buildWriters = null;
        let probeWriters = null;
        let unmatchedBuildWriter = null;
        let subPartSeq = 0;
        let repartitions = 0;

        const transitionToSpill = async () => {
            spilled = true;
            spillDir = await createSpillDir('hashjoin');
            buildWriters = Array.from(
                { length: GRACE_HASH_PARTITIONS },
                (_, idx) => new SpillFileWriter(path.join(spillDir, `build-${idx}.ndjson`), { budget: spillBudget })
            );
            if (emitUnmatchedBuild) {
                unmatchedBuildWriter = new SpillFileWriter(path.join(spillDir, 'build-null.ndjson'), { budget: spillBudget });
            }

            // Flush all buffered in-memory build rows to their target hash partitions before freeing the map.
            for (const [k, bucket] of hashTable.entries()) {
                const partIdx = hashPartitionIndex(k, GRACE_HASH_PARTITIONS);
                const writer = buildWriters[partIdx];
                for (const entry of bucket) {
                    // eslint-disable-next-line no-await-in-loop -- sequential buffered partition writes
                    await writer.writeRecord({ k, r: serializeSpillRow(entry.row) });
                }
            }
            hashTable.clear();
            hashTable = null;

            if (emitUnmatchedBuild && unmatchedBuildNullRows.length > 0) {
                for (const nullRow of unmatchedBuildNullRows) {
                    // eslint-disable-next-line no-await-in-loop -- sequential buffered spill write
                    await unmatchedBuildWriter.writeRecord(serializeSpillRow(nullRow));
                }
            }
            unmatchedBuildNullRows = [];
        };

        let iterCount = 0;
        checkCancellation(ctx.session);

        const joinPartitionPair = async function* joinPartitionPair(buildFile, probeFile, depth) {
            const partMap = new Map();
            let partMemBytes = 0;
            let subBuildWriters = null;
            let subProbeWriters = null;
            let subBuildPaths = null;
            let subProbePaths = null;
            const seed = depth + 1;

            try {
                for await (const rec of readSpillRecords(buildFile)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    if (subBuildWriters) {
                        const subIdx = hashPartitionIndex(rec.k, GRACE_HASH_PARTITIONS, seed);
                        await subBuildWriters[subIdx].writeRecord(rec);
                        continue;
                    }

                    const row = deserializeSpillRow(rec.r);
                    partMemBytes += estimateBuildEntryBytes(row, rec.k);
                    let bucket = partMap.get(rec.k);
                    if (!bucket) {
                        bucket = [];
                        partMap.set(rec.k, bucket);
                    }
                    bucket.push({ row, matched: false });

                    // Recursively re-partition skewed build partitions when multiple distinct keys exist;
                    // pure single-key skew (partMap.size <= 1) cannot be split by hashing and falls back cleanly.
                    if (depth < MAX_SPILL_DEPTH && partMemBytes > workMemBytes && partMap.size > 1) {
                        const seqId = subPartSeq++;
                        subBuildPaths = Array.from(
                            { length: GRACE_HASH_PARTITIONS },
                            (_, idx) => path.join(spillDir, `build-d${depth + 1}-${seqId}-${idx}.ndjson`)
                        );
                        subBuildWriters = subBuildPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                        repartitions += 1;
                        if (this.lastExecutionStats) {
                            this.lastExecutionStats.repartitions = repartitions;
                        }
                        for (const [k, b] of partMap.entries()) {
                            const subIdx = hashPartitionIndex(k, GRACE_HASH_PARTITIONS, seed);
                            const writer = subBuildWriters[subIdx];
                            for (const entry of b) {
                                // eslint-disable-next-line no-await-in-loop
                                await writer.writeRecord({ k, r: serializeSpillRow(entry.row) });
                            }
                        }
                        partMap.clear();
                        partMemBytes = 0;
                    }
                }

                if (subBuildWriters) {
                    const subBuildHasData = subBuildWriters.map(w => w.hasData);
                    const subBuildBytes = subBuildWriters.map(w => w.bytesWritten);
                    await closeAllWriters(subBuildWriters);
                    subBuildWriters = null;

                    const seqId = subPartSeq++;
                    subProbePaths = Array.from(
                        { length: GRACE_HASH_PARTITIONS },
                        (_, idx) => path.join(spillDir, `probe-d${depth + 1}-${seqId}-${idx}.ndjson`)
                    );
                    subProbeWriters = subProbePaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                    for await (const rec of readSpillRecords(probeFile)) {
                        if ((++iterCount & 0xff) === 0) {
                            await checkCancellationAndYield(ctx.session, iterCount);
                        }
                        const subIdx = hashPartitionIndex(rec.k, GRACE_HASH_PARTITIONS, seed);
                        await subProbeWriters[subIdx].writeRecord(rec);
                    }
                    const subProbeHasData = subProbeWriters.map(w => w.hasData);
                    const subProbeBytes = subProbeWriters.map(w => w.bytesWritten);
                    await closeAllWriters(subProbeWriters);
                    subProbeWriters = null;

                    for (let s = 0; s < GRACE_HASH_PARTITIONS; s++) {
                        const sHasBuild = subBuildHasData[s];
                        const sHasProbe = subProbeHasData[s];
                        if (sHasBuild || sHasProbe) {
                            if (!sHasBuild) {
                                if (emitUnmatchedProbe) {
                                    // eslint-disable-next-line no-await-in-loop
                                    for await (const rec of readSpillRecords(subProbePaths[s])) {
                                        if ((++iterCount & 0xff) === 0) {
                                            await checkCancellationAndYield(ctx.session, iterCount);
                                        }
                                        yield buildUnmatchedProbeRow(deserializeSpillRow(rec.r));
                                    }
                                }
                            } else if (!sHasProbe) {
                                if (emitUnmatchedBuild) {
                                    // eslint-disable-next-line no-await-in-loop
                                    for await (const rec of readSpillRecords(subBuildPaths[s])) {
                                        if ((++iterCount & 0xff) === 0) {
                                            await checkCancellationAndYield(ctx.session, iterCount);
                                        }
                                        yield buildUnmatchedBuildRow(deserializeSpillRow(rec.r));
                                    }
                                }
                            } else {
                                yield* joinPartitionPair.call(this, subBuildPaths[s], subProbePaths[s], depth + 1);
                            }
                        }
                        if (sHasBuild) {
                            // eslint-disable-next-line no-await-in-loop
                            await fs.promises.unlink(subBuildPaths[s]).catch(() => {});
                            spillBudget.release(subBuildBytes[s]);
                        }
                        if (sHasProbe) {
                            // eslint-disable-next-line no-await-in-loop
                            await fs.promises.unlink(subProbePaths[s]).catch(() => {});
                            spillBudget.release(subProbeBytes[s]);
                        }
                    }
                    return;
                }

                for await (const rec of readSpillRecords(probeFile)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    const probeRow = deserializeSpillRow(rec.r);
                    let probeMatched = false;
                    const bucket = partMap.get(rec.k);
                    if (bucket) {
                        for (const entry of bucket) {
                            if ((++iterCount & 0xff) === 0) {
                                // eslint-disable-next-line no-await-in-loop
                                await checkCancellationAndYield(ctx.session, iterCount);
                            }
                            const combinedRow = combineRows(entry.row, probeRow);
                            // eslint-disable-next-line no-await-in-loop -- residual check may evaluate async subqueries
                            if (await passesResidual(combinedRow)) {
                                yield combinedRow;
                                probeMatched = true;
                                entry.matched = true;
                            }
                        }
                    }
                    if (!probeMatched && emitUnmatchedProbe) {
                        yield buildUnmatchedProbeRow(probeRow);
                    }
                }

                if (emitUnmatchedBuild) {
                    for (const bucket of partMap.values()) {
                        for (const entry of bucket) {
                            if (!entry.matched) {
                                yield buildUnmatchedBuildRow(entry.row);
                            }
                        }
                    }
                }
            } finally {
                if (subBuildWriters) {
                    await closeAllWriters(subBuildWriters);
                }
                if (subProbeWriters) {
                    await closeAllWriters(subProbeWriters);
                }
            }
        };

        try {
            // Phase 1: Build (in-memory up to work_mem, spilling to disk partitions if exceeded)
            for await (const buildRow of buildChild.execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                buildRowCount++;
                const hashKey = await computeHashKey(buildRow, buildKeys, buildRowKey, buildKeysHaveSubquery);

                if (hashKey === null) {
                    if (emitUnmatchedBuild) {
                        if (spilled) {
                            await unmatchedBuildWriter.writeRecord(serializeSpillRow(buildRow));
                        } else {
                            unmatchedBuildNullRows.push(buildRow);
                            buildMemBytes += estimateBuildEntryBytes(buildRow, '');
                            if (buildMemBytes > workMemBytes) {
                                await transitionToSpill();
                            }
                        }
                    }
                    continue;
                }

                if (!spilled) {
                    buildMemBytes += estimateBuildEntryBytes(buildRow, hashKey);
                    let bucket = hashTable.get(hashKey);
                    if (!bucket) {
                        bucket = [];
                        hashTable.set(hashKey, bucket);
                    }
                    bucket.push({ row: buildRow, matched: false });

                    if (buildMemBytes > workMemBytes) {
                        await transitionToSpill();
                    }
                } else {
                    const partIdx = hashPartitionIndex(hashKey, GRACE_HASH_PARTITIONS);
                    await buildWriters[partIdx].writeRecord({ k: hashKey, r: serializeSpillRow(buildRow) });
                }
            }

            this.lastExecutionStats = {
                spilled,
                spillDir,
                buildRows: buildRowCount,
                probeRows: 0,
                partitions: spilled ? GRACE_HASH_PARTITIONS : 0,
                repartitions: 0
            };

            if (!spilled) {
                // Phase 2a: Fast in-memory probe
                for await (const probeRow of probeChild.execute(ctx)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    probeRowCount++;
                    const hashKey = await computeHashKey(probeRow, probeKeys, probeRowKey, probeKeysHaveSubquery);
                    let probeMatched = false;

                    if (hashKey !== null && hashTable.size > 0) {
                        const bucket = hashTable.get(hashKey);
                        if (bucket) {
                            for (const entry of bucket) {
                                if ((++iterCount & 0xff) === 0) {
                                    // eslint-disable-next-line no-await-in-loop
                                    await checkCancellationAndYield(ctx.session, iterCount);
                                }
                                const combinedRow = combineRows(entry.row, probeRow);
                                // eslint-disable-next-line no-await-in-loop -- residual check may evaluate async subqueries
                                if (await passesResidual(combinedRow)) {
                                    yield combinedRow;
                                    probeMatched = true;
                                    entry.matched = true;
                                }
                            }
                        }
                    }

                    if (!probeMatched && emitUnmatchedProbe) {
                        yield buildUnmatchedProbeRow(probeRow);
                    }
                }
                this.lastExecutionStats.probeRows = probeRowCount;

                if (emitUnmatchedBuild) {
                    for (const bucket of hashTable.values()) {
                        for (const entry of bucket) {
                            if (!entry.matched) {
                                yield buildUnmatchedBuildRow(entry.row);
                            }
                        }
                    }
                    for (const nullBuildRow of unmatchedBuildNullRows) {
                        yield buildUnmatchedBuildRow(nullBuildRow);
                    }
                }
                return;
            }

            // Phase 2b: Grace Hash Join spill-to-disk path
            const buildPartitionHasData = buildWriters.map(w => w.hasData);
            const buildPartitionBytes = buildWriters.map(w => w.bytesWritten);
            const hasUnmatchedBuildFile = Boolean(unmatchedBuildWriter?.hasData);
            await closeAllWriters(buildWriters);
            buildWriters = null;
            if (unmatchedBuildWriter) {
                await unmatchedBuildWriter.close();
                unmatchedBuildWriter = null;
            }

            probeWriters = Array.from(
                { length: GRACE_HASH_PARTITIONS },
                (_, idx) => new SpillFileWriter(path.join(spillDir, `probe-${idx}.ndjson`), { budget: spillBudget })
            );

            for await (const probeRow of probeChild.execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                probeRowCount++;
                const hashKey = await computeHashKey(probeRow, probeKeys, probeRowKey, probeKeysHaveSubquery);
                if (hashKey === null) {
                    // NULL-key probe rows can never match any build partition; emit immediately for LEFT/FULL.
                    if (emitUnmatchedProbe) {
                        yield buildUnmatchedProbeRow(probeRow);
                    }
                    continue;
                }
                const partIdx = hashPartitionIndex(hashKey, GRACE_HASH_PARTITIONS);
                await probeWriters[partIdx].writeRecord({ k: hashKey, r: serializeSpillRow(probeRow) });
            }
            this.lastExecutionStats.probeRows = probeRowCount;

            const probePartitionHasData = probeWriters.map(w => w.hasData);
            const probePartitionBytes = probeWriters.map(w => w.bytesWritten);
            await closeAllWriters(probeWriters);
            probeWriters = null;

            // Phase 3: Join each hash partition sequentially so only one partition's hash map is resident in memory
            for (let p = 0; p < GRACE_HASH_PARTITIONS; p++) {
                const hasBuild = buildPartitionHasData[p];
                const hasProbe = probePartitionHasData[p];
                if (!hasBuild && !hasProbe) continue;

                const buildFile = path.join(spillDir, `build-${p}.ndjson`);
                const probeFile = path.join(spillDir, `probe-${p}.ndjson`);

                if (!hasBuild) {
                    if (emitUnmatchedProbe) {
                        // eslint-disable-next-line no-await-in-loop -- Grace hash join processes one partition at a time to bound memory
                        for await (const rec of readSpillRecords(probeFile)) {
                            if ((++iterCount & 0xff) === 0) {
                                await checkCancellationAndYield(ctx.session, iterCount);
                            }
                            yield buildUnmatchedProbeRow(deserializeSpillRow(rec.r));
                        }
                    }
                } else if (!hasProbe) {
                    if (emitUnmatchedBuild) {
                        // eslint-disable-next-line no-await-in-loop -- Grace hash join processes one partition at a time to bound memory
                        for await (const rec of readSpillRecords(buildFile)) {
                            if ((++iterCount & 0xff) === 0) {
                                await checkCancellationAndYield(ctx.session, iterCount);
                            }
                            yield buildUnmatchedBuildRow(deserializeSpillRow(rec.r));
                        }
                    }
                } else {
                    yield* joinPartitionPair.call(this, buildFile, probeFile, 0);
                }

                if (hasBuild) {
                    // eslint-disable-next-line no-await-in-loop
                    await fs.promises.unlink(buildFile).catch(() => {});
                    spillBudget.release(buildPartitionBytes[p]);
                }
                if (hasProbe) {
                    // eslint-disable-next-line no-await-in-loop
                    await fs.promises.unlink(probeFile).catch(() => {});
                    spillBudget.release(probePartitionBytes[p]);
                }
            }

            if (emitUnmatchedBuild && hasUnmatchedBuildFile) {
                const unmatchedFile = path.join(spillDir, 'build-null.ndjson');
                for await (const rec of readSpillRecords(unmatchedFile)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    yield buildUnmatchedBuildRow(deserializeSpillRow(rec));
                }
            }
        } finally {
            await closeAllWriters(buildWriters);
            await closeAllWriters(probeWriters);
            if (unmatchedBuildWriter) {
                await unmatchedBuildWriter.close().catch(() => {});
            }
            if (spillDir) {
                await fs.promises.rm(spillDir, { recursive: true, force: true });
            }
        }
    }
}
