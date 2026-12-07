import fs from 'fs';
import path from 'path';
import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import processFromClause from '../../execution-engine/processFromClause.js';
import { checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { serializeKeyValue } from '../../execution-engine/ValueUtils.js';
import { analyzeBoundExpression } from '../optimizer/PredicatePushdown.js';
import {
    estimateValueBytes,
    hashPartitionIndex,
    serializeSpillValue,
    deserializeSpillValue,
    SpillFileWriter,
    readSpillRecords,
    closeAllWriters
} from './SpillUtils.js';

export const GRACE_HASH_PARTITIONS = 16;
export const ENTRY_OVERHEAD_BYTES = 96;
export const MAX_SPILL_DEPTH = 4;

/**
 * Collects row-key and column-count metadata for leaf scans visible above a physical subtree.
 * Semi/anti-join nodes expose only their outer left subtree because right-side subquery tables
 * are never emitted into the outer tuple stream.
 *
 * @param {import('./PhysicalNode.js').PhysicalNode} node - Root of the physical subtree
 * @param {Array<{ rowKey: string, colCount: number }>} [specs=[]] - Accumulator
 * @returns {Array<{ rowKey: string, colCount: number }>}
 */
export function collectSubtreeTableSpecs(node, specs = []) {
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
 * Counts output columns produced by a bound FROM subtree for join NULL-padding metadata.
 *
 * @param {Object|null} node - Bound FROM AST node
 * @returns {number}
 */
function countBoundFromColumns(node) {
    if (!node) return 0;
    if (node.type === 'BoundTable' || node.type === 'BoundDerivedTable' || node.type === 'BoundTableFunction') {
        return node.tableDescriptor?.columns?.length || 0;
    }
    if (node.type === 'BoundJoin') {
        return countBoundFromColumns(node.left) + countBoundFromColumns(node.right);
    }
    return 0;
}

/**
 * Extracts column descriptors for a single bound FROM leaf.
 *
 * @param {Object|null} node - Bound FROM AST node
 * @returns {Array<Object>}
 */
function getBoundFromLeafColumns(node) {
    if (!node) return [];
    if (node.type === 'BoundTable' || node.type === 'BoundDerivedTable' || node.type === 'BoundTableFunction') {
        return node.tableDescriptor?.columns || [];
    }
    return [];
}

/**
 * Builds an isolated execution context for a subquery right child using the live query snapshot.
 * Falling back to the outer context when `rightBoundQuery` is absent preserves direct unit-test invocation.
 *
 * @param {Object} outerCtx - Outer operator execution context
 * @param {Object|null} rightBoundQuery - BoundSelect metadata for the subquery
 * @returns {Promise<Object>} Subquery execution context
 */
export async function buildSubqueryContext(outerCtx, rightBoundQuery) {
    if (!rightBoundQuery?.from) {
        return { ...outerCtx, outerRow: null };
    }
    const readTs = outerCtx.readTs ?? Infinity;
    const { columns } = await processFromClause(rightBoundQuery.from, outerCtx.tables, outerCtx.lsm, null, readTs);
    const rightCtx = {
        ...outerCtx,
        columns,
        selectExpressions: rightBoundQuery.selectList || [],
        fromClause: rightBoundQuery,
        outerRow: null
    };
    if (rightBoundQuery.from.type === 'BoundJoin') {
        rightCtx.leftColumnCount = countBoundFromColumns(rightBoundQuery.from.left);
        rightCtx.rightColumnCount = countBoundFromColumns(rightBoundQuery.from.right);
        rightCtx.leftColumns = getBoundFromLeafColumns(rightBoundQuery.from.left);
        rightCtx.rightColumns = getBoundFromLeafColumns(rightBoundQuery.from.right);
    }
    return rightCtx;
}

/**
 * Evaluates a single bound expression synchronously or asynchronously depending on subquery presence.
 *
 * @param {Object} expr - Bound expression node
 * @param {*} evalRow - Evaluation row
 * @param {Object} evalCtx - Execution context
 * @param {boolean} useAsync - Whether async subquery evaluation is required
 * @returns {Promise<*>|*}
 */
export function evalBoundExpr(expr, evalRow, evalCtx, useAsync) {
    if (useAsync) {
        return evaluateExpressionAsync(
            evalCtx.tables, expr, evalRow, evalCtx.columns, evalCtx.selectExpressions,
            evalCtx.fromClause, evalCtx.subqueryExecutor, false, evalCtx.session, evalCtx.params
        );
    }
    return evaluateExpression(
        evalCtx.tables, expr, evalRow, evalCtx.columns, evalCtx.selectExpressions,
        evalCtx.fromClause, false, evalCtx.session, evalCtx.params
    );
}

/**
 * Computes a canonical serialized hash key for a left or right row, returning `null` if any
 * key component evaluates to SQL NULL.
 *
 * @param {Object} options
 * @param {Array|Object} options.row - Input row
 * @param {Array<Object>} options.keys - Key expressions
 * @param {string|null} options.singleKey - Single-table row key wrapper name
 * @param {Object} options.evalCtx - Execution context
 * @param {boolean} options.useAsync - Whether any key contains a subquery
 * @param {boolean} [options.useProjectedKey=false] - Whether to read `row._projected[0]` directly
 * @param {Object|null} [options.outerRow=null] - Enclosing correlated outer row if any
 * @returns {Promise<string|null>}
 */
export async function computeSemiAntiHashKey({
    row,
    keys,
    singleKey,
    evalCtx,
    useAsync,
    useProjectedKey = false,
    outerRow = null
}) {
    if (useProjectedKey) {
        const val = row && Object.hasOwn(row, '_projected')
            ? row._projected[0]
            : (Array.isArray(row) ? row[0] : null);
        if (val === null || val === undefined) {
            return null;
        }
        return serializeKeyValue(val);
    }

    const wrapped = Array.isArray(row) && singleKey !== null ? { [singleKey]: row } : row;
    const evalRow = outerRow ? { ...outerRow, ...wrapped } : wrapped;

    if (keys.length === 1) {
        const val = useAsync
            ? await evalBoundExpr(keys[0], evalRow, evalCtx, true)
            : evalBoundExpr(keys[0], evalRow, evalCtx, false);
        if (val === null || val === undefined) {
            return null;
        }
        return serializeKeyValue(val);
    }

    const tuple = new Array(keys.length);
    for (let i = 0; i < keys.length; i++) {
        const val = useAsync
            // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves subquery ordering
            ? await evalBoundExpr(keys[i], evalRow, evalCtx, true)
            : evalBoundExpr(keys[i], evalRow, evalCtx, false);
        if (val === null || val === undefined) {
            return null;
        }
        tuple[i] = val;
    }
    return serializeKeyValue(tuple);
}

/**
 * Estimates memory bytes consumed by one semi/anti-join build entry.
 *
 * @param {string} hashKey - Canonical serialized key
 * @param {Array|Object|null} [row=null] - Optional buffered right-side row (when residualCondition is present)
 * @returns {number}
 */
export function estimateSemiAntiBuildBytes(hashKey, row = null) {
    return ENTRY_OVERHEAD_BYTES + (hashKey.length * 2 + 32) + (row !== null ? estimateValueBytes(row) : 0);
}

/**
 * Builds an evaluation helper for correlated non-equi residual conditions over `(leftRow, rightSourceRow)`.
 *
 * @param {Object|null} residualCondition - Bound residual expression
 * @param {Object} leftCtx - Left execution context
 * @param {Object} rightCtx - Right execution context
 * @param {string|null} leftRowKey - Left table key for flat left rows
 * @param {string|null} rightRowKey - Right table key for flat right rows
 * @returns {(leftRow: *, rightSourceRow: *) => Promise<boolean>}
 */
export function createResidualPredicateEvaluator(residualCondition, leftCtx, rightCtx, leftRowKey, rightRowKey) {
    if (!residualCondition) {
        return async () => true;
    }
    const residualHasSubquery = Boolean(leftCtx.subqueryExecutor) &&
        analyzeBoundExpression(residualCondition).hasSubquery;
    const combinedColumns = [...(leftCtx.columns || []), ...(rightCtx.columns || [])];
    const residualCtx = {
        ...leftCtx,
        columns: combinedColumns,
        selectExpressions: [],
        fromClause: { type: 'BoundJoin' }
    };

    return async (leftRow, rightSourceRow) => {
        const combinedRow = {
            ...(Array.isArray(leftRow) ? { [leftRowKey]: leftRow } : leftRow),
            ...(Array.isArray(rightSourceRow) ? { [rightRowKey]: rightSourceRow } : rightSourceRow)
        };
        const evalRow = leftCtx.outerRow ? { ...leftCtx.outerRow, ...combinedRow } : combinedRow;
        const res = residualHasSubquery
            ? await evalBoundExpr(residualCondition, evalRow, residualCtx, true)
            : evalBoundExpr(residualCondition, evalRow, residualCtx, false);
        return Boolean(res);
    };
}

/**
 * Drains a single spill partition of left probe rows as raw deserialized rows (used for
 * unmatched anti-join partitions where the build partition is empty).
 *
 * @param {string} probeFile - Path to probe partition NDJSON file
 * @param {Object|null} session - Active session for cancellation checks
 * @param {{ count: number }} iterState - Shared cancellation counter
 * @yields {Array|Object} Deserialized left row
 */
async function* drainProbePartition(probeFile, session, iterState) {
    for await (const rec of readSpillRecords(probeFile)) {
        if ((++iterState.count & 0xff) === 0) {
            await checkCancellationAndYield(session, iterState.count);
        }
        yield deserializeSpillValue(rec.r);
    }
}

/**
 * Recursively processes one spilled `(buildFile, probeFile)` partition pair for either
 * `SEMI` or `ANTI` join semantics, re-partitioning skewed partitions up to `MAX_SPILL_DEPTH`.
 *
 * @param {Object} params
 * @param {'SEMI'|'ANTI'} params.mode - Semi-join or anti-join matching polarity
 * @param {string} params.buildFile - Path to build partition NDJSON file
 * @param {string} params.probeFile - Path to probe partition NDJSON file
 * @param {number} params.depth - Current recursion depth
 * @param {string} params.spillDir - Parent spill directory
 * @param {number} params.workMemBytes - Configured `work_mem` byte ceiling
 * @param {import('./SpillUtils.js').SpillBudget} params.spillBudget - Shared `temp_file_limit` budget
 * @param {boolean} params.hasResidual - Whether right rows carry full payloads for residual evaluation
 * @param {(leftRow: *, rightSourceRow: *) => Promise<boolean>} params.passesResidual - Residual predicate evaluator
 * @param {Object|null} params.session - Active client session
 * @param {{ count: number }} params.iterState - Shared cancellation yield counter
 * @param {{ seq: number, repartitions: number }} params.spillMeta - Shared repartition telemetry
 * @yields {Array|Object} Matching left row
 */
export async function* processSemiAntiPartitionPair({
    mode,
    buildFile,
    probeFile,
    depth,
    spillDir,
    workMemBytes,
    spillBudget,
    hasResidual,
    passesResidual,
    session,
    iterState,
    spillMeta
}) {
    const partSet = hasResidual ? null : new Set();
    const partMap = hasResidual ? new Map() : null;
    let partMemBytes = 0;
    let subBuildWriters = null;
    let subProbeWriters = null;
    let subBuildPaths = null;
    let subProbePaths = null;
    const seed = depth + 1;

    try {
        for await (const rec of readSpillRecords(buildFile)) {
            if ((++iterState.count & 0xff) === 0) {
                await checkCancellationAndYield(session, iterState.count);
            }
            if (subBuildWriters) {
                const subIdx = hashPartitionIndex(rec.k, GRACE_HASH_PARTITIONS, seed);
                await subBuildWriters[subIdx].writeRecord(rec);
                continue;
            }

            if (hasResidual) {
                const row = deserializeSpillValue(rec.r);
                partMemBytes += estimateSemiAntiBuildBytes(rec.k, row);
                let bucket = partMap.get(rec.k);
                if (!bucket) {
                    bucket = [];
                    partMap.set(rec.k, bucket);
                }
                bucket.push(row);
            } else {
                if (partSet.has(rec.k)) {
                    continue;
                }
                partSet.add(rec.k);
                partMemBytes += estimateSemiAntiBuildBytes(rec.k, null);
            }

            const distinctCount = hasResidual ? partMap.size : partSet.size;
            if (depth < MAX_SPILL_DEPTH && partMemBytes > workMemBytes && distinctCount > 1) {
                const seqId = spillMeta.seq++;
                subBuildPaths = Array.from(
                    { length: GRACE_HASH_PARTITIONS },
                    (_, idx) => path.join(spillDir, `build-d${depth + 1}-${seqId}-${idx}.ndjson`)
                );
                subBuildWriters = subBuildPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                spillMeta.repartitions += 1;

                if (hasResidual) {
                    for (const [k, bucket] of partMap.entries()) {
                        const subIdx = hashPartitionIndex(k, GRACE_HASH_PARTITIONS, seed);
                        const writer = subBuildWriters[subIdx];
                        for (const row of bucket) {
                            // eslint-disable-next-line no-await-in-loop
                            await writer.writeRecord({ k, r: serializeSpillValue(row) });
                        }
                    }
                    partMap.clear();
                } else {
                    for (const k of partSet) {
                        const subIdx = hashPartitionIndex(k, GRACE_HASH_PARTITIONS, seed);
                        // eslint-disable-next-line no-await-in-loop
                        await subBuildWriters[subIdx].writeRecord({ k });
                    }
                    partSet.clear();
                }
                partMemBytes = 0;
            }
        }

        if (subBuildWriters) {
            const subBuildHasData = subBuildWriters.map(w => w.hasData);
            const subBuildBytes = subBuildWriters.map(w => w.bytesWritten);
            await closeAllWriters(subBuildWriters);
            subBuildWriters = null;

            const seqId = spillMeta.seq++;
            subProbePaths = Array.from(
                { length: GRACE_HASH_PARTITIONS },
                (_, idx) => path.join(spillDir, `probe-d${depth + 1}-${seqId}-${idx}.ndjson`)
            );
            subProbeWriters = subProbePaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
            for await (const rec of readSpillRecords(probeFile)) {
                if ((++iterState.count & 0xff) === 0) {
                    await checkCancellationAndYield(session, iterState.count);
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
                if (sHasProbe) {
                    if (!sHasBuild) {
                        if (mode === 'ANTI') {
                            yield* drainProbePartition(subProbePaths[s], session, iterState);
                        }
                    } else {
                        yield* processSemiAntiPartitionPair({
                            mode,
                            buildFile: subBuildPaths[s],
                            probeFile: subProbePaths[s],
                            depth: depth + 1,
                            spillDir,
                            workMemBytes,
                            spillBudget,
                            hasResidual,
                            passesResidual,
                            session,
                            iterState,
                            spillMeta
                        });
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
            if ((++iterState.count & 0xff) === 0) {
                await checkCancellationAndYield(session, iterState.count);
            }
            let matched = false;
            if (hasResidual) {
                const bucket = partMap.get(rec.k);
                if (bucket) {
                    const leftRow = deserializeSpillValue(rec.r);
                    for (const rightSourceRow of bucket) {
                        if ((++iterState.count & 0xff) === 0) {
                            // eslint-disable-next-line no-await-in-loop
                            await checkCancellationAndYield(session, iterState.count);
                        }
                        // eslint-disable-next-line no-await-in-loop
                        if (await passesResidual(leftRow, rightSourceRow)) {
                            matched = true;
                            break;
                        }
                    }
                    if ((mode === 'SEMI' && matched) || (mode === 'ANTI' && !matched)) {
                        yield leftRow;
                    }
                } else if (mode === 'ANTI') {
                    yield deserializeSpillValue(rec.r);
                }
            } else {
                matched = partSet.has(rec.k);
                if ((mode === 'SEMI' && matched) || (mode === 'ANTI' && !matched)) {
                    yield deserializeSpillValue(rec.r);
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
}

/**
 * Executes all spilled partitions sequentially for a Grace Hash Semi-Join or Anti-Join,
 * unlinking intermediate partition files and releasing `temp_file_limit` budget after each partition.
 *
 * @param {Object} params
 * @param {'SEMI'|'ANTI'} params.mode - Semi-join or anti-join matching polarity
 * @param {string} params.spillDir - Spill directory path
 * @param {boolean[]} params.buildPartitionHasData - Per-partition non-empty flags for build files
 * @param {number[]} params.buildPartitionBytes - Per-partition written byte counts for build files
 * @param {boolean[]} params.probePartitionHasData - Per-partition non-empty flags for probe files
 * @param {number[]} params.probePartitionBytes - Per-partition written byte counts for probe files
 * @param {number} params.workMemBytes - Configured `work_mem` byte ceiling
 * @param {import('./SpillUtils.js').SpillBudget} params.spillBudget - Shared `temp_file_limit` budget
 * @param {boolean} params.hasResidual - Whether right rows carry full payloads for residual evaluation
 * @param {(leftRow: *, rightSourceRow: *) => Promise<boolean>} params.passesResidual - Residual predicate evaluator
 * @param {Object|null} params.session - Active client session
 * @param {{ count: number }} params.iterState - Shared cancellation yield counter
 * @param {{ seq: number, repartitions: number }} params.spillMeta - Shared repartition telemetry
 * @yields {Array|Object} Matching left row
 */
export async function* executeSpilledPartitions({
    mode,
    spillDir,
    buildPartitionHasData,
    buildPartitionBytes,
    probePartitionHasData,
    probePartitionBytes,
    workMemBytes,
    spillBudget,
    hasResidual,
    passesResidual,
    session,
    iterState,
    spillMeta
}) {
    for (let p = 0; p < GRACE_HASH_PARTITIONS; p++) {
        const hasBuild = buildPartitionHasData[p];
        const hasProbe = probePartitionHasData[p];
        if (!hasBuild && !hasProbe) continue;

        const buildFile = path.join(spillDir, `build-${p}.ndjson`);
        const probeFile = path.join(spillDir, `probe-${p}.ndjson`);

        if (hasProbe) {
            if (!hasBuild) {
                if (mode === 'ANTI') {
                    yield* drainProbePartition(probeFile, session, iterState);
                }
            } else {
                yield* processSemiAntiPartitionPair({
                    mode,
                    buildFile,
                    probeFile,
                    depth: 0,
                    spillDir,
                    workMemBytes,
                    spillBudget,
                    hasResidual,
                    passesResidual,
                    session,
                    iterState,
                    spillMeta
                });
            }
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
}
