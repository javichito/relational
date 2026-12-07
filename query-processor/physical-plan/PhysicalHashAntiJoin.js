import fs from 'fs';
import path from 'path';
import { parseWorkMemBytes } from '../../execution-engine/GucRegistry.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { analyzeBoundExpression } from '../optimizer/PredicatePushdown.js';
import { PhysicalNode } from './PhysicalNode.js';
import {
    createSpillDir,
    createSpillBudget,
    hashPartitionIndex,
    serializeSpillValue,
    SpillFileWriter,
    closeAllWriters
} from './SpillUtils.js';
import {
    GRACE_HASH_PARTITIONS,
    collectSubtreeTableSpecs,
    buildSubqueryContext,
    computeSemiAntiHashKey,
    estimateSemiAntiBuildBytes,
    createResidualPredicateEvaluator,
    executeSpilledPartitions
} from './SemiAntiJoinUtils.js';

/**
 * PhysicalHashAntiJoin - O(N + M) hash anti-join operator supporting both `'NOT_IN'`
 * (including `<> ALL`) and `'NOT_EXISTS'` SQL NULL semantics (`antiJoinMode`):
 *
 * - `'NOT_IN'`: Tracks `hasNull` on the right build side. If the right child is empty,
 *   all left rows match (even with NULL left keys). If the right child yields any NULL,
 *   zero rows match. Otherwise, non-null left rows absent from the build set match.
 * - `'NOT_EXISTS'`: For uncorrelated `NOT EXISTS`, checks at most one right row and
 *   yields all left rows iff the right child is empty. For correlated `NOT EXISTS`,
 *   ignores NULL build keys and yields left rows with no matching right row (including
 *   left rows with NULL keys).
 */
export class PhysicalHashAntiJoin extends PhysicalNode {
    /**
     * @param {PhysicalNode} left - Outer left child physical operator
     * @param {PhysicalNode} right - Inner subquery physical operator
     * @param {Array<Object>} [leftKeys=[]] - Bound join key expressions evaluated on left row
     * @param {Array<Object>} [rightKeys=[]] - Bound join key expressions evaluated on right row
     * @param {'NOT_EXISTS'|'NOT_IN'} [antiJoinMode='NOT_EXISTS'] - Three-valued NULL semantics mode
     * @param {Object|null} [residualCondition=null] - Optional non-equi correlated residual predicate
     * @param {Object|null} [rightBoundQuery=null] - BoundSelect metadata for right-child execution context
     * @param {boolean} [useProjectedRightKey=false] - True for `NOT IN` / `<> ALL` (reads `rightRow._projected[0]`)
     */
    constructor(
        left,
        right,
        leftKeys = [],
        rightKeys = [],
        antiJoinMode = 'NOT_EXISTS',
        residualCondition = null,
        rightBoundQuery = null,
        useProjectedRightKey = false
    ) {
        super('PhysicalHashAntiJoin', [left, right]);
        this.leftKeys = Array.isArray(leftKeys) ? leftKeys : [leftKeys];
        this.rightKeys = Array.isArray(rightKeys) ? rightKeys : [rightKeys];
        this.antiJoinMode = antiJoinMode === 'NOT_IN' ? 'NOT_IN' : 'NOT_EXISTS';
        this.residualCondition = residualCondition || null;
        this.rightBoundQuery = rightBoundQuery || null;
        this.useProjectedRightKey = Boolean(useProjectedRightKey);
        this.lastExecutionStats = null;
    }

    /**
     * Returns the EXPLAIN label for this hash anti-join operator.
     *
     * @returns {string}
     */
    toString() {
        return `Hash Anti Join (${this.antiJoinMode})`;
    }

    /**
     * Executes the anti-join lazily against the active query snapshot.
     *
     * @param {Object} ctx - Execution context
     * @yields {Array|Object} Original matching left row (preserved unchanged for downstream operators)
     */
    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;
        const rightCtx = await buildSubqueryContext(ctx, this.rightBoundQuery);
        const iterState = { count: 0 };
        const isNotInMode = this.antiJoinMode === 'NOT_IN';
        checkCancellation(ctx.session);

        // Uncorrelated NOT EXISTS (no join keys): yield all left rows iff right yields 0 rows.
        if (!isNotInMode && !this.useProjectedRightKey && this.leftKeys.length === 0) {
            const rightIter = rightChild.execute(rightCtx);
            let hasAnyRight = false;
            try {
                const first = await rightIter.next();
                hasAnyRight = !first.done;
            } finally {
                if (typeof rightIter.return === 'function') {
                    await rightIter.return().catch(() => {});
                }
            }

            const stats = {
                spilled: false,
                spillDir: null,
                buildRows: hasAnyRight ? 1 : 0,
                probeRows: 0,
                partitions: 0,
                repartitions: 0,
                shortCircuited: true
            };
            this.lastExecutionStats = stats;

            if (hasAnyRight) {
                return;
            }

            for await (const leftRow of leftChild.execute(ctx)) {
                if ((++iterState.count & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterState.count);
                }
                stats.probeRows += 1;
                yield leftRow;
            }
            return;
        }

        const leftSpecs = collectSubtreeTableSpecs(leftChild);
        const rightSpecs = collectSubtreeTableSpecs(rightChild);
        const leftRowKey = leftSpecs.length === 1 ? leftSpecs[0].rowKey : null;
        const rightRowKey = rightSpecs.length === 1 ? rightSpecs[0].rowKey : null;

        const hasResidual = Boolean(this.residualCondition);
        const workMemBytes = parseWorkMemBytes(ctx.workMem ?? ctx.gucs?.getOrNull('work_mem'));
        const spillBudget = createSpillBudget(ctx);

        const leftKeysHaveSubquery = Boolean(ctx.subqueryExecutor) &&
            this.leftKeys.some(k => analyzeBoundExpression(k).hasSubquery);
        const rightKeysHaveSubquery = !this.useProjectedRightKey &&
            Boolean(rightCtx.subqueryExecutor) &&
            this.rightKeys.some(k => analyzeBoundExpression(k).hasSubquery);

        const passesResidual = createResidualPredicateEvaluator(
            this.residualCondition,
            ctx,
            rightCtx,
            leftRowKey,
            rightRowKey
        );

        let hashSet = hasResidual ? null : new Set();
        let hashMap = hasResidual ? new Map() : null;
        let buildMemBytes = 0;
        let buildRowCount = 0;
        let nonNullBuildCount = 0;
        let hasNullBuild = false;
        let probeRowCount = 0;
        let spilled = false;
        let spillDir = null;
        let buildWriters = null;
        let probeWriters = null;
        const spillMeta = { seq: 0, repartitions: 0 };

        const transitionToSpill = async () => {
            spilled = true;
            spillDir = await createSpillDir('hashantijoin');
            buildWriters = Array.from(
                { length: GRACE_HASH_PARTITIONS },
                (_, idx) => new SpillFileWriter(path.join(spillDir, `build-${idx}.ndjson`), { budget: spillBudget })
            );

            if (hasResidual) {
                for (const [k, bucket] of hashMap.entries()) {
                    const partIdx = hashPartitionIndex(k, GRACE_HASH_PARTITIONS);
                    const writer = buildWriters[partIdx];
                    for (const row of bucket) {
                        // eslint-disable-next-line no-await-in-loop -- sequential buffered partition spill
                        await writer.writeRecord({ k, r: serializeSpillValue(row) });
                    }
                }
                hashMap.clear();
                hashMap = null;
            } else {
                for (const k of hashSet) {
                    const partIdx = hashPartitionIndex(k, GRACE_HASH_PARTITIONS);
                    // eslint-disable-next-line no-await-in-loop -- sequential buffered partition spill
                    await buildWriters[partIdx].writeRecord({ k });
                }
                hashSet.clear();
                hashSet = null;
            }
        };

        try {
            // Phase 1: Build hash set/table on the right subquery
            for await (const rightRow of rightChild.execute(rightCtx)) {
                if ((++iterState.count & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterState.count);
                }
                buildRowCount += 1;

                const rightSourceRow = !this.useProjectedRightKey && rightRow && Object.hasOwn(rightRow, '_sourceRow')
                    ? rightRow._sourceRow
                    : rightRow;

                const hashKey = await computeSemiAntiHashKey({
                    row: this.useProjectedRightKey ? rightRow : rightSourceRow,
                    keys: this.rightKeys,
                    singleKey: rightRowKey,
                    evalCtx: rightCtx,
                    useAsync: rightKeysHaveSubquery,
                    useProjectedKey: this.useProjectedRightKey,
                    outerRow: null
                });

                if (hashKey === null) {
                    if (isNotInMode) {
                        // In SQL 3VL, any NULL in NOT IN / <> ALL forces every probe row to evaluate to FALSE/UNKNOWN.
                        hasNullBuild = true;
                        break;
                    }
                    continue;
                }

                nonNullBuildCount += 1;

                if (!spilled) {
                    if (hasResidual) {
                        buildMemBytes += estimateSemiAntiBuildBytes(hashKey, rightSourceRow);
                        let bucket = hashMap.get(hashKey);
                        if (!bucket) {
                            bucket = [];
                            hashMap.set(hashKey, bucket);
                        }
                        bucket.push(rightSourceRow);
                    } else {
                        if (hashSet.has(hashKey)) {
                            continue;
                        }
                        hashSet.add(hashKey);
                        buildMemBytes += estimateSemiAntiBuildBytes(hashKey, null);
                    }

                    if (buildMemBytes > workMemBytes) {
                        await transitionToSpill();
                    }
                } else {
                    const partIdx = hashPartitionIndex(hashKey, GRACE_HASH_PARTITIONS);
                    const record = hasResidual
                        ? { k: hashKey, r: serializeSpillValue(rightSourceRow) }
                        : { k: hashKey };
                    await buildWriters[partIdx].writeRecord(record);
                }
            }

            const stats = {
                spilled,
                spillDir,
                buildRows: buildRowCount,
                hasNullBuild,
                probeRows: 0,
                partitions: spilled ? GRACE_HASH_PARTITIONS : 0,
                repartitions: 0
            };
            this.lastExecutionStats = stats;

            if (isNotInMode && hasNullBuild) {
                return;
            }

            // Empty build (or all-NULL build in NOT_EXISTS mode): every left row passes, including NULL keys.
            if (nonNullBuildCount === 0) {
                for await (const leftRow of leftChild.execute(ctx)) {
                    if ((++iterState.count & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterState.count);
                    }
                    probeRowCount += 1;
                    stats.probeRows = probeRowCount;
                    yield leftRow;
                }
                return;
            }

            if (!spilled) {
                for await (const leftRow of leftChild.execute(ctx)) {
                    if ((++iterState.count & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterState.count);
                    }
                    probeRowCount += 1;
                    stats.probeRows = probeRowCount;

                    const hashKey = await computeSemiAntiHashKey({
                        row: leftRow,
                        keys: this.leftKeys,
                        singleKey: leftRowKey,
                        evalCtx: ctx,
                        useAsync: leftKeysHaveSubquery,
                        useProjectedKey: false,
                        outerRow: ctx.outerRow || null
                    });

                    if (hashKey === null) {
                        // NOT_IN with non-empty right rejects NULL left keys; NOT_EXISTS accepts them.
                        if (!isNotInMode) {
                            yield leftRow;
                        }
                        continue;
                    }

                    if (hasResidual) {
                        const bucket = hashMap.get(hashKey);
                        if (!bucket) {
                            yield leftRow;
                            continue;
                        }
                        let anyMatched = false;
                        for (const rightSourceRow of bucket) {
                            if ((++iterState.count & 0xff) === 0) {
                                // eslint-disable-next-line no-await-in-loop
                                await checkCancellationAndYield(ctx.session, iterState.count);
                            }
                            // eslint-disable-next-line no-await-in-loop
                            if (await passesResidual(leftRow, rightSourceRow)) {
                                anyMatched = true;
                                break;
                            }
                        }
                        if (!anyMatched) {
                            yield leftRow;
                        }
                    } else if (!hashSet.has(hashKey)) {
                        yield leftRow;
                    }
                }
                return;
            }

            // Phase 2: Grace Hash Anti-Join spill path
            const buildPartitionHasData = buildWriters.map(w => w.hasData);
            const buildPartitionBytes = buildWriters.map(w => w.bytesWritten);
            await closeAllWriters(buildWriters);
            buildWriters = null;

            probeWriters = Array.from(
                { length: GRACE_HASH_PARTITIONS },
                (_, idx) => new SpillFileWriter(path.join(spillDir, `probe-${idx}.ndjson`), { budget: spillBudget })
            );

            for await (const leftRow of leftChild.execute(ctx)) {
                if ((++iterState.count & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterState.count);
                }
                probeRowCount += 1;
                stats.probeRows = probeRowCount;

                const hashKey = await computeSemiAntiHashKey({
                    row: leftRow,
                    keys: this.leftKeys,
                    singleKey: leftRowKey,
                    evalCtx: ctx,
                    useAsync: leftKeysHaveSubquery,
                    useProjectedKey: false,
                    outerRow: ctx.outerRow || null
                });

                if (hashKey === null) {
                    if (!isNotInMode) {
                        yield leftRow;
                    }
                    continue;
                }
                const partIdx = hashPartitionIndex(hashKey, GRACE_HASH_PARTITIONS);
                await probeWriters[partIdx].writeRecord({ k: hashKey, r: serializeSpillValue(leftRow) });
            }

            const probePartitionHasData = probeWriters.map(w => w.hasData);
            const probePartitionBytes = probeWriters.map(w => w.bytesWritten);
            await closeAllWriters(probeWriters);
            probeWriters = null;

            yield* executeSpilledPartitions({
                mode: 'ANTI',
                spillDir,
                buildPartitionHasData,
                buildPartitionBytes,
                probePartitionHasData,
                probePartitionBytes,
                workMemBytes,
                spillBudget,
                hasResidual,
                passesResidual,
                session: ctx.session,
                iterState,
                spillMeta
            });
            stats.repartitions = spillMeta.repartitions;
        } finally {
            await closeAllWriters(buildWriters);
            await closeAllWriters(probeWriters);
            if (spillDir) {
                await fs.promises.rm(spillDir, { recursive: true, force: true }).catch(() => {});
            }
        }
    }
}
