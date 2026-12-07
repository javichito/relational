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
 * PhysicalHashSemiJoin - O(N + M) hash semi-join operator for `IN (SELECT ...)`,
 * `= ANY(SELECT ...)`, and uncorrelated or decorrelated `EXISTS (SELECT ...)`.
 * Builds a deduplicated hash set (or key-bucketed map when a correlated residual
 * predicate is attached) lazily on the right subquery plan using the live MVCC
 * snapshot, spilling to disk via Grace Hash partitioning when exceeding `work_mem`.
 * Streams the outer left child and emits each matching left row at most once.
 */
export class PhysicalHashSemiJoin extends PhysicalNode {
    /**
     * @param {PhysicalNode} left - Outer left child physical operator
     * @param {PhysicalNode} right - Inner subquery physical operator
     * @param {Array<Object>} [leftKeys=[]] - Bound join key expressions evaluated on left row
     * @param {Array<Object>} [rightKeys=[]] - Bound join key expressions evaluated on right row
     * @param {Object|null} [residualCondition=null] - Optional non-equi correlated residual predicate
     * @param {Object|null} [rightBoundQuery=null] - BoundSelect metadata for right-child execution context
     * @param {boolean} [useProjectedRightKey=false] - True for `IN` / `= ANY` (reads `rightRow._projected[0]`)
     */
    constructor(
        left,
        right,
        leftKeys = [],
        rightKeys = [],
        residualCondition = null,
        rightBoundQuery = null,
        useProjectedRightKey = false
    ) {
        super('PhysicalHashSemiJoin', [left, right]);
        this.leftKeys = Array.isArray(leftKeys) ? leftKeys : [leftKeys];
        this.rightKeys = Array.isArray(rightKeys) ? rightKeys : [rightKeys];
        this.residualCondition = residualCondition || null;
        this.rightBoundQuery = rightBoundQuery || null;
        this.useProjectedRightKey = Boolean(useProjectedRightKey);
        this.lastExecutionStats = null;
    }

    /**
     * Returns the EXPLAIN label for this hash semi-join operator.
     *
     * @returns {string}
     */
    toString() {
        return 'Hash Semi Join';
    }

    /**
     * Executes the semi-join lazily against the active query snapshot.
     *
     * @param {Object} ctx - Execution context
     * @yields {Array|Object} Original matching left row (preserved unchanged for downstream operators)
     */
    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;
        const rightCtx = await buildSubqueryContext(ctx, this.rightBoundQuery);
        const iterState = { count: 0 };
        checkCancellation(ctx.session);

        // Uncorrelated EXISTS (no join keys): check whether the right plan yields at least one row.
        if (!this.useProjectedRightKey && this.leftKeys.length === 0) {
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

            if (!hasAnyRight) {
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
        let probeRowCount = 0;
        let spilled = false;
        let spillDir = null;
        let buildWriters = null;
        let probeWriters = null;
        const spillMeta = { seq: 0, repartitions: 0 };

        const transitionToSpill = async () => {
            spilled = true;
            spillDir = await createSpillDir('hashsemijoin');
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
            // Phase 1: Build deduplicated hash set (or key buckets if residualCondition is present)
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

                // SQL NULL on the inner side can never satisfy an equi-join semi predicate.
                if (hashKey === null) {
                    continue;
                }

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
                probeRows: 0,
                partitions: spilled ? GRACE_HASH_PARTITIONS : 0,
                repartitions: 0
            };
            this.lastExecutionStats = stats;

            if (!spilled) {
                const isEmptyBuild = hasResidual ? hashMap.size === 0 : hashSet.size === 0;
                if (isEmptyBuild) {
                    return;
                }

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
                        continue;
                    }

                    if (hasResidual) {
                        const bucket = hashMap.get(hashKey);
                        if (!bucket) continue;
                        for (const rightSourceRow of bucket) {
                            if ((++iterState.count & 0xff) === 0) {
                                // eslint-disable-next-line no-await-in-loop
                                await checkCancellationAndYield(ctx.session, iterState.count);
                            }
                            // eslint-disable-next-line no-await-in-loop
                            if (await passesResidual(leftRow, rightSourceRow)) {
                                yield leftRow;
                                break;
                            }
                        }
                    } else if (hashSet.has(hashKey)) {
                        yield leftRow;
                    }
                }
                return;
            }

            // Phase 2: Grace Hash Semi-Join spill path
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
                mode: 'SEMI',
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
