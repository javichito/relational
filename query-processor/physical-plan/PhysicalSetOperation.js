import fs from 'fs';
import path from 'path';
import { parseWorkMemBytes } from '../../execution-engine/GucRegistry.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { serializeKeyValue } from '../../execution-engine/ValueUtils.js';
import { PhysicalNode } from './PhysicalNode.js';
import {
    createSpillDir,
    createSpillBudget,
    estimateValueBytes,
    hashPartitionIndex,
    serializeSpillValue,
    deserializeSpillValue,
    SpillFileWriter,
    readSpillRecords,
    closeAllWriters
} from './SpillUtils.js';

const SET_OP_SPILL_PARTITIONS = 16;
const SET_OP_ENTRY_OVERHEAD_BYTES = 96;
const MAX_SPILL_DEPTH = 4;

/**
 * Implements UNION, INTERSECT, and EXCEPT set operations with ALL/DISTINCT semantics,
 * bounding memory to `work_mem` via hash-partitioned spill-to-disk and enforcing `temp_file_limit`.
 * Both children must be fully projected (yielding `{ _projected: [...] }` rows).
 */
export class PhysicalSetOperation extends PhysicalNode {
    /**
     * @param {PhysicalNode} left - Left child physical operator
     * @param {PhysicalNode} right - Right child physical operator
     * @param {'UNION'|'INTERSECT'|'EXCEPT'} operator - Set algebra operator
     * @param {boolean} all - True for ALL multiset semantics, false for DISTINCT
     * @param {Array<Object>} selectList - Leftmost projection descriptors
     */
    constructor(left, right, operator, all, selectList) {
        super('PhysicalSetOperation', [left, right]);
        this.operator = operator;
        this.all = all;
        this.selectList = selectList;
        this.lastExecutionStats = null;
    }

    /**
     * Executes the set operation within `work_mem`, transparently spilling hash partitions
     * to temporary NDJSON files when state exceeds `work_mem`.
     * @param {Object} ctx - Execution context
     * @yields {Object} Projected row `{ _projected: [...] }`
     */
    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;

        if (this.operator === 'UNION') {
            yield* this._executeUnion(leftChild, rightChild, ctx);
        } else if (this.operator === 'INTERSECT') {
            yield* this._executeIntersectOrExcept(leftChild, rightChild, ctx, 'INTERSECT');
        } else if (this.operator === 'EXCEPT') {
            yield* this._executeIntersectOrExcept(leftChild, rightChild, ctx, 'EXCEPT');
        }
    }

    async *_executeUnion(left, right, ctx) {
        let iterCount = 0;
        let leftRows = 0;
        let rightRows = 0;
        checkCancellation(ctx.session);

        if (this.all) {
            this.lastExecutionStats = { spilled: false, spillDir: null, leftRows: 0, rightRows: 0, partitions: 0, repartitions: 0 };
            for await (const row of left.execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                leftRows += 1;
                yield row;
            }
            for await (const row of right.execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                rightRows += 1;
                yield row;
            }
            this.lastExecutionStats.leftRows = leftRows;
            this.lastExecutionStats.rightRows = rightRows;
            return;
        }

        const workMemBytes = parseWorkMemBytes(ctx.workMem ?? ctx.gucs?.getOrNull('work_mem'));
        const spillBudget = createSpillBudget(ctx);
        const entries = new Map();
        let memBytes = 0;
        let spilled = false;
        let spillDir = null;
        let writers = null;
        let subPartSeq = 0;
        let repartitions = 0;

        const flushToPartitions = async () => {
            if (entries.size === 0) return;
            if (!spillDir) {
                spillDir = await createSpillDir('setop');
            }
            if (!writers) {
                writers = Array.from(
                    { length: SET_OP_SPILL_PARTITIONS },
                    (_, idx) => new SpillFileWriter(path.join(spillDir, `union-${idx}.ndjson`), { budget: spillBudget })
                );
            }
            spilled = true;
            for (const [key, row] of entries.entries()) {
                const partIdx = hashPartitionIndex(key, SET_OP_SPILL_PARTITIONS);
                // eslint-disable-next-line no-await-in-loop
                await writers[partIdx].writeRecord({ k: key, r: serializeSpillValue(row) });
            }
            entries.clear();
            memBytes = 0;
        };

        const processUnionPartition = async function* processUnionPartition(partPath, depth) {
            const seen = new Map();
            let partMemBytes = 0;
            let subWriters = null;
            let subPaths = null;
            const seed = depth + 1;

            try {
                for await (const rec of readSpillRecords(partPath)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    if (subWriters) {
                        const subIdx = hashPartitionIndex(rec.k, SET_OP_SPILL_PARTITIONS, seed);
                        await subWriters[subIdx].writeRecord(rec);
                        continue;
                    }
                    if (seen.has(rec.k)) {
                        continue;
                    }
                    const row = deserializeSpillValue(rec.r);
                    seen.set(rec.k, row);
                    partMemBytes += SET_OP_ENTRY_OVERHEAD_BYTES + rec.k.length * 2 + estimateValueBytes(row);

                    if (depth < MAX_SPILL_DEPTH && partMemBytes > workMemBytes && seen.size > 1) {
                        const seqId = subPartSeq++;
                        subPaths = Array.from(
                            { length: SET_OP_SPILL_PARTITIONS },
                            (_, idx) => path.join(spillDir, `union-sub-${seqId}-${idx}.ndjson`)
                        );
                        subWriters = subPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                        repartitions += 1;
                        if (this.lastExecutionStats) {
                            this.lastExecutionStats.repartitions = repartitions;
                        }
                        for (const [k, r] of seen.entries()) {
                            const subIdx = hashPartitionIndex(k, SET_OP_SPILL_PARTITIONS, seed);
                            // eslint-disable-next-line no-await-in-loop
                            await subWriters[subIdx].writeRecord({ k, r: serializeSpillValue(r) });
                        }
                        seen.clear();
                        partMemBytes = 0;
                    }
                }

                if (subWriters) {
                    const subHasData = subWriters.map(w => w.hasData);
                    const subBytes = subWriters.map(w => w.bytesWritten);
                    await closeAllWriters(subWriters);
                    subWriters = null;
                    for (let s = 0; s < SET_OP_SPILL_PARTITIONS; s++) {
                        if (!subHasData[s]) continue;
                        yield* processUnionPartition.call(this, subPaths[s], depth + 1);
                        // eslint-disable-next-line no-await-in-loop
                        await fs.promises.unlink(subPaths[s]).catch(() => {});
                        spillBudget.release(subBytes[s]);
                    }
                    return;
                }

                for (const row of seen.values()) {
                    if ((++iterCount & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    yield row;
                }
            } finally {
                if (subWriters) {
                    await closeAllWriters(subWriters);
                }
            }
        };

        try {
            const ingestStream = async (child, isLeft) => {
                for await (const row of child.execute(ctx)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    if (isLeft) leftRows += 1;
                    else rightRows += 1;

                    const key = this._rowKey(row);
                    if (entries.has(key)) {
                        continue;
                    }
                    entries.set(key, row);
                    memBytes += SET_OP_ENTRY_OVERHEAD_BYTES + key.length * 2 + estimateValueBytes(row);
                    if (memBytes > workMemBytes) {
                        await flushToPartitions();
                    }
                }
            };

            await ingestStream(left, true);
            await ingestStream(right, false);

            if (!spilled) {
                this.lastExecutionStats = {
                    spilled: false,
                    spillDir: null,
                    leftRows,
                    rightRows,
                    partitions: 0,
                    repartitions: 0
                };
                for (const row of entries.values()) {
                    if ((++iterCount & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    yield row;
                }
                return;
            }

            await flushToPartitions();
            const hasData = writers.map(w => w.hasData);
            const partBytes = writers.map(w => w.bytesWritten);
            await closeAllWriters(writers);
            writers = null;

            this.lastExecutionStats = {
                spilled: true,
                spillDir,
                leftRows,
                rightRows,
                partitions: SET_OP_SPILL_PARTITIONS,
                repartitions: 0
            };

            for (let p = 0; p < SET_OP_SPILL_PARTITIONS; p++) {
                if (!hasData[p]) continue;
                const partPath = path.join(spillDir, `union-${p}.ndjson`);
                yield* processUnionPartition.call(this, partPath, 0);
                // eslint-disable-next-line no-await-in-loop
                await fs.promises.unlink(partPath).catch(() => {});
                spillBudget.release(partBytes[p]);
            }
        } finally {
            await closeAllWriters(writers);
            if (spillDir) {
                await fs.promises.rm(spillDir, { recursive: true, force: true }).catch(() => {});
            }
        }
    }

    async *_executeIntersectOrExcept(left, right, ctx, kind) {
        const workMemBytes = parseWorkMemBytes(ctx.workMem ?? ctx.gucs?.getOrNull('work_mem'));
        const spillBudget = createSpillBudget(ctx);
        const isIntersect = kind === 'INTERSECT';

        let iterCount = 0;
        let leftRows = 0;
        let rightRows = 0;
        let spilled = false;
        let spillDir = null;
        let rightWriters = null;
        let leftWriters = null;
        let subPartSeq = 0;
        let repartitions = 0;

        const rightCounts = new Map();
        let rightMemBytes = 0;

        const ensureSpillDir = async () => {
            if (!spillDir) {
                spillDir = await createSpillDir('setop');
            }
        };

        const flushRightCountsToSpill = async () => {
            await ensureSpillDir();
            if (!rightWriters) {
                rightWriters = Array.from(
                    { length: SET_OP_SPILL_PARTITIONS },
                    (_, idx) => new SpillFileWriter(path.join(spillDir, `right-${idx}.ndjson`), { budget: spillBudget })
                );
            }
            spilled = true;
            for (const [k, c] of rightCounts.entries()) {
                const partIdx = hashPartitionIndex(k, SET_OP_SPILL_PARTITIONS);
                // eslint-disable-next-line no-await-in-loop
                await rightWriters[partIdx].writeRecord({ k, c });
            }
            rightCounts.clear();
            rightMemBytes = 0;
        };

        const processPartition = async function* processPartition(leftFile, rightFile, depth) {
            const partRightCounts = new Map();
            let partMemBytes = 0;
            let subRightWriters = null;
            let subLeftWriters = null;
            let subRightPaths = null;
            let subLeftPaths = null;
            const seed = depth + 1;

            try {
                if (rightFile) {
                    for await (const rec of readSpillRecords(rightFile)) {
                        if ((++iterCount & 0xff) === 0) {
                            await checkCancellationAndYield(ctx.session, iterCount);
                        }
                        if (subRightWriters) {
                            const subIdx = hashPartitionIndex(rec.k, SET_OP_SPILL_PARTITIONS, seed);
                            await subRightWriters[subIdx].writeRecord(rec);
                            continue;
                        }
                        const prev = partRightCounts.get(rec.k);
                        if (prev === undefined) {
                            partRightCounts.set(rec.k, rec.c);
                            partMemBytes += SET_OP_ENTRY_OVERHEAD_BYTES + rec.k.length * 2;
                        } else {
                            partRightCounts.set(rec.k, prev + rec.c);
                        }

                        if (depth < MAX_SPILL_DEPTH && partMemBytes > workMemBytes && partRightCounts.size > 1) {
                            const seqId = subPartSeq++;
                            subRightPaths = Array.from(
                                { length: SET_OP_SPILL_PARTITIONS },
                                (_, idx) => path.join(spillDir, `right-sub-${seqId}-${idx}.ndjson`)
                            );
                            subRightWriters = subRightPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                            repartitions += 1;
                            if (this.lastExecutionStats) {
                                this.lastExecutionStats.repartitions = repartitions;
                            }
                            for (const [k, c] of partRightCounts.entries()) {
                                const subIdx = hashPartitionIndex(k, SET_OP_SPILL_PARTITIONS, seed);
                                // eslint-disable-next-line no-await-in-loop
                                await subRightWriters[subIdx].writeRecord({ k, c });
                            }
                            partRightCounts.clear();
                            partMemBytes = 0;
                        }
                    }
                }

                const spillSubPartitionsAndRecurse = async function* spillSubPartitionsAndRecurse(initialLeftEntries) {
                    const seqId = subPartSeq++;
                    subLeftPaths = Array.from(
                        { length: SET_OP_SPILL_PARTITIONS },
                        (_, idx) => path.join(spillDir, `left-sub-${seqId}-${idx}.ndjson`)
                    );
                    subLeftWriters = subLeftPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));

                    if (initialLeftEntries) {
                        for (const [k, r] of initialLeftEntries.entries()) {
                            const subIdx = hashPartitionIndex(k, SET_OP_SPILL_PARTITIONS, seed);
                            // eslint-disable-next-line no-await-in-loop
                            await subLeftWriters[subIdx].writeRecord({ k, r: serializeSpillValue(r) });
                        }
                        initialLeftEntries.clear();
                    }

                    const subRightHasData = subRightWriters.map(w => w.hasData);
                    const subRightBytes = subRightWriters.map(w => w.bytesWritten);
                    await closeAllWriters(subRightWriters);
                    subRightWriters = null;

                    if (leftFile) {
                        for await (const rec of readSpillRecords(leftFile)) {
                            if ((++iterCount & 0xff) === 0) {
                                await checkCancellationAndYield(ctx.session, iterCount);
                            }
                            const subIdx = hashPartitionIndex(rec.k, SET_OP_SPILL_PARTITIONS, seed);
                            await subLeftWriters[subIdx].writeRecord(rec);
                        }
                    }

                    const subLeftHasData = subLeftWriters.map(w => w.hasData);
                    const subLeftBytes = subLeftWriters.map(w => w.bytesWritten);
                    await closeAllWriters(subLeftWriters);
                    subLeftWriters = null;

                    for (let s = 0; s < SET_OP_SPILL_PARTITIONS; s++) {
                        const sHasLeft = subLeftHasData[s];
                        const sHasRight = subRightHasData[s];
                        if (sHasLeft) {
                            if (!sHasRight && isIntersect) {
                                // INTERSECT with empty right sub-partition emits nothing
                            } else {
                                yield* processPartition.call(
                                    this,
                                    subLeftPaths[s],
                                    sHasRight ? subRightPaths[s] : null,
                                    depth + 1
                                );
                            }
                        }
                        if (sHasLeft) {
                            // eslint-disable-next-line no-await-in-loop
                            await fs.promises.unlink(subLeftPaths[s]).catch(() => {});
                            spillBudget.release(subLeftBytes[s]);
                        }
                        if (sHasRight) {
                            // eslint-disable-next-line no-await-in-loop
                            await fs.promises.unlink(subRightPaths[s]).catch(() => {});
                            spillBudget.release(subRightBytes[s]);
                        }
                    }
                };

                if (subRightWriters) {
                    yield* spillSubPartitionsAndRecurse.call(this, null);
                    return;
                }

                if (!leftFile) {
                    return;
                }

                if (this.all) {
                    for await (const rec of readSpillRecords(leftFile)) {
                        if ((++iterCount & 0xff) === 0) {
                            await checkCancellationAndYield(ctx.session, iterCount);
                        }
                        const count = partRightCounts.get(rec.k) || 0;
                        if (isIntersect) {
                            if (count > 0) {
                                partRightCounts.set(rec.k, count - 1);
                                yield deserializeSpillValue(rec.r);
                            }
                        } else if (count > 0) {
                            partRightCounts.set(rec.k, count - 1);
                        } else {
                            yield deserializeSpillValue(rec.r);
                        }
                    }
                    return;
                }

                // DISTINCT mode: deduplicate emitted keys within this partition; re-partition if dedup state overflows work_mem
                const emitted = new Map();
                let emittedMemBytes = 0;
                const seqIdForLateSpill = subPartSeq;

                for await (const rec of readSpillRecords(leftFile)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    if (subLeftWriters) {
                        const subIdx = hashPartitionIndex(rec.k, SET_OP_SPILL_PARTITIONS, seed);
                        await subLeftWriters[subIdx].writeRecord(rec);
                        continue;
                    }

                    const inRight = (partRightCounts.get(rec.k) || 0) > 0;
                    const matches = isIntersect ? inRight : !inRight;
                    if (!matches || emitted.has(rec.k)) {
                        continue;
                    }

                    const row = deserializeSpillValue(rec.r);
                    emitted.set(rec.k, row);
                    emittedMemBytes += SET_OP_ENTRY_OVERHEAD_BYTES + rec.k.length * 2 + estimateValueBytes(row);

                    if (depth < MAX_SPILL_DEPTH && (partMemBytes + emittedMemBytes) > workMemBytes && emitted.size > 1) {
                        const rSeq = subPartSeq++;
                        subRightPaths = Array.from(
                            { length: SET_OP_SPILL_PARTITIONS },
                            (_, idx) => path.join(spillDir, `right-late-${rSeq}-${idx}.ndjson`)
                        );
                        subRightWriters = subRightPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                        for (const [k, c] of partRightCounts.entries()) {
                            const subIdx = hashPartitionIndex(k, SET_OP_SPILL_PARTITIONS, seed);
                            // eslint-disable-next-line no-await-in-loop
                            await subRightWriters[subIdx].writeRecord({ k, c });
                        }
                        partRightCounts.clear();

                        const lSeq = subPartSeq++;
                        subLeftPaths = Array.from(
                            { length: SET_OP_SPILL_PARTITIONS },
                            (_, idx) => path.join(spillDir, `left-late-${lSeq}-${idx}.ndjson`)
                        );
                        subLeftWriters = subLeftPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                        for (const [k, r] of emitted.entries()) {
                            const subIdx = hashPartitionIndex(k, SET_OP_SPILL_PARTITIONS, seed);
                            // eslint-disable-next-line no-await-in-loop
                            await subLeftWriters[subIdx].writeRecord({ k, r: serializeSpillValue(r) });
                        }
                        emitted.clear();
                        repartitions += 1;
                        if (this.lastExecutionStats) {
                            this.lastExecutionStats.repartitions = repartitions;
                        }
                    }
                }

                if (subLeftWriters && subRightWriters) {
                    const subRightHasData = subRightWriters.map(w => w.hasData);
                    const subRightBytes = subRightWriters.map(w => w.bytesWritten);
                    const subLeftHasData = subLeftWriters.map(w => w.hasData);
                    const subLeftBytes = subLeftWriters.map(w => w.bytesWritten);
                    await closeAllWriters(subRightWriters);
                    await closeAllWriters(subLeftWriters);
                    subRightWriters = null;
                    subLeftWriters = null;

                    for (let s = 0; s < SET_OP_SPILL_PARTITIONS; s++) {
                        if (subLeftHasData[s]) {
                            if (subRightHasData[s] || !isIntersect) {
                                yield* processPartition.call(
                                    this,
                                    subLeftPaths[s],
                                    subRightHasData[s] ? subRightPaths[s] : null,
                                    depth + 1
                                );
                            }
                        }
                        if (subLeftHasData[s]) {
                            // eslint-disable-next-line no-await-in-loop
                            await fs.promises.unlink(subLeftPaths[s]).catch(() => {});
                            spillBudget.release(subLeftBytes[s]);
                        }
                        if (subRightHasData[s]) {
                            // eslint-disable-next-line no-await-in-loop
                            await fs.promises.unlink(subRightPaths[s]).catch(() => {});
                            spillBudget.release(subRightBytes[s]);
                        }
                    }
                    void seqIdForLateSpill;
                    return;
                }

                for (const row of emitted.values()) {
                    if ((++iterCount & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    yield row;
                }
            } finally {
                if (subRightWriters) await closeAllWriters(subRightWriters);
                if (subLeftWriters) await closeAllWriters(subLeftWriters);
            }
        };

        try {
            checkCancellation(ctx.session);

            // Phase 1: Build frequency map from right side (spilling to partitions if exceeding work_mem)
            for await (const row of right.execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                rightRows += 1;
                const key = this._rowKey(row);
                const prev = rightCounts.get(key);
                if (prev === undefined) {
                    rightCounts.set(key, 1);
                    rightMemBytes += SET_OP_ENTRY_OVERHEAD_BYTES + key.length * 2;
                    if (rightMemBytes > workMemBytes) {
                        await flushRightCountsToSpill();
                    }
                } else {
                    rightCounts.set(key, prev + 1);
                }
            }

            if (!spilled) {
                if (this.all) {
                    this.lastExecutionStats = {
                        spilled: false,
                        spillDir: null,
                        leftRows: 0,
                        rightRows,
                        partitions: 0,
                        repartitions: 0
                    };
                    for await (const row of left.execute(ctx)) {
                        if ((++iterCount & 0xff) === 0) {
                            await checkCancellationAndYield(ctx.session, iterCount);
                        }
                        leftRows += 1;
                        const key = this._rowKey(row);
                        const count = rightCounts.get(key) || 0;
                        if (isIntersect) {
                            if (count > 0) {
                                rightCounts.set(key, count - 1);
                                yield row;
                            }
                        } else if (count > 0) {
                            rightCounts.set(key, count - 1);
                        } else {
                            yield row;
                        }
                    }
                    this.lastExecutionStats.leftRows = leftRows;
                    return;
                }

                // In-memory DISTINCT path: buffer emitted rows so we can seamlessly spill if left dedup exceeds work_mem
                const emitted = new Map();
                let emittedMemBytes = 0;

                for await (const row of left.execute(ctx)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    leftRows += 1;
                    const key = this._rowKey(row);

                    if (spilled) {
                        const partIdx = hashPartitionIndex(key, SET_OP_SPILL_PARTITIONS);
                        await leftWriters[partIdx].writeRecord({ k: key, r: serializeSpillValue(row) });
                        continue;
                    }

                    const inRight = (rightCounts.get(key) || 0) > 0;
                    const matches = isIntersect ? inRight : !inRight;
                    if (!matches || emitted.has(key)) {
                        continue;
                    }
                    emitted.set(key, row);
                    emittedMemBytes += SET_OP_ENTRY_OVERHEAD_BYTES + key.length * 2 + estimateValueBytes(row);

                    if ((rightMemBytes + emittedMemBytes) > workMemBytes) {
                        await flushRightCountsToSpill();
                        leftWriters = Array.from(
                            { length: SET_OP_SPILL_PARTITIONS },
                            (_, idx) => new SpillFileWriter(path.join(spillDir, `left-${idx}.ndjson`), { budget: spillBudget })
                        );
                        for (const [k, r] of emitted.entries()) {
                            const partIdx = hashPartitionIndex(k, SET_OP_SPILL_PARTITIONS);
                            // eslint-disable-next-line no-await-in-loop
                            await leftWriters[partIdx].writeRecord({ k, r: serializeSpillValue(r) });
                        }
                        emitted.clear();
                        emittedMemBytes = 0;
                    }
                }

                if (!spilled) {
                    this.lastExecutionStats = {
                        spilled: false,
                        spillDir: null,
                        leftRows,
                        rightRows,
                        partitions: 0,
                        repartitions: 0
                    };
                    for (const row of emitted.values()) {
                        if ((++iterCount & 0xff) === 0) {
                            // eslint-disable-next-line no-await-in-loop
                            await checkCancellationAndYield(ctx.session, iterCount);
                        }
                        yield row;
                    }
                    return;
                }
            } else {
                // Right spilled during Phase 1: flush remaining rightCounts, then partition all of left
                await flushRightCountsToSpill();
                leftWriters = Array.from(
                    { length: SET_OP_SPILL_PARTITIONS },
                    (_, idx) => new SpillFileWriter(path.join(spillDir, `left-${idx}.ndjson`), { budget: spillBudget })
                );
                for await (const row of left.execute(ctx)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    leftRows += 1;
                    const key = this._rowKey(row);
                    const partIdx = hashPartitionIndex(key, SET_OP_SPILL_PARTITIONS);
                    await leftWriters[partIdx].writeRecord({ k: key, r: serializeSpillValue(row) });
                }
            }

            const rightHasData = rightWriters.map(w => w.hasData);
            const rightBytes = rightWriters.map(w => w.bytesWritten);
            const leftHasData = leftWriters.map(w => w.hasData);
            const leftBytes = leftWriters.map(w => w.bytesWritten);
            await closeAllWriters(rightWriters);
            await closeAllWriters(leftWriters);
            rightWriters = null;
            leftWriters = null;

            this.lastExecutionStats = {
                spilled: true,
                spillDir,
                leftRows,
                rightRows,
                partitions: SET_OP_SPILL_PARTITIONS,
                repartitions: 0
            };

            for (let p = 0; p < SET_OP_SPILL_PARTITIONS; p++) {
                const rPath = path.join(spillDir, `right-${p}.ndjson`);
                const lPath = path.join(spillDir, `left-${p}.ndjson`);

                if (leftHasData[p]) {
                    if (rightHasData[p] || !isIntersect) {
                        yield* processPartition.call(
                            this,
                            lPath,
                            rightHasData[p] ? rPath : null,
                            0
                        );
                    }
                }
                if (leftHasData[p]) {
                    // eslint-disable-next-line no-await-in-loop
                    await fs.promises.unlink(lPath).catch(() => {});
                    spillBudget.release(leftBytes[p]);
                }
                if (rightHasData[p]) {
                    // eslint-disable-next-line no-await-in-loop
                    await fs.promises.unlink(rPath).catch(() => {});
                    spillBudget.release(rightBytes[p]);
                }
            }
        } finally {
            await closeAllWriters(rightWriters);
            await closeAllWriters(leftWriters);
            if (spillDir) {
                await fs.promises.rm(spillDir, { recursive: true, force: true }).catch(() => {});
            }
        }
    }

    /**
     * Serializes a row's projected values for identity comparison across all SQL types
     * (including BigInt, Decimal, temporal wrappers, and NULL).
     * @param {Object} row - A row with `_projected` array.
     * @returns {string} Serialized row key.
     */
    _rowKey(row) {
        return serializeKeyValue(Array.isArray(row?._projected) ? row._projected : row);
    }

    toString() {
        return `SetOperation [${this.operator}${this.all ? ' ALL' : ''}]`;
    }
}
