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

const DISTINCT_SPILL_PARTITIONS = 16;
const DISTINCT_ENTRY_OVERHEAD_BYTES = 96;

/**
 * Hash-based SELECT DISTINCT deduplication operator that keeps distinct tuples in memory
 * while state fits within `work_mem` and transparently spills to hash-partitioned NDJSON
 * files otherwise. Uses canonical key serialization so `NULL = NULL` and equivalent
 * `Decimal`, temporal, `UUID`, `JSONB`, and `Array` values deduplicate deterministically.
 */
export class PhysicalDistinct extends PhysicalNode {
    /**
     * @param {PhysicalNode} input - Child physical operator
     */
    constructor(input) {
        super('PhysicalDistinct', [input]);
        this.lastExecutionStats = null;
    }

    /**
     * Executes deduplication over the child stream within the active `work_mem` budget.
     * @param {Object} ctx - Execution context
     * @yields {Object|Array} Deduplicated row
     */
    async *execute(ctx) {
        const workMemBytes = parseWorkMemBytes(ctx.workMem ?? ctx.gucs?.getOrNull('work_mem'));
        const spillBudget = createSpillBudget(ctx);

        const entries = new Map();
        let memBytes = 0;
        let inputRows = 0;
        let distinctRows = 0;
        let spilled = false;
        let spillDir = null;
        let writers = null;
        let iterCount = 0;

        const flushToPartitions = async () => {
            if (entries.size === 0) return;
            if (!spillDir) {
                spillDir = await createSpillDir('distinct');
                writers = Array.from(
                    { length: DISTINCT_SPILL_PARTITIONS },
                    (_, idx) => new SpillFileWriter(path.join(spillDir, `part-${idx}.ndjson`), { budget: spillBudget })
                );
            }
            spilled = true;
            for (const [key, row] of entries.entries()) {
                const partIdx = hashPartitionIndex(key, DISTINCT_SPILL_PARTITIONS);
                // eslint-disable-next-line no-await-in-loop -- sequential buffered partition writes
                await writers[partIdx].writeRecord({
                    k: key,
                    r: serializeSpillValue(row)
                });
            }
            entries.clear();
            memBytes = 0;
        };

        try {
            checkCancellation(ctx.session);

            for await (const row of this.children[0].execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                inputRows += 1;

                const tuple = Array.isArray(row?._projected) ? row._projected : row;
                const key = serializeKeyValue(tuple);
                if (entries.has(key)) {
                    continue;
                }

                entries.set(key, row);
                memBytes += DISTINCT_ENTRY_OVERHEAD_BYTES + key.length * 2 + estimateValueBytes(row);

                if (memBytes > workMemBytes) {
                    await flushToPartitions();
                }
            }

            if (!spilled) {
                distinctRows = entries.size;
                this.lastExecutionStats = {
                    spilled: false,
                    spillDir: null,
                    inputRows,
                    distinctRows,
                    partitions: 0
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
            const partitionHasData = writers.map(w => w.hasData);
            const partitionBytes = writers.map(w => w.bytesWritten);
            await closeAllWriters(writers);
            writers = null;

            this.lastExecutionStats = {
                spilled: true,
                spillDir,
                inputRows,
                distinctRows: 0,
                partitions: DISTINCT_SPILL_PARTITIONS
            };

            for (let p = 0; p < DISTINCT_SPILL_PARTITIONS; p++) {
                if (!partitionHasData[p]) {
                    continue;
                }
                const partSeen = new Set();
                const partPath = path.join(spillDir, `part-${p}.ndjson`);

                // eslint-disable-next-line no-await-in-loop -- partition-by-partition dedup bounds memory usage
                for await (const rec of readSpillRecords(partPath)) {
                    if ((++iterCount & 0xff) === 0) {
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    if (partSeen.has(rec.k)) {
                        continue;
                    }
                    partSeen.add(rec.k);
                    distinctRows += 1;
                    this.lastExecutionStats.distinctRows = distinctRows;
                    yield deserializeSpillValue(rec.r);
                }
                // eslint-disable-next-line no-await-in-loop
                await fs.promises.unlink(partPath).catch(() => {});
                spillBudget.release(partitionBytes[p]);
            }
        } finally {
            await closeAllWriters(writers);
            if (spillDir) {
                await fs.promises.rm(spillDir, { recursive: true, force: true }).catch(() => {});
            }
        }
    }

    toString() {
        return 'Distinct';
    }
}
