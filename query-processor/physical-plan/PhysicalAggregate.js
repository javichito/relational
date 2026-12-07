import fs from 'fs';
import path from 'path';
import evaluateExpression, { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import {
    collectAggregateExpressions,
    validateAggSpecs,
    createInitialAggState,
    accumulateAggState,
    serializeAggState,
    mergePartialAggState,
    finalizeAggState,
    STAT_AGG_NAMES,
    toAggDecimal,
    addWelfordSample,
    mergeWelfordState
} from '../../execution-engine/AggregateUtils.js';
import { parseWorkMemBytes } from '../../execution-engine/GucRegistry.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import {
    Decimal,
    serializeKeyValue,
    toStorageValue,
    fromStorageValue
} from '../../execution-engine/ValueUtils.js';
import { analyzeBoundExpression } from '../optimizer/PredicatePushdown.js';
import { PhysicalNode } from './PhysicalNode.js';
import { PhysicalFilter } from './PhysicalFilter.js';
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

const AGG_SPILL_PARTITIONS = 16;
const AGG_GROUP_OVERHEAD_BYTES = 160;
const MAX_SPILL_DEPTH = 4;

/**
 * Evaluates a single expression synchronously or asynchronously depending on subquery presence.
 * @param {Object} expr
 * @param {boolean} hasSubquery
 * @param {Object|Array} evalRow
 * @param {Object} ctx
 * @returns {Promise<*>}
 */
async function evalAggSubExpr(expr, hasSubquery, evalRow, ctx) {
    if (hasSubquery && ctx.subqueryExecutor) {
        return evaluateExpressionAsync(
            ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
            ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
        );
    }
    return evaluateExpression(
        ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
        ctx.fromClause, false, ctx.session, ctx.params
    );
}

/**
 * Creates fresh accumulator states for each aggregate descriptor.
 * @param {Array<Object>} aggSpecs
 * @returns {Array<Object>}
 */
function createInitialStates(aggSpecs) {
    return aggSpecs.map(createInitialAggState);
}

/**
 * Updates one group's streaming accumulator states with one evaluated row (honoring `FILTER`)
 * and returns the approximate incremental heap growth in bytes.
 * @param {Array<Object>} aggSpecs
 * @param {Array<Object>} states
 * @param {Object|Array} evalRow
 * @param {Object} ctx
 * @returns {Promise<number>} Incremental bytes allocated
 */
async function accumulateRow(aggSpecs, states, evalRow, ctx) {
    let memDelta = 0;

    for (let i = 0; i < aggSpecs.length; i++) {
        const spec = aggSpecs[i];
        const state = states[i];

        if (spec.filter) {
            // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves subquery ordering
            const filterVal = await evalAggSubExpr(spec.filter, spec.filterHasSubquery, evalRow, ctx);
            if (filterVal !== true) {
                continue;
            }
        }

        if (spec.isStar) {
            state.count += 1;
            continue;
        }

        const vals = [];
        for (const argExpr of spec.argExprs) {
            // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves side-effect/subquery ordering
            vals.push(await evalAggSubExpr(argExpr, spec.hasSubquery, evalRow, ctx));
        }

        let sortKeys = null;
        if (spec.orderBy) {
            sortKeys = [];
            for (const o of spec.orderBy) {
                // eslint-disable-next-line no-await-in-loop
                sortKeys.push(await evalAggSubExpr(o.expression, spec.orderByHasSubquery, evalRow, ctx));
            }
        }

        memDelta += accumulateAggState(spec, state, vals, sortKeys, ctx.session);
    }

    return memDelta;
}

/**
 * Serializes partial accumulator states of one group into a JSON-safe payload for partition spilling.
 * @param {Array<Object>} aggSpecs
 * @param {Array<Object>} states
 * @returns {Array<Object>}
 */
function serializeStates(aggSpecs, states) {
    return states.map((state, i) => serializeAggState(aggSpecs[i], state));
}

/**
 * Merges a spilled partial state array into an existing in-memory target state array.
 * @param {Array<Object>} aggSpecs
 * @param {Array<Object>} targetStates
 * @param {Array<Object>} partialStates
 */
function mergePartialStates(aggSpecs, targetStates, partialStates) {
    for (let i = 0; i < aggSpecs.length; i++) {
        mergePartialAggState(aggSpecs[i], targetStates[i], partialStates[i]);
    }
}

/**
 * Computes final SQL aggregate outputs keyed by canonical expression signature.
 * @param {Array<Object>} aggSpecs
 * @param {Array<Object>} states
 * @returns {Map<string, *>}
 */
function finalizeAggResults(aggSpecs, states) {
    const results = new Map();
    for (let i = 0; i < aggSpecs.length; i++) {
        results.set(aggSpecs[i].key, finalizeAggState(aggSpecs[i], states[i]));
    }
    return results;
}

/**
 * Encodes a single `distinctMap` entry into a JSON-safe spill payload.
 * @param {Object} spec
 * @param {*} entry
 * @returns {*}
 */
function encodeDistinctSpillEntry(spec, entry) {
    const fn = spec.functionName;
    if (fn === 'STRING_AGG') {
        return {
            val: entry.val,
            delim: entry.delim,
            sortKeys: Array.isArray(entry.sortKeys) ? entry.sortKeys.map(toStorageValue) : null
        };
    }
    if (fn === 'ARRAY_AGG') {
        return {
            val: toStorageValue(entry.val),
            sortKeys: Array.isArray(entry.sortKeys) ? entry.sortKeys.map(toStorageValue) : null
        };
    }
    if (fn === 'JSON_AGG' || fn === 'JSONB_AGG') {
        return {
            val: entry.val,
            sortKeys: Array.isArray(entry.sortKeys) ? entry.sortKeys.map(toStorageValue) : null
        };
    }
    if (fn === 'JSON_OBJECT_AGG' || fn === 'JSONB_OBJECT_AGG') {
        return {
            key: entry.key,
            val: entry.val,
            sortKeys: Array.isArray(entry.sortKeys) ? entry.sortKeys.map(toStorageValue) : null
        };
    }
    return toStorageValue(entry);
}

/**
 * Restores a spilled `distinctMap` entry back to its runtime form.
 * @param {Object} spec
 * @param {*} raw
 * @returns {*}
 */
function decodeDistinctSpillEntry(spec, raw) {
    const fn = spec.functionName;
    if (fn === 'STRING_AGG') {
        return {
            val: raw.val,
            delim: raw.delim,
            sortKeys: Array.isArray(raw.sortKeys) ? raw.sortKeys.map(fromStorageValue) : null
        };
    }
    if (fn === 'ARRAY_AGG') {
        return {
            val: fromStorageValue(raw.val),
            sortKeys: Array.isArray(raw.sortKeys) ? raw.sortKeys.map(fromStorageValue) : null
        };
    }
    if (fn === 'JSON_AGG' || fn === 'JSONB_AGG') {
        return {
            val: raw.val,
            sortKeys: Array.isArray(raw.sortKeys) ? raw.sortKeys.map(fromStorageValue) : null
        };
    }
    if (fn === 'JSON_OBJECT_AGG' || fn === 'JSONB_OBJECT_AGG') {
        return {
            key: raw.key,
            val: raw.val,
            sortKeys: Array.isArray(raw.sortKeys) ? raw.sortKeys.map(fromStorageValue) : null
        };
    }
    return fromStorageValue(raw);
}

/**
 * Handles GROUP BY, HAVING, and implicit aggregation (e.g. SELECT COUNT(*) FROM t)
 * using O(1)-row-per-group streaming accumulators and `work_mem`-bounded hash spilling.
 */
export class PhysicalAggregate extends PhysicalNode {
    /**
     * @param {PhysicalNode|null} input - Child physical operator
     * @param {Array<Object>|null} groupByExprs - Bound GROUP BY expressions
     * @param {Object|null} havingExpr - Bound HAVING predicate
     * @param {boolean} hasAggregates - True when select/having/order references aggregate functions
     */
    constructor(input, groupByExprs, havingExpr, hasAggregates) {
        super('PhysicalAggregate', input ? [input] : []);
        this.groupByExprs = (Array.isArray(groupByExprs) && groupByExprs.length > 0) ? groupByExprs : null;
        this.havingExpr = havingExpr;
        this.hasAggregates = hasAggregates;
        this.lastExecutionStats = null;
    }

    /**
     * Evaluates this node's HAVING filter against a materialized or finalized group container.
     * @param {Object} groupObj
     * @param {Object} ctx
     * @param {boolean} havingHasSubquery
     * @returns {Promise<boolean>}
     * @private
     */
    async _passesHaving(groupObj, ctx, havingHasSubquery) {
        if (!this.havingExpr) {
            return true;
        }
        const evalGroup = ctx.outerRow ? { ...ctx.outerRow, ...groupObj } : groupObj;
        const havingValue = (havingHasSubquery && ctx.subqueryExecutor)
            ? await evaluateExpressionAsync(
                ctx.tables, this.havingExpr, evalGroup, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
            )
            : evaluateExpression(
                ctx.tables, this.havingExpr, evalGroup, ctx.columns, ctx.selectExpressions,
                ctx.fromClause, false, ctx.session, ctx.params
            );
        return Boolean(havingValue);
    }

    /**
     * Executes GROUP BY / aggregate evaluation within `work_mem`, spilling partial hash groups
     * to partitioned NDJSON files when high-cardinality GROUP BY state exceeds `work_mem`.
     * @param {Object} ctx - Execution context
     * @yields {Object} Group object compatible with `evaluateExpression`
     */
    async *execute(ctx) {
        const aggRoots = [
            ...(ctx.selectExpressions || []).map(se => se?.boundExpression ?? se?.expression ?? se),
            this.havingExpr,
            ...(ctx.fromClause?.distinctOn || []),
            ...(ctx.fromClause?.orderBy || []).map(o => o?.expression ?? o)
        ];
        const aggSpecs = collectAggregateExpressions(aggRoots);
        validateAggSpecs(aggSpecs);

        // Preserve raw group buffering when invoked directly in low-level unit tests without SELECT/HAVING metadata
        const bufferRawRows =
            aggSpecs.length === 0 &&
            (!ctx.selectExpressions || ctx.selectExpressions.length === 0) &&
            !this.havingExpr &&
            !ctx.fromClause;

        const workMemBytes = parseWorkMemBytes(ctx.workMem ?? ctx.gucs?.getOrNull('work_mem'));
        const spillBudget = createSpillBudget(ctx);
        const havingHasSubquery = Boolean(this.havingExpr && ctx.subqueryExecutor && analyzeBoundExpression(this.havingExpr).hasSubquery);
        const groupByHasSubquery = Boolean(
            this.groupByExprs && ctx.subqueryExecutor && this.groupByExprs.some(e => analyzeBoundExpression(e).hasSubquery)
        );
        const distinctSpecIndices = [];
        for (let i = 0; i < aggSpecs.length; i++) {
            if (aggSpecs[i].distinct && !aggSpecs[i].isStar) {
                distinctSpecIndices.push(i);
            }
        }

        const groups = new Map();
        let memBytes = 0;
        let inputRows = 0;
        let groupCount = 0;
        let spilled = false;
        let distinctSpilled = false;
        let spillDir = null;
        let writers = null;
        /** @type {Map<number, SpillFileWriter[]>|null} */
        let distinctWriters = null;
        let subPartSeq = 0;
        let repartitions = 0;

        const flushGroupsToSpill = async () => {
            if (groups.size === 0) return;
            if (!spillDir) {
                spillDir = await createSpillDir('agg');
            }
            if (!writers) {
                writers = Array.from(
                    { length: AGG_SPILL_PARTITIONS },
                    (_, idx) => new SpillFileWriter(path.join(spillDir, `part-${idx}.ndjson`), { budget: spillBudget })
                );
            }
            spilled = true;
            for (const [groupKey, group] of groups.entries()) {
                const partIdx = hashPartitionIndex(groupKey, AGG_SPILL_PARTITIONS);
                // eslint-disable-next-line no-await-in-loop -- sequential buffered partition writes
                await writers[partIdx].writeRecord({
                    k: groupKey,
                    sampleRow: group.sampleRow !== null && group.sampleRow !== undefined
                        ? serializeSpillValue(group.sampleRow)
                        : null,
                    states: serializeStates(aggSpecs, group.states)
                });
            }
            groups.clear();
            memBytes = 0;
        };

        const flushUngroupedDistinctToSpill = async () => {
            const singleGroup = groups.get('SINGLE_GROUP');
            if (!singleGroup || distinctSpecIndices.length === 0) return;
            if (!spillDir) {
                spillDir = await createSpillDir('agg');
            }
            if (!distinctWriters) {
                distinctWriters = new Map();
                for (const specIdx of distinctSpecIndices) {
                    distinctWriters.set(
                        specIdx,
                        Array.from(
                            { length: AGG_SPILL_PARTITIONS },
                            (_, pIdx) => new SpillFileWriter(
                                path.join(spillDir, `dist-${specIdx}-p${pIdx}.ndjson`),
                                { budget: spillBudget }
                            )
                        )
                    );
                }
            }
            spilled = true;
            distinctSpilled = true;
            for (const specIdx of distinctSpecIndices) {
                const spec = aggSpecs[specIdx];
                const state = singleGroup.states[specIdx];
                const specWriters = distinctWriters.get(specIdx);
                if (spec.functionName === 'COUNT') {
                    for (const sk of state.distinctSet) {
                        const partIdx = hashPartitionIndex(sk, AGG_SPILL_PARTITIONS);
                        // eslint-disable-next-line no-await-in-loop -- sequential buffered partition writes
                        await specWriters[partIdx].writeRecord({ k: sk });
                    }
                    state.distinctSet.clear();
                } else {
                    for (const [sk, val] of state.distinctMap.entries()) {
                        const partIdx = hashPartitionIndex(sk, AGG_SPILL_PARTITIONS);
                        // eslint-disable-next-line no-await-in-loop -- sequential buffered partition writes
                        await specWriters[partIdx].writeRecord({ k: sk, v: encodeDistinctSpillEntry(spec, val) });
                    }
                    state.distinctMap.clear();
                }
            }
            memBytes = AGG_GROUP_OVERHEAD_BYTES;
        };

        const estimatePartialStatesBytes = (partialStates) => {
            let bytes = 0;
            for (const part of partialStates) {
                if (!part) continue;
                if (part.t === 'ds' && Array.isArray(part.keys)) {
                    for (const k of part.keys) bytes += 32 + k.length * 2;
                } else if (part.t === 'd' && Array.isArray(part.entries)) {
                    for (const [k, v] of part.entries) bytes += 48 + k.length * 2 + estimateValueBytes(v);
                } else {
                    bytes += 24;
                }
            }
            return bytes;
        };

        let iterCount = 0;

        const reduceDistinctPartition = async (partPath, spec, depth) => {
            const isCount = spec.functionName === 'COUNT';
            const isStat = STAT_AGG_NAMES.has(spec.functionName);
            const isSumAvg = spec.functionName === 'SUM' || spec.functionName === 'AVG';
            const seen = isCount ? new Set() : new Map();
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
                        const subIdx = hashPartitionIndex(rec.k, AGG_SPILL_PARTITIONS, seed);
                        await subWriters[subIdx].writeRecord(rec);
                        continue;
                    }
                    if (isCount) {
                        if (!seen.has(rec.k)) {
                            seen.add(rec.k);
                            partMemBytes += 32 + rec.k.length * 2;
                        }
                    } else if (!seen.has(rec.k)) {
                        const val = decodeDistinctSpillEntry(spec, rec.v);
                        seen.set(rec.k, val);
                        partMemBytes += 48 + rec.k.length * 2 + estimateValueBytes(val);
                    }

                    if (depth < MAX_SPILL_DEPTH && partMemBytes > workMemBytes && seen.size > 1) {
                        const seqId = subPartSeq++;
                        subPaths = Array.from(
                            { length: AGG_SPILL_PARTITIONS },
                            (_, idx) => path.join(spillDir, `dist-sub-${seqId}-${idx}.ndjson`)
                        );
                        subWriters = subPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                        repartitions += 1;
                        if (isCount) {
                            for (const sk of seen) {
                                const subIdx = hashPartitionIndex(sk, AGG_SPILL_PARTITIONS, seed);
                                // eslint-disable-next-line no-await-in-loop
                                await subWriters[subIdx].writeRecord({ k: sk });
                            }
                        } else {
                            for (const [sk, val] of seen.entries()) {
                                const subIdx = hashPartitionIndex(sk, AGG_SPILL_PARTITIONS, seed);
                                // eslint-disable-next-line no-await-in-loop
                                await subWriters[subIdx].writeRecord({ k: sk, v: encodeDistinctSpillEntry(spec, val) });
                            }
                        }
                        seen.clear();
                        partMemBytes = 0;
                    }
                }

                if (!subWriters) {
                    if (isCount) {
                        return { count: seen.size, sum: new Decimal(0), mean: new Decimal(0), m2: new Decimal(0), entries: [] };
                    }
                    if (isStat) {
                        const welford = { count: 0, mean: new Decimal(0), m2: new Decimal(0) };
                        for (const val of seen.values()) {
                            addWelfordSample(welford, toAggDecimal(val));
                        }
                        return { count: welford.count, sum: new Decimal(0), mean: welford.mean, m2: welford.m2, entries: [] };
                    }
                    if (isSumAvg) {
                        let sum = new Decimal(0);
                        for (const val of seen.values()) {
                            sum = sum.plus(toAggDecimal(val));
                        }
                        return { count: seen.size, sum, mean: new Decimal(0), m2: new Decimal(0), entries: [] };
                    }
                    return { count: seen.size, sum: new Decimal(0), mean: new Decimal(0), m2: new Decimal(0), entries: Array.from(seen.values()) };
                }

                const subHasData = subWriters.map(w => w.hasData);
                const subBytes = subWriters.map(w => w.bytesWritten);
                await closeAllWriters(subWriters);
                subWriters = null;

                let totalCount = 0;
                let totalSum = new Decimal(0);
                const totalWelford = { count: 0, mean: new Decimal(0), m2: new Decimal(0) };
                const totalEntries = [];
                for (let s = 0; s < AGG_SPILL_PARTITIONS; s++) {
                    if (!subHasData[s]) continue;
                    // eslint-disable-next-line no-await-in-loop
                    const subRes = await reduceDistinctPartition(subPaths[s], spec, depth + 1);
                    if (isStat) {
                        mergeWelfordState(totalWelford, subRes.count, subRes.mean, subRes.m2);
                    } else if (isCount || isSumAvg) {
                        totalCount += subRes.count;
                        totalSum = totalSum.plus(subRes.sum);
                    } else {
                        totalEntries.push(...subRes.entries);
                    }
                    // eslint-disable-next-line no-await-in-loop
                    await fs.promises.unlink(subPaths[s]).catch(() => {});
                    spillBudget.release(subBytes[s]);
                }
                return isStat
                    ? { count: totalWelford.count, sum: new Decimal(0), mean: totalWelford.mean, m2: totalWelford.m2, entries: [] }
                    : { count: totalCount, sum: totalSum, mean: new Decimal(0), m2: new Decimal(0), entries: totalEntries };
            } finally {
                if (subWriters) {
                    await closeAllWriters(subWriters);
                }
            }
        };

        const processGroupedPartition = async function* processGroupedPartition(partPath, depth) {
            const partGroups = new Map();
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
                        const subIdx = hashPartitionIndex(rec.k, AGG_SPILL_PARTITIONS, seed);
                        await subWriters[subIdx].writeRecord(rec);
                        continue;
                    }

                    let merged = partGroups.get(rec.k);
                    if (!merged) {
                        const sampleRow = rec.sampleRow !== null ? deserializeSpillValue(rec.sampleRow) : null;
                        merged = {
                            key: rec.k,
                            sampleRow,
                            states: createInitialStates(aggSpecs)
                        };
                        partGroups.set(rec.k, merged);
                        partMemBytes += AGG_GROUP_OVERHEAD_BYTES + rec.k.length * 2 + estimateValueBytes(sampleRow);
                    }
                    mergePartialStates(aggSpecs, merged.states, rec.states);
                    partMemBytes += estimatePartialStatesBytes(rec.states);

                    // Recursively re-partition when an individual partition exceeds work_mem and contains
                    // multiple distinct keys; single-key skew falls back cleanly without wasted recursion.
                    if (depth < MAX_SPILL_DEPTH && partMemBytes > workMemBytes && partGroups.size > 1) {
                        const seqId = subPartSeq++;
                        subPaths = Array.from(
                            { length: AGG_SPILL_PARTITIONS },
                            (_, idx) => path.join(spillDir, `part-sub-${seqId}-${idx}.ndjson`)
                        );
                        subWriters = subPaths.map(p => new SpillFileWriter(p, { budget: spillBudget }));
                        repartitions += 1;
                        for (const [gk, grp] of partGroups.entries()) {
                            const subIdx = hashPartitionIndex(gk, AGG_SPILL_PARTITIONS, seed);
                            // eslint-disable-next-line no-await-in-loop
                            await subWriters[subIdx].writeRecord({
                                k: gk,
                                sampleRow: grp.sampleRow !== null && grp.sampleRow !== undefined
                                    ? serializeSpillValue(grp.sampleRow)
                                    : null,
                                states: serializeStates(aggSpecs, grp.states)
                            });
                        }
                        partGroups.clear();
                        partMemBytes = 0;
                    }
                }

                if (subWriters) {
                    const subHasData = subWriters.map(w => w.hasData);
                    const subBytes = subWriters.map(w => w.bytesWritten);
                    await closeAllWriters(subWriters);
                    subWriters = null;
                    if (this.lastExecutionStats) {
                        this.lastExecutionStats.repartitions = repartitions;
                    }

                    for (let s = 0; s < AGG_SPILL_PARTITIONS; s++) {
                        if (!subHasData[s]) continue;
                        yield* processGroupedPartition.call(this, subPaths[s], depth + 1);
                        // eslint-disable-next-line no-await-in-loop
                        await fs.promises.unlink(subPaths[s]).catch(() => {});
                        spillBudget.release(subBytes[s]);
                    }
                    return;
                }

                groupCount += partGroups.size;
                if (this.lastExecutionStats) {
                    this.lastExecutionStats.groupCount = groupCount;
                    this.lastExecutionStats.repartitions = repartitions;
                }

                for (const [groupKey, merged] of partGroups.entries()) {
                    if ((++iterCount & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    const aggResults = finalizeAggResults(aggSpecs, merged.states);
                    const groupObj = {
                        isGroup: true,
                        rows: merged.sampleRow !== null && merged.sampleRow !== undefined ? [merged.sampleRow] : [],
                        key: groupKey,
                        _aggResults: aggResults
                    };
                    // eslint-disable-next-line no-await-in-loop -- optional async HAVING check per yielded group
                    if (!(await this._passesHaving(groupObj, ctx, havingHasSubquery))) {
                        continue;
                    }
                    yield groupObj;
                }
            } finally {
                if (subWriters) {
                    await closeAllWriters(subWriters);
                }
            }
        };

        try {
            checkCancellation(ctx.session);

            for await (const row of this.children[0].execute(ctx)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                inputRows += 1;

                const evalRow = PhysicalFilter.prototype._mergeOuterRow.call(this, row, ctx);
                let groupKey = 'SINGLE_GROUP';
                if (this.groupByExprs) {
                    const keyValues = [];
                    for (const expr of this.groupByExprs) {
                        if (groupByHasSubquery) {
                            // eslint-disable-next-line no-await-in-loop -- sequential evaluation preserves subquery ordering
                            keyValues.push(await evaluateExpressionAsync(
                                ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
                                ctx.fromClause, ctx.subqueryExecutor, false, ctx.session, ctx.params
                            ));
                        } else {
                            keyValues.push(evaluateExpression(
                                ctx.tables, expr, evalRow, ctx.columns, ctx.selectExpressions,
                                ctx.fromClause, false, ctx.session, ctx.params
                            ));
                        }
                    }
                    groupKey = serializeKeyValue(keyValues);
                }

                if (bufferRawRows) {
                    let grp = groups.get(groupKey);
                    if (!grp) {
                        grp = { isGroup: true, rows: [], key: groupKey };
                        groups.set(groupKey, grp);
                    }
                    grp.rows.push(evalRow);
                    continue;
                }

                let group = groups.get(groupKey);
                if (!group) {
                    group = {
                        key: groupKey,
                        sampleRow: evalRow,
                        states: createInitialStates(aggSpecs)
                    };
                    groups.set(groupKey, group);
                    memBytes += AGG_GROUP_OVERHEAD_BYTES + groupKey.length * 2 + estimateValueBytes(evalRow);
                }

                const deltaBytes = await accumulateRow(aggSpecs, group.states, evalRow, ctx);
                memBytes += deltaBytes;

                if (memBytes > workMemBytes) {
                    if (this.groupByExprs) {
                        await flushGroupsToSpill();
                    } else if (distinctSpecIndices.length > 0) {
                        await flushUngroupedDistinctToSpill();
                    }
                }
            }

            if (bufferRawRows) {
                if (groups.size === 0 && !this.groupByExprs && this.hasAggregates) {
                    const emptyGroup = ctx.outerRow
                        ? { ...ctx.outerRow, isGroup: true, rows: [] }
                        : { isGroup: true, rows: [] };
                    groups.set('SINGLE_GROUP', emptyGroup);
                }
                this.lastExecutionStats = { spilled: false, spillDir: null, inputRows, groupCount: groups.size, partitions: 0, repartitions: 0 };
                for (const group of groups.values()) {
                    // eslint-disable-next-line no-await-in-loop -- optional async HAVING check per yielded group
                    if (!(await this._passesHaving(group, ctx, havingHasSubquery))) {
                        continue;
                    }
                    yield group;
                }
                return;
            }

            if (!spilled) {
                if (groups.size === 0 && !this.groupByExprs && this.hasAggregates) {
                    const emptyStates = createInitialStates(aggSpecs);
                    const emptyResults = finalizeAggResults(aggSpecs, emptyStates);
                    const emptyGroup = ctx.outerRow
                        ? { ...ctx.outerRow, isGroup: true, rows: [], _aggResults: emptyResults }
                        : { isGroup: true, rows: [], _aggResults: emptyResults };
                    groupCount = 1;
                    this.lastExecutionStats = { spilled: false, spillDir: null, inputRows, groupCount, partitions: 0, repartitions: 0 };
                    if (await this._passesHaving(emptyGroup, ctx, havingHasSubquery)) {
                        yield emptyGroup;
                    }
                    return;
                }

                groupCount = groups.size;
                this.lastExecutionStats = { spilled: false, spillDir: null, inputRows, groupCount, partitions: 0, repartitions: 0 };
                for (const [groupKey, group] of groups.entries()) {
                    if ((++iterCount & 0xff) === 0) {
                        // eslint-disable-next-line no-await-in-loop
                        await checkCancellationAndYield(ctx.session, iterCount);
                    }
                    const aggResults = finalizeAggResults(aggSpecs, group.states);
                    const groupObj = {
                        isGroup: true,
                        rows: group.sampleRow !== null && group.sampleRow !== undefined ? [group.sampleRow] : [],
                        key: groupKey,
                        _aggResults: aggResults
                    };
                    // eslint-disable-next-line no-await-in-loop -- optional async HAVING check per yielded group
                    if (!(await this._passesHaving(groupObj, ctx, havingHasSubquery))) {
                        continue;
                    }
                    yield groupObj;
                }
                return;
            }

            if (distinctSpilled) {
                await flushUngroupedDistinctToSpill();
                const specHasData = new Map();
                const specBytes = new Map();
                for (const [specIdx, specWriters] of distinctWriters.entries()) {
                    specHasData.set(specIdx, specWriters.map(w => w.hasData));
                    specBytes.set(specIdx, specWriters.map(w => w.bytesWritten));
                    // eslint-disable-next-line no-await-in-loop
                    await closeAllWriters(specWriters);
                }
                distinctWriters = null;

                const singleGroup = groups.get('SINGLE_GROUP');
                for (const specIdx of distinctSpecIndices) {
                    const spec = aggSpecs[specIdx];
                    const hasDataFlags = specHasData.get(specIdx);
                    const bytesArr = specBytes.get(specIdx);
                    let totalCount = 0;
                    let totalSum = new Decimal(0);
                    const totalWelford = { count: 0, mean: new Decimal(0), m2: new Decimal(0) };
                    const totalEntries = [];
                    const isStat = STAT_AGG_NAMES.has(spec.functionName);
                    for (let p = 0; p < AGG_SPILL_PARTITIONS; p++) {
                        if (!hasDataFlags[p]) continue;
                        const partPath = path.join(spillDir, `dist-${specIdx}-p${p}.ndjson`);
                        // eslint-disable-next-line no-await-in-loop
                        const res = await reduceDistinctPartition(partPath, spec, 0);
                        if (isStat) {
                            mergeWelfordState(totalWelford, res.count, res.mean, res.m2);
                        } else if (spec.functionName === 'COUNT' || spec.functionName === 'SUM' || spec.functionName === 'AVG') {
                            totalCount += res.count;
                            totalSum = totalSum.plus(res.sum);
                        } else {
                            totalEntries.push(...res.entries);
                        }
                        // eslint-disable-next-line no-await-in-loop
                        await fs.promises.unlink(partPath).catch(() => {});
                        spillBudget.release(bytesArr[p]);
                    }
                    singleGroup.states[specIdx] = isStat
                        ? { spilledFinalized: true, count: totalWelford.count, m2: totalWelford.m2 }
                        : (spec.functionName === 'COUNT' || spec.functionName === 'SUM' || spec.functionName === 'AVG'
                            ? { spilledFinalized: true, count: totalCount, sum: totalSum }
                            : { spilledEntries: totalEntries });
                }

                this.lastExecutionStats = {
                    spilled: true,
                    distinctSpilled: true,
                    spillDir,
                    inputRows,
                    groupCount: 1,
                    partitions: AGG_SPILL_PARTITIONS,
                    repartitions
                };

                const aggResults = finalizeAggResults(aggSpecs, singleGroup.states);
                const groupObj = {
                    isGroup: true,
                    rows: singleGroup.sampleRow !== null && singleGroup.sampleRow !== undefined ? [singleGroup.sampleRow] : [],
                    key: 'SINGLE_GROUP',
                    _aggResults: aggResults
                };
                if (await this._passesHaving(groupObj, ctx, havingHasSubquery)) {
                    yield groupObj;
                }
                return;
            }

            await flushGroupsToSpill();
            const partitionHasData = writers.map(w => w.hasData);
            const partitionBytes = writers.map(w => w.bytesWritten);
            await closeAllWriters(writers);
            writers = null;

            this.lastExecutionStats = {
                spilled: true,
                spillDir,
                inputRows,
                groupCount: 0,
                partitions: AGG_SPILL_PARTITIONS,
                repartitions: 0
            };

            for (let p = 0; p < AGG_SPILL_PARTITIONS; p++) {
                if (!partitionHasData[p]) {
                    continue;
                }
                const partPath = path.join(spillDir, `part-${p}.ndjson`);
                yield* processGroupedPartition.call(this, partPath, 0);
                // eslint-disable-next-line no-await-in-loop
                await fs.promises.unlink(partPath).catch(() => {});
                spillBudget.release(partitionBytes[p]);
            }
        } finally {
            await closeAllWriters(writers);
            if (distinctWriters) {
                for (const specWriters of distinctWriters.values()) {
                    // eslint-disable-next-line no-await-in-loop
                    await closeAllWriters(specWriters);
                }
            }
            if (spillDir) {
                await fs.promises.rm(spillDir, { recursive: true, force: true }).catch(() => {});
            }
        }
    }

    toString() {
        return 'Aggregate';
    }
}
