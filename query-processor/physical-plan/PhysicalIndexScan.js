import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { coerceLimitOffsetValue, resolveParameterValue } from '../../execution-engine/ParameterUtils.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { fromStorageRow } from '../../execution-engine/ValueUtils.js';
import { buildRowKey } from '../../storage/lsm/keyUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalIndexScan extends PhysicalNode {
    /**
     * @param {string} tableName - Target table name
     * @param {string|null} alias - Optional table alias
     * @param {Object} tableDescriptor - Catalog table descriptor
     * @param {Object} indexDescriptor - Catalog index descriptor
     * @param {Object} scanBounds - Index scan bounds (exact, range, IS NULL, or multi-point IN)
     * @param {boolean} [indexOnly=false] - True when query can be served solely from index entries
     * @param {boolean} [reverse=false] - True when scanning index entries in reverse key order
     */
    constructor(tableName, alias, tableDescriptor, indexDescriptor, scanBounds, indexOnly = false, reverse = false) {
        super('PhysicalIndexScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
        this.indexDescriptor = indexDescriptor;
        this.scanBounds = scanBounds;
        this.indexOnly = Boolean(indexOnly);
        this.reverse = Boolean(reverse);
    }

    toString() {
        const display = this.alias && this.alias !== this.tableName
            ? `${this.tableName} AS ${this.alias}`
            : this.tableName;
        const cols = this.indexDescriptor.columns.map((c, i) => {
            if (c !== null && c !== undefined) return c;
            const sql = this.indexDescriptor.expressions?.[i]?.sql;
            return sql ? `(${sql})` : `expr_${i}`;
        }).join(', ');
        const wherePart = this.indexDescriptor.whereClause?.sql
            ? ` WHERE ${this.indexDescriptor.whereClause.sql}`
            : '';
        const dirLabel = this.reverse ? ' Backward' : '';
        if (this.indexOnly) {
            return `Index Only Scan${dirLabel} using ${this.indexDescriptor.name} on ${display} (${cols})${wherePart}`;
        }
        return `IndexScan${dirLabel} [${display} USE INDEX ${this.indexDescriptor.name} (${cols})${wherePart}]`;
    }

    /**
     * Hydrates a committed secondary-index entry either directly from the index key/INCLUDE
     * payload (Index-Only Scan) or via a primary LSM heap lookup.
     *
     * @param {Object} ctx - Execution context
     * @param {Object} secondaryIndex - SecondaryIndex instance
     * @param {Object} table - TableDescriptor
     * @param {string} tableSchema - Table schema name
     * @param {{ key: string, value: *, txId?: number }} entry - Versioned secondary-index entry
     * @param {number} readTs - MVCC snapshot timestamp
     * @param {number|null} ssiTxId - Active SERIALIZABLE txId or null
     * @returns {Promise<Array|null>}
     */
    async _materializeCommittedEntry(ctx, secondaryIndex, table, tableSchema, entry, readTs, ssiTxId) {
        if (this.indexOnly) {
            const reconstructed = secondaryIndex.reconstructRowFromIndexEntry(entry.key, entry.value, table);
            if (reconstructed !== null) {
                const rowKey = buildRowKey(this.tableName, reconstructed.encodedPK, tableSchema);
                if (ssiTxId !== null) {
                    ctx.ssiManager.recordReadKey(ssiTxId, rowKey);
                }
                const row = reconstructed.row;
                row._meta = { key: rowKey, txId: entry.txId ?? 0 };
                return row;
            }
        }

        const encodedPK = secondaryIndex.extractPKFromKey(entry.key);
        const rowKey = buildRowKey(this.tableName, encodedPK, tableSchema);
        const rowMeta = await ctx.lsm.getVersionedWithMeta(rowKey, readTs);
        if (rowMeta === null) {
            return null;
        }
        if (ssiTxId !== null) {
            ctx.ssiManager.recordReadKey(ssiTxId, rowKey);
        }
        const row = fromStorageRow(rowMeta.value);
        row._meta = { key: rowKey, txId: rowMeta.txId };
        return row;
    }

    /**
     * Executes a single half-open range/exact probe against the secondary index, merging
     * uncommitted transaction write-overlay rows in index order when present.
     */
    async *_executeSingleProbe({
        ctx,
        secondaryIndex,
        table,
        tableSchema,
        indexSchema,
        resolvedStartValues,
        resolvedEndValues,
        startColumnDefs,
        endColumnDefs,
        scanOptions,
        tableOverlayKeys,
        overlayPuts,
        readTs,
        ssiTxId,
        remainingLimit
    }) {
        if (remainingLimit !== null && remainingLimit <= 0) {
            return;
        }

        // SecondaryIndex.scanVersioned() uses per-side columnDefs when start and end prefix lengths differ.
        const columnDefs = startColumnDefs.length >= endColumnDefs.length
            ? startColumnDefs
            : endColumnDefs;

        if (ssiTxId !== null) {
            const { startKey: ssiStartKey, endKey: ssiEndKey } = secondaryIndex.computeScanRange(
                resolvedStartValues, resolvedEndValues, columnDefs, scanOptions
            );
            ctx.ssiManager.recordIndexRange(
                ssiTxId,
                `idx:${indexSchema}.${this.indexDescriptor.name}`,
                ssiStartKey,
                ssiEndKey
            );
        }

        // Fast path: active transaction has no pending overlay writes for this table
        if (tableOverlayKeys.size === 0) {
            let yielded = 0;
            let iterCount = 0;
            checkCancellation(ctx.session);
            for await (const entry of secondaryIndex.scanVersioned(resolvedStartValues, resolvedEndValues, columnDefs, scanOptions)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                if (remainingLimit !== null && yielded >= remainingLimit) break;

                const row = await this._materializeCommittedEntry(
                    ctx, secondaryIndex, table, tableSchema, entry, readTs, ssiTxId
                );
                if (row !== null) {
                    yield row;
                    yielded++;
                }
            }
            return;
        }

        // Overlay path: compute matching index keys for live overlay rows and two-way merge
        // with committed index entries while suppressing any committed row present in writeOverlay.
        const { startKey: idxStartKey, endKey: idxEndKey } = secondaryIndex.computeScanRange(
            resolvedStartValues, resolvedEndValues, columnDefs, scanOptions
        );
        if (idxStartKey >= idxEndKey) {
            return;
        }

        const cmpIdxKey = this.reverse
            ? (a, b) => (a > b ? -1 : (a < b ? 1 : 0))
            : (a, b) => (a < b ? -1 : (a > b ? 1 : 0));

        const overlayIndexEntries = [];
        for (const { rowKey, entry } of overlayPuts) {
            if (!secondaryIndex.matchesWherePredicate(entry.row, table)) {
                continue;
            }
            const idxKey = secondaryIndex.buildIndexKey(entry.row, entry.encodedPk, table);
            if (idxKey >= idxStartKey && idxKey < idxEndKey) {
                overlayIndexEntries.push({ idxKey, rowKey, entry });
            }
        }
        overlayIndexEntries.sort((a, b) => cmpIdxKey(a.idxKey, b.idxKey));

        const committedIter = secondaryIndex.scanVersioned(resolvedStartValues, resolvedEndValues, columnDefs, scanOptions);
        let yielded = 0;
        let iterCount = 0;

        const nextCommitted = async () => {
            while (true) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                // eslint-disable-next-line no-await-in-loop
                const res = await committedIter.next();
                if (res.done) {
                    return null;
                }
                const encodedPK = secondaryIndex.extractPKFromKey(res.value.key);
                const rowKey = buildRowKey(this.tableName, encodedPK, tableSchema);
                // Any row touched in writeOverlay is either deleted or represented under its updated
                // index key in overlayIndexEntries, so skip its old committed index entry.
                if (tableOverlayKeys.has(rowKey)) {
                    continue;
                }
                return { idxKey: res.value.key, rowKey, entry: res.value };
            }
        };

        try {
            checkCancellation(ctx.session);
            let comm = await nextCommitted();
            let ovIdx = 0;

            while (comm !== null || ovIdx < overlayIndexEntries.length) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                if (remainingLimit !== null && yielded >= remainingLimit) break;

                const hasOv = ovIdx < overlayIndexEntries.length;
                if (!hasOv || (comm !== null && cmpIdxKey(comm.idxKey, overlayIndexEntries[ovIdx].idxKey) < 0)) {
                    const currentComm = comm;
                    // eslint-disable-next-line no-await-in-loop
                    const row = await this._materializeCommittedEntry(
                        ctx, secondaryIndex, table, tableSchema, currentComm.entry, readTs, ssiTxId
                    );
                    // eslint-disable-next-line no-await-in-loop
                    comm = await nextCommitted();
                    if (row !== null) {
                        yield row;
                        yielded++;
                    }
                } else {
                    const ov = overlayIndexEntries[ovIdx++];
                    if (ssiTxId !== null) {
                        ctx.ssiManager.recordReadKey(ssiTxId, ov.rowKey);
                    }
                    const row = [...ov.entry.row];
                    row._meta = { key: ov.rowKey, txId: ov.entry.baseTxId, fromOverlay: true };
                    yield row;
                    yielded++;
                }
            }
        } finally {
            if (typeof committedIter.return === 'function') {
                await committedIter.return();
            }
        }
    }

    async *execute(ctx) {
        const tableSchema = this.tableDescriptor?.schema ?? 'public';
        const indexSchema = this.indexDescriptor?.schema ?? tableSchema;
        const secondaryIndex = ctx.indexManager.getIndex(this.indexDescriptor.name, indexSchema);
        const table = this.tableDescriptor || ctx.tables.get(`${tableSchema}.${this.tableName}`);

        const resolveBoundValues = (values) => {
            const resolved = [];
            for (const v of values) {
                if (v && typeof v === 'object' && (v.type === 'BoundParameter' || v.type === 'PARAMETER')) {
                    const paramVal = resolveParameterValue(v, ctx.params);
                    if (paramVal === null || paramVal === undefined) {
                        return null;
                    }
                    resolved.push(paramVal);
                } else {
                    resolved.push(v);
                }
            }
            return resolved;
        };

        let maxYields = null;
        if (this.limitExpr || this.offsetExpr) {
            let offsetVal = 0;
            if (this.offsetExpr) {
                const rawOffset = evaluateExpression(ctx.tables, this.offsetExpr, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params);
                offsetVal = coerceLimitOffsetValue(rawOffset, 'OFFSET');
            }
            let limitVal = null;
            if (this.limitExpr) {
                const rawLimit = evaluateExpression(ctx.tables, this.limitExpr, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params);
                limitVal = coerceLimitOffsetValue(rawLimit, 'LIMIT');
            }
            if (limitVal !== null) {
                maxYields = offsetVal + limitVal;
            }
        }

        if (maxYields !== null && maxYields <= 0) {
            return;
        }

        const readTs = ctx.readTs ?? Infinity;
        const tx = ctx.session?.transaction || null;
        const writeOverlay = tx?.writeOverlay;
        const ssiTxId = (tx && tx.isolationLevel === 'serializable' && ctx.ssiManager) ? tx.txId : null;

        const tableOverlayKeys = new Set();
        const overlayPuts = [];
        if (writeOverlay && writeOverlay.size > 0) {
            for (const [rowKey, entry] of writeOverlay.entries()) {
                if (entry.schemaName === tableSchema && entry.tableName === this.tableName) {
                    tableOverlayKeys.add(rowKey);
                    if (entry.type === 'put') {
                        overlayPuts.push({ rowKey, entry });
                    }
                }
            }
        }

        // Multi-point IN (...) probe mode: deduplicate and sort probes by encoded index key
        // so rows are never duplicated and output stays in ascending index order.
        if (this.scanBounds.isInScan) {
            const {
                prefixValues = [],
                prefixColumnDefs = [],
                inValues = [],
                inColumnDef,
                inFullExact = false
            } = this.scanBounds;

            const resolvedPrefix = resolveBoundValues(prefixValues);
            if (resolvedPrefix === null) {
                return;
            }

            const probeColDefs = [...prefixColumnDefs, inColumnDef];
            const probeMap = new Map();
            for (const rawVal of inValues) {
                let resolvedVal = rawVal;
                if (rawVal && typeof rawVal === 'object' && (rawVal.type === 'BoundParameter' || rawVal.type === 'PARAMETER')) {
                    resolvedVal = resolveParameterValue(rawVal, ctx.params);
                }
                if (resolvedVal === null || resolvedVal === undefined) {
                    continue;
                }
                const probeValues = [...resolvedPrefix, resolvedVal];
                let encodedKey;
                try {
                    encodedKey = secondaryIndex.encodeIndexedValues(probeValues, probeColDefs);
                } catch {
                    continue;
                }
                if (!probeMap.has(encodedKey)) {
                    probeMap.set(encodedKey, probeValues);
                }
            }

            const sortedProbes = [...probeMap.entries()]
                .sort((a, b) => (this.reverse
                    ? (a[0] > b[0] ? -1 : (a[0] < b[0] ? 1 : 0))
                    : (a[0] < b[0] ? -1 : (a[0] > b[0] ? 1 : 0))))
                .map(entry => entry[1]);

            let totalYielded = 0;
            let probeIter = 0;
            for (const probeValues of sortedProbes) {
                if ((++probeIter & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, probeIter);
                }
                if (maxYields !== null && totalYielded >= maxYields) break;
                const remainingLimit = maxYields !== null ? (maxYields - totalYielded) : null;
                const probeScanOptions = {
                    exactMatch: inFullExact,
                    startInclusive: true,
                    endInclusive: true,
                    excludeNulls: false,
                    startColumnDefs: probeColDefs,
                    endColumnDefs: probeColDefs,
                    readTs,
                    reverse: this.reverse
                };
                // eslint-disable-next-line no-await-in-loop
                for await (const row of this._executeSingleProbe({
                    ctx,
                    secondaryIndex,
                    table,
                    tableSchema,
                    indexSchema,
                    resolvedStartValues: probeValues,
                    resolvedEndValues: probeValues,
                    startColumnDefs: probeColDefs,
                    endColumnDefs: probeColDefs,
                    scanOptions: probeScanOptions,
                    tableOverlayKeys,
                    overlayPuts,
                    readTs,
                    ssiTxId,
                    remainingLimit
                })) {
                    yield row;
                    totalYielded++;
                }
            }
            return;
        }

        const {
            startValues,
            endValues,
            startColumnDefs,
            endColumnDefs,
            exactMatch,
            startInclusive = true,
            endInclusive = true,
            excludeNulls = false
        } = this.scanBounds;

        const resolvedStartValues = resolveBoundValues(startValues);
        const resolvedEndValues = resolveBoundValues(endValues);
        if (resolvedStartValues === null || resolvedEndValues === null) {
            return;
        }

        const scanOptions = {
            exactMatch,
            startInclusive,
            endInclusive,
            excludeNulls,
            startColumnDefs,
            endColumnDefs,
            readTs,
            reverse: this.reverse
        };

        yield* this._executeSingleProbe({
            ctx,
            secondaryIndex,
            table,
            tableSchema,
            indexSchema,
            resolvedStartValues,
            resolvedEndValues,
            startColumnDefs,
            endColumnDefs,
            scanOptions,
            tableOverlayKeys,
            overlayPuts,
            readTs,
            ssiTxId,
            remainingLimit: maxYields
        });
    }
}
