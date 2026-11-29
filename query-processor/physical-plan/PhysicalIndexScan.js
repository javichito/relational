import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { coerceLimitOffsetValue, resolveParameterValue } from '../../execution-engine/ParameterUtils.js';
import { fromStorageRow } from '../../execution-engine/ValueUtils.js';
import { buildRowKey } from '../../storage/lsm/keyUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalIndexScan extends PhysicalNode {
    constructor(tableName, alias, tableDescriptor, indexDescriptor, scanBounds) {
        super('PhysicalIndexScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
        this.indexDescriptor = indexDescriptor;
        this.scanBounds = scanBounds;
    }

    toString() {
        const display = this.alias && this.alias !== this.tableName
            ? `${this.tableName} AS ${this.alias}`
            : this.tableName;
        const cols = this.indexDescriptor.columns.join(', ');
        return `IndexScan [${display} USE INDEX ${this.indexDescriptor.name} (${cols})]`;
    }

    async *execute(ctx) {
        const tableSchema = this.tableDescriptor?.schema ?? 'public';
        const indexSchema = this.indexDescriptor?.schema ?? tableSchema;
        const secondaryIndex = ctx.indexManager.getIndex(this.indexDescriptor.name, indexSchema);
        const table = this.tableDescriptor || ctx.tables.get(`${tableSchema}.${this.tableName}`);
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

        const resolvedStartValues = resolveBoundValues(startValues);
        const resolvedEndValues = resolveBoundValues(endValues);
        if (resolvedStartValues === null || resolvedEndValues === null) {
            return;
        }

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

        // SecondaryIndex.scanVersioned() uses per-side columnDefs when start and end prefix lengths differ.
        const columnDefs = startColumnDefs.length >= endColumnDefs.length
            ? startColumnDefs : endColumnDefs;

        const readTs = ctx.readTs ?? Infinity;
        const scanOptions = {
            exactMatch,
            startInclusive,
            endInclusive,
            excludeNulls,
            startColumnDefs,
            endColumnDefs,
            readTs
        };

        const tx = ctx.session?.transaction || null;
        const writeOverlay = tx?.writeOverlay;
        const ssiTxId = (tx && tx.isolationLevel === 'serializable' && ctx.ssiManager) ? tx.txId : null;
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

        // Fast path: active transaction has no pending overlay writes for this table
        if (tableOverlayKeys.size === 0) {
            let yielded = 0;
            for await (const entry of secondaryIndex.scanVersioned(resolvedStartValues, resolvedEndValues, columnDefs, scanOptions)) {
                if (maxYields !== null && yielded >= maxYields) break;

                const encodedPK = secondaryIndex.extractPKFromKey(entry.key);
                const rowKey = buildRowKey(this.tableName, encodedPK, tableSchema);
                const rowMeta = await ctx.lsm.getVersionedWithMeta(rowKey, readTs);
                if (rowMeta !== null) {
                    if (ssiTxId !== null) {
                        ctx.ssiManager.recordReadKey(ssiTxId, rowKey);
                    }
                    const row = fromStorageRow(rowMeta.value);
                    row._meta = { key: rowKey, txId: rowMeta.txId };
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

        const overlayIndexEntries = [];
        for (const { rowKey, entry } of overlayPuts) {
            const idxKey = secondaryIndex.buildIndexKey(entry.row, entry.encodedPk, table);
            if (idxKey >= idxStartKey && idxKey < idxEndKey) {
                overlayIndexEntries.push({ idxKey, rowKey, entry });
            }
        }
        overlayIndexEntries.sort((a, b) => (a.idxKey < b.idxKey ? -1 : (a.idxKey > b.idxKey ? 1 : 0)));

        const committedIter = secondaryIndex.scanVersioned(resolvedStartValues, resolvedEndValues, columnDefs, scanOptions);
        let yielded = 0;

        const nextCommitted = async () => {
            while (true) {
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
                return { idxKey: res.value.key, rowKey };
            }
        };

        try {
            let comm = await nextCommitted();
            let ovIdx = 0;

            while (comm !== null || ovIdx < overlayIndexEntries.length) {
                if (maxYields !== null && yielded >= maxYields) break;

                const hasOv = ovIdx < overlayIndexEntries.length;
                if (!hasOv || (comm !== null && comm.idxKey < overlayIndexEntries[ovIdx].idxKey)) {
                    const currentComm = comm;
                    // eslint-disable-next-line no-await-in-loop
                    const rowMeta = await ctx.lsm.getVersionedWithMeta(currentComm.rowKey, readTs);
                    // eslint-disable-next-line no-await-in-loop
                    comm = await nextCommitted();
                    if (rowMeta !== null) {
                        if (ssiTxId !== null) {
                            ctx.ssiManager.recordReadKey(ssiTxId, currentComm.rowKey);
                        }
                        const row = fromStorageRow(rowMeta.value);
                        row._meta = { key: currentComm.rowKey, txId: rowMeta.txId };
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
}
