import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { coerceLimitOffsetValue } from '../../execution-engine/ParameterUtils.js';
import { fromStorageRow } from '../../execution-engine/ValueUtils.js';
import { checkCancellation, checkCancellationAndYield } from '../../execution-engine/QueryCancellation.js';
import { buildRowScanRange } from '../../storage/lsm/keyUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalSeqScan extends PhysicalNode {
    constructor(tableName, alias, tableDescriptor) {
        super('PhysicalSeqScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
    }

    toString() {
        const display = this.alias && this.alias !== this.tableName
            ? `${this.tableName} AS ${this.alias}`
            : this.tableName;
        return `SeqScan [${display}]`;
    }

    async *execute(ctx) {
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

        const schemaName = this.tableDescriptor?.schema ?? 'public';
        const { startKey, endKey } = buildRowScanRange(this.tableName, schemaName);
        const readTs = ctx.readTs ?? Infinity;
        const tx = ctx.session?.transaction || null;
        const writeOverlay = tx?.writeOverlay;
        const ssiTxId = (tx && tx.isolationLevel === 'serializable' && ctx.ssiManager) ? tx.txId : null;

        if (ssiTxId !== null) {
            ctx.ssiManager.recordTableScan(ssiTxId, `${schemaName}.${this.tableName}`);
        }

        // Collect transaction-local overlay entries for this table so RYOW merges in PK order
        const overlayEntries = [];
        if (writeOverlay && writeOverlay.size > 0) {
            for (const [key, entry] of writeOverlay.entries()) {
                if (key >= startKey && key < endKey) {
                    overlayEntries.push({ key, entry });
                }
            }
        }

        if (overlayEntries.length === 0) {
            let yielded = 0;
            let iterCount = 0;
            checkCancellation(ctx.session);
            for await (const entry of ctx.lsm.scanVersioned(startKey, endKey, readTs)) {
                if ((++iterCount & 0xff) === 0) {
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                if (maxYields !== null && yielded >= maxYields) break;

                if (ssiTxId !== null) {
                    ctx.ssiManager.recordReadKey(ssiTxId, entry.key);
                }
                const row = fromStorageRow(entry.value);
                row._meta = { key: entry.key, txId: entry.txId };
                yield row;
                yielded++;
            }
            return;
        }

        overlayEntries.sort((a, b) => (a.key < b.key ? -1 : (a.key > b.key ? 1 : 0)));

        const lsmIter = ctx.lsm.scanVersioned(startKey, endKey, readTs);
        let yielded = 0;

        try {
            let lsmNext = await lsmIter.next();
            let lsmCurr = lsmNext.done ? null : lsmNext.value;
            let ovIdx = 0;
            let iterCount = 0;
            checkCancellation(ctx.session);

            while (lsmCurr !== null || ovIdx < overlayEntries.length) {
                if ((++iterCount & 0xff) === 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await checkCancellationAndYield(ctx.session, iterCount);
                }
                if (maxYields !== null && yielded >= maxYields) break;

                const hasOv = ovIdx < overlayEntries.length;
                if (!hasOv || (lsmCurr !== null && lsmCurr.key < overlayEntries[ovIdx].key)) {
                    if (ssiTxId !== null) {
                        ctx.ssiManager.recordReadKey(ssiTxId, lsmCurr.key);
                    }
                    const row = fromStorageRow(lsmCurr.value);
                    row._meta = { key: lsmCurr.key, txId: lsmCurr.txId };
                    yield row;
                    yielded++;

                    // eslint-disable-next-line no-await-in-loop
                    lsmNext = await lsmIter.next();
                    lsmCurr = lsmNext.done ? null : lsmNext.value;
                } else if (lsmCurr === null || overlayEntries[ovIdx].key < lsmCurr.key) {
                    const ov = overlayEntries[ovIdx++];
                    if (ov.entry.type === 'put') {
                        if (ssiTxId !== null) {
                            ctx.ssiManager.recordReadKey(ssiTxId, ov.key);
                        }
                        const row = [...ov.entry.row];
                        row._meta = { key: ov.key, txId: ov.entry.baseTxId, fromOverlay: true };
                        yield row;
                        yielded++;
                    }
                } else {
                    // Overlay entry shadows the committed version of the exact same key
                    const ov = overlayEntries[ovIdx++];
                    // eslint-disable-next-line no-await-in-loop
                    lsmNext = await lsmIter.next();
                    lsmCurr = lsmNext.done ? null : lsmNext.value;

                    if (ov.entry.type === 'put') {
                        if (ssiTxId !== null) {
                            ctx.ssiManager.recordReadKey(ssiTxId, ov.key);
                        }
                        const row = [...ov.entry.row];
                        row._meta = { key: ov.key, txId: ov.entry.baseTxId, fromOverlay: true };
                        yield row;
                        yielded++;
                    }
                }
            }
        } finally {
            // Ensure SSTable reader references are released promptly on early LIMIT break
            if (typeof lsmIter.return === 'function') {
                await lsmIter.return();
            }
        }
    }
}
