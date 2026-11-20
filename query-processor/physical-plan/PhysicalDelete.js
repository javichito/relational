import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { toStorageRow } from '../../execution-engine/ValueUtils.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../../storage/lsm/mvccUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalDelete extends PhysicalNode {
    constructor(input, tableName, returning, schema = 'public') {
        super('PhysicalDelete', [input]);
        this.tableName = tableName;
        this.returning = returning;
        this.schema = schema ?? 'public';
    }

    async *execute(ctx) {
        const table = ctx.tables.get(`${this.schema}.${this.tableName}`);
        const qualifiedKey = `${this.schema}.${this.tableName}`;
        const targetAlias = ctx.fromClause?.left?.alias;

        // Collect all matched deletes before mutating writeOverlay or storage
        const plannedDeletes = [];
        const seenKeys = new Set();

        for await (const rowData of this.children[0].execute(ctx)) {
            const row = rowData[qualifiedKey] || rowData[this.tableName] || (targetAlias ? rowData[targetAlias] : null) || rowData;
            const key = row._meta.key;
            if (seenKeys.has(key)) {
                continue;
            }
            seenKeys.add(key);

            const encodedPk = key.split(':').slice(2).join(':');
            const baseTxId = row._meta.txId ?? null;
            plannedDeletes.push({ key, row, encodedPk, baseTxId, yieldedRow: rowData });
        }

        if (plannedDeletes.length === 0) {
            return;
        }

        if (ctx.session && ctx.session.transaction) {
            const writeOverlay = ctx.session.transaction.writeOverlay;

            for (const del of plannedDeletes) {
                const prev = writeOverlay.get(del.key);
                if (prev && prev.isNew) {
                    // Row was created in this same transaction — deleting it is a net no-op
                    writeOverlay.delete(del.key);
                } else if (prev) {
                    // Preserve original committed baseRow/baseTxId from earlier UPDATE in this tx
                    writeOverlay.set(del.key, {
                        type: 'del',
                        schemaName: this.schema,
                        tableName: this.tableName,
                        encodedPk: del.encodedPk,
                        row: null,
                        baseRow: prev.baseRow,
                        baseTxId: prev.baseTxId,
                        isNew: false
                    });
                } else {
                    writeOverlay.set(del.key, {
                        type: 'del',
                        schemaName: this.schema,
                        tableName: this.tableName,
                        encodedPk: del.encodedPk,
                        row: null,
                        baseRow: del.row,
                        baseTxId: del.baseTxId,
                        isNew: false
                    });
                }
            }

            for (const del of plannedDeletes) {
                yield del.yieldedRow;
            }
            return;
        }

        // Autocommit mode: validate OCC, allocate commitTs, write MVCC tombstones, publish commitTs
        await ctx.commitMutex.runExclusive(async () => {
            for (const del of plannedDeletes) {
                // eslint-disable-next-line no-await-in-loop
                const latest = await ctx.lsm.getVersionedWithMeta(del.key, Infinity);
                if (
                    latest === null ||
                    latest.txId !== del.baseTxId ||
                    (del.baseTxId === 0 && JSON.stringify(latest.value) !== JSON.stringify(toStorageRow(del.row)))
                ) {
                    throw new ValidationError(
                        'Serialization Error: could not serialize access due to concurrent update',
                        '40001'
                    );
                }
            }

            const commitTs = ctx.txManager ? await ctx.txManager.allocateCommitTs() : null;
            const primaryEntries = [];
            const allIndexEntries = new Map();

            for (const del of plannedDeletes) {
                const indexEntries = ctx.indexManager.buildDeleteEntriesGrouped(
                    del.row, del.encodedPk, table, this.tableName, this.schema, commitTs
                );
                for (const [indexName, entries] of indexEntries) {
                    if (!allIndexEntries.has(indexName)) allIndexEntries.set(indexName, []);
                    allIndexEntries.get(indexName).push(...entries);
                }

                if (commitTs !== null) {
                    primaryEntries.push({
                        type: 'put',
                        key: encodeVersionedKey(del.key, commitTs),
                        value: MVCC_TOMBSTONE
                    });
                } else {
                    primaryEntries.push({ type: 'del', key: del.key });
                }
            }

            const lsmBatches = new Map();
            lsmBatches.set('primary', primaryEntries);
            for (const [indexName, entries] of allIndexEntries) {
                lsmBatches.set(indexName, entries);
            }
            await ctx.unifiedWal.multiLSMBatch(lsmBatches);
            if (ctx.txManager && commitTs !== null) {
                ctx.txManager.publishCommitTs(commitTs);
            }
            ctx.catalog.updateStats(`${this.schema}.${this.tableName}`, -plannedDeletes.length);
        });

        for (const del of plannedDeletes) {
            yield del.yieldedRow;
        }
    }

    toString() {
        return `Delete [${this.tableName}]`;
    }
}
