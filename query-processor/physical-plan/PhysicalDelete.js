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

        const deletes = [];
        const pendingDeletes = [];

        for await (const rowData of this.children[0].execute(ctx)) {
            const row = rowData[`${this.schema}.${this.tableName}`] || rowData[this.tableName] || rowData;
            const key = row._meta.key;
            const encodedPk = key.split(':').slice(2).join(':');

            if (ctx.session && ctx.session.transaction) {
                deletes.push({ key: key, oldRow: row });
            } else {
                pendingDeletes.push({ key, row, encodedPk });
            }

            yield rowData; // Yield original row for RETURNING
        }

        if (pendingDeletes.length > 0) {
            await ctx.commitMutex.runExclusive(async () => {
                const primaryEntries = [];
                const allIndexEntries = new Map();

                for (const del of pendingDeletes) {
                    const { key, row, encodedPk } = del;

                    const indexEntries = ctx.indexManager.buildDeleteEntriesGrouped(row, encodedPk, table, this.tableName, this.schema);
                    for (const [indexName, entries] of indexEntries) {
                        if (!allIndexEntries.has(indexName)) allIndexEntries.set(indexName, []);
                        allIndexEntries.get(indexName).push(...entries);
                    }

                    primaryEntries.push({ type: 'del', key: key });
                }

                const lsmBatches = new Map();
                lsmBatches.set('primary', primaryEntries);
                for (const [indexName, entries] of allIndexEntries) {
                    lsmBatches.set(indexName, entries);
                }
                await ctx.unifiedWal.multiLSMBatch(lsmBatches);
            });
            ctx.catalog.updateStats(`${this.schema}.${this.tableName}`, -pendingDeletes.length);
        }

        if (ctx.session && ctx.session.transaction && deletes.length > 0) {
            ctx.session.transaction.writes.push({
                type: 'DELETE',
                schemaName: this.schema,
                tableName: this.tableName,
                deletes: deletes
            });
        }
    }

    toString() {
        return `Delete [${this.tableName}]`;
    }
}
