import evaluateExpression from '../../execution-engine/evaluateExpression.js';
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

        let maxYields = null;
        if (this.limitExpr || this.offsetExpr) {
            let offsetVal = 0;
            if (this.offsetExpr) {
                offsetVal = evaluateExpression(ctx.tables, this.offsetExpr, {}, [], [], ctx.fromClause);
                if (offsetVal === null) offsetVal = 0;
            }
            let limitVal = null;
            if (this.limitExpr) {
                limitVal = evaluateExpression(ctx.tables, this.limitExpr, {}, [], [], ctx.fromClause);
            }
            if (limitVal !== null) {
                maxYields = offsetVal + limitVal;
            }
        }

        // SecondaryIndex.scan() uses per-side columnDefs when start and end prefix lengths differ.
        const columnDefs = startColumnDefs.length >= endColumnDefs.length
            ? startColumnDefs : endColumnDefs;

        let yielded = 0;
        for await (const entry of secondaryIndex.scan(startValues, endValues, columnDefs, {
            exactMatch,
            startInclusive,
            endInclusive,
            excludeNulls,
            startColumnDefs,
            endColumnDefs
        })) {
            if (maxYields !== null && yielded >= maxYields) break;

            const encodedPK = secondaryIndex.extractPKFromKey(entry.key);
            const rowKey = buildRowKey(this.tableName, encodedPK, tableSchema);
            const rowData = await ctx.lsm.get(rowKey);
            if (rowData !== null) {
                const row = fromStorageRow(rowData);
                row._meta = { key: rowKey };
                yield row;
                yielded++;
            }
        }
    }
}
