import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { fromStorageRow } from '../../execution-engine/ValueUtils.js';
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

        const schemaName = this.tableDescriptor?.schema ?? 'public';
        const { startKey, endKey } = buildRowScanRange(this.tableName, schemaName);

        let yielded = 0;
        for await (const entry of ctx.lsm.scan(startKey, endKey)) {
            if (maxYields !== null && yielded >= maxYields) break;

            const row = fromStorageRow(entry.value);
            row._meta = { key: entry.key };
            yield row;
            yielded++;
        }
    }
}
