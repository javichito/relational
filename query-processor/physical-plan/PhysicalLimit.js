import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalLimit extends PhysicalNode {
    constructor(input, limit, offset) {
        super('PhysicalLimit', [input]);
        this.limit = limit;
        this.offset = offset;
    }

    async *execute(ctx) {
        let offsetVal = 0;
        if (this.offset) {
            offsetVal = evaluateExpression(ctx.tables, this.offset, {}, [], [], ctx.fromClause);
            if (offsetVal === null) offsetVal = 0;
        }

        let limitVal = null;
        if (this.limit) {
            limitVal = evaluateExpression(ctx.tables, this.limit, {}, [], [], ctx.fromClause);
        }

        let index = 0;
        let yielded = 0;
        for await (const row of this.children[0].execute(ctx)) {
            if (index < offsetVal) {
                index++;
                continue;
            }
            if (limitVal !== null && yielded >= limitVal) break;
            yield row;
            yielded++;
            index++;
        }
    }

    toString() {
        return 'Limit';
    }
}
