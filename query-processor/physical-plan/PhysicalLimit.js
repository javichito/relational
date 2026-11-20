import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { coerceLimitOffsetValue } from '../../execution-engine/ParameterUtils.js';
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
            const rawOffset = evaluateExpression(ctx.tables, this.offset, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params);
            offsetVal = coerceLimitOffsetValue(rawOffset, 'OFFSET');
        }

        let limitVal = null;
        if (this.limit) {
            const rawLimit = evaluateExpression(ctx.tables, this.limit, {}, [], [], ctx.fromClause, false, ctx.session, ctx.params);
            limitVal = coerceLimitOffsetValue(rawLimit, 'LIMIT');
        }

        if (limitVal !== null && limitVal <= 0) {
            return;
        }

        let index = 0;
        let yielded = 0;
        for await (const row of this.children[0].execute(ctx)) {
            if (index < offsetVal) {
                index++;
                continue;
            }
            yield row;
            yielded++;
            index++;
            // Stop before pulling an extra row from the child so PhysicalLockRows
            // never acquires a lock on a row beyond the LIMIT boundary.
            if (limitVal !== null && yielded >= limitVal) break;
        }
    }

    toString() {
        return 'Limit';
    }
}
