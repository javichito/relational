import { serializeKeyValue } from '../../execution-engine/ValueUtils.js';
import { PhysicalNode } from './PhysicalNode.js';

/**
 * Implements UNION, INTERSECT, and EXCEPT set operations with ALL/DISTINCT semantics.
 * Both children must be fully projected (yielding { _projected: [...] } rows).
 */
export class PhysicalSetOperation extends PhysicalNode {
    constructor(left, right, operator, all, selectList) {
        super('PhysicalSetOperation', [left, right]);
        this.operator = operator;
        this.all = all;
        this.selectList = selectList;
    }

    async *execute(ctx) {
        const [leftChild, rightChild] = this.children;

        if (this.operator === 'UNION') {
            yield* this._executeUnion(leftChild, rightChild, ctx);
        } else if (this.operator === 'INTERSECT') {
            yield* this._executeIntersect(leftChild, rightChild, ctx);
        } else if (this.operator === 'EXCEPT') {
            yield* this._executeExcept(leftChild, rightChild, ctx);
        }
    }

    async *_executeUnion(left, right, ctx) {
        if (this.all) {
            for await (const row of left.execute(ctx)) {
                yield row;
            }
            for await (const row of right.execute(ctx)) {
                yield row;
            }
        } else {
            const seen = new Set();
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                if (!seen.has(key)) {
                    seen.add(key);
                    yield row;
                }
            }
            for await (const row of right.execute(ctx)) {
                const key = this._rowKey(row);
                if (!seen.has(key)) {
                    seen.add(key);
                    yield row;
                }
            }
        }
    }

    async *_executeIntersect(left, right, ctx) {
        // Build frequency map from right side
        const rightCounts = new Map();
        for await (const row of right.execute(ctx)) {
            const key = this._rowKey(row);
            rightCounts.set(key, (rightCounts.get(key) || 0) + 1);
        }

        if (this.all) {
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                const count = rightCounts.get(key) || 0;
                if (count > 0) {
                    rightCounts.set(key, count - 1);
                    yield row;
                }
            }
        } else {
            const emitted = new Set();
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                if (rightCounts.has(key) && rightCounts.get(key) > 0 && !emitted.has(key)) {
                    emitted.add(key);
                    yield row;
                }
            }
        }
    }

    async *_executeExcept(left, right, ctx) {
        // Build frequency map from right side
        const rightCounts = new Map();
        for await (const row of right.execute(ctx)) {
            const key = this._rowKey(row);
            rightCounts.set(key, (rightCounts.get(key) || 0) + 1);
        }

        if (this.all) {
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                const count = rightCounts.get(key) || 0;
                if (count > 0) {
                    rightCounts.set(key, count - 1);
                } else {
                    yield row;
                }
            }
        } else {
            const emitted = new Set();
            const rightKeys = new Set(rightCounts.keys());
            for await (const row of left.execute(ctx)) {
                const key = this._rowKey(row);
                if (!rightKeys.has(key) && !emitted.has(key)) {
                    emitted.add(key);
                    yield row;
                }
            }
        }
    }

    /**
     * Serializes a row's projected values for identity comparison across all SQL types
     * (including BigInt, Decimal, temporal wrappers, and NULL).
     * @param {Object} row - A row with _projected array.
     * @returns {string} Serialized row key.
     */
    _rowKey(row) {
        return serializeKeyValue(row._projected);
    }

    toString() {
        return `SetOperation [${this.operator}${this.all ? ' ALL' : ''}]`;
    }
}
