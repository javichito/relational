/**
 * Base class for all physical plan nodes.
 */
export class PhysicalNode {
    constructor(type, children = []) {
        this.type = type;
        this.children = children;
    }

    /**
     * Pretty prints the plan tree. Includes cost estimates when available.
     */
    explain(indent = '') {
        const costStr = this.estimatedCost != null
            ? ` (cost=${this.estimatedCost.toFixed(2)})`
            : '';
        let result = `${indent}${this.toString()}${costStr}\n`;
        for (const child of this.children) {
            result += child.explain(indent + '  ');
        }
        return result;
    }

    toString() {
        return `${this.type}`;
    }

    // eslint-disable-next-line require-yield -- Abstract base: subclasses override with real yields
    async *execute(_ctx) {
        throw new Error(`${this.type} does not implement execute()`);
    }
}
