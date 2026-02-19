
/**
 * Base class for all physical plan nodes.
 */
export class PhysicalNode {
    constructor(type, children = []) {
        this.type = type;
        this.children = children;
    }

    /**
     * Pretty prints the plan tree.
     */
    explain(indent = '') {
        let result = `${indent}${this.toString()}\n`;
        for (const child of this.children) {
            result += child.explain(indent + '  ');
        }
        return result;
    }

    toString() {
        return `${this.type}`;
    }
}

export class PhysicalSeqScan extends PhysicalNode {
    constructor(tableName, alias, tableDescriptor) {
        super('PhysicalSeqScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
    }

    toString() {
        return `SeqScan [${this.tableName} AS ${this.alias}]`;
    }
}

export class PhysicalIndexScan extends PhysicalNode {
    constructor(tableName, alias, tableDescriptor, indexName, condition) {
        super('PhysicalIndexScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = tableDescriptor;
        this.indexName = indexName;
        this.condition = condition;
    }

    toString() {
        return `IndexScan [${this.tableName} AS ${this.alias} USE INDEX ${this.indexName} COND ${this.condition}]`;
    }
}

export class PhysicalFilter extends PhysicalNode {
    constructor(input, condition) {
        super('PhysicalFilter', [input]);
        this.condition = condition;
    }
}

export class PhysicalProject extends PhysicalNode {
    constructor(input, projections) {
        super('PhysicalProject', [input]);
        this.projections = projections;
    }
}

export class PhysicalNestedLoopJoin extends PhysicalNode {
    constructor(left, right, condition, joinType) {
        super('PhysicalNestedLoopJoin', [left, right]);
        this.condition = condition;
        this.joinType = joinType;
    }
}

export class PhysicalHashJoin extends PhysicalNode {
    constructor(left, right, leftCol, rightCol, joinType) {
        super('PhysicalHashJoin', [left, right]);
        this.leftCol = leftCol;
        this.rightCol = rightCol;
        this.joinType = joinType;
    }
}

export class PhysicalSort extends PhysicalNode {
    constructor(input, sortExpressions) {
        super('PhysicalSort', [input]);
        this.sortExpressions = sortExpressions;
    }
}

export class PhysicalLimit extends PhysicalNode {
    constructor(input, limit, offset) {
        super('PhysicalLimit', [input]);
        this.limit = limit;
        this.offset = offset;
    }
}
