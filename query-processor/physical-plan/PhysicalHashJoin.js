import { PhysicalNode } from './PhysicalNode.js';

export class PhysicalHashJoin extends PhysicalNode {
    constructor(left, right, leftCol, rightCol, joinType) {
        super('PhysicalHashJoin', [left, right]);
        this.leftCol = leftCol;
        this.rightCol = rightCol;
        this.joinType = joinType;
    }
}
