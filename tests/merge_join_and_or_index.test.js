import { PhysicalMergeJoin } from '../query-processor/physical-plan/PhysicalMergeJoin.js';
import { PhysicalBitmapOrScan } from '../query-processor/physical-plan/PhysicalBitmapOrScan.js';
import { PhysicalSeqScan } from '../query-processor/physical-plan/PhysicalSeqScan.js';
import { PhysicalSort } from '../query-processor/physical-plan/PhysicalSort.js';
import { PhysicalNode } from '../query-processor/physical-plan/PhysicalNode.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';

class ArrayScanNode extends PhysicalNode {
    constructor(tableName, alias, rows, columns) {
        super('PhysicalSeqScan', []);
        this.tableName = tableName;
        this.alias = alias;
        this.tableDescriptor = { schema: 'public', name: tableName, columns };
        this._rows = rows;
    }

    async *execute() {
        for (const r of this._rows) {
            yield r;
        }
    }
}

describe('PhysicalMergeJoin & PhysicalBitmapOrScan Unit Tests (#175)', () => {
    const mkCol = (name, dataType = 'INTEGER', primaryKey = false) => ({ name, dataType, primaryKey });
    const colExpr = (table, column, dataType = 'INTEGER') => ({
        type: 'BoundColumn',
        table,
        column,
        dataType
    });

    const buildMockCtx = (entries, workMem = '4MB') => {
        const tables = new Map();
        const columns = [];
        for (const { tableName, cols } of entries) {
            const desc = { schema: 'public', name: tableName, columns: cols };
            tables.set(`public.${tableName}`, desc);
            for (const c of cols) {
                columns.push({ name: c.name, tableName, schemaName: 'public', dataType: c.dataType });
            }
        }
        return {
            workMem,
            tables,
            columns,
            selectExpressions: [],
            fromClause: { type: 'JOIN_CLAUSE' }
        };
    };

    test('PhysicalMergeJoin spills skewed duplicate-key runs above work_mem with identical INNER/LEFT/RIGHT/FULL results', async () => {
        const leftRows = [];
        const rightRows = [];
        const pad = 'M'.repeat(120);

        for (let i = 1; i <= 5; i++) {
            leftRows.push([i, 10, `L_${i}_${pad}`]);
        }
        leftRows.push([100, 15, `L_unmatched_${pad}`]);
        leftRows.push([101, 20, `L_20_${pad}`]);
        leftRows.push([102, null, `L_null_${pad}`]);

        for (let i = 1; i <= 35; i++) {
            rightRows.push([i, 10, `R_${i}_${pad}`]);
        }
        rightRows.push([200, 20, `R_20_${pad}`]);
        rightRows.push([201, 25, `R_unmatched_${pad}`]);
        rightRows.push([202, null, `R_null_${pad}`]);

        const colsL = [mkCol('id', 'INTEGER', true), mkCol('k'), mkCol('pad', 'TEXT')];
        const colsR = [mkCol('id', 'INTEGER', true), mkCol('k'), mkCol('pad', 'TEXT')];
        const ctxTables = [
            { tableName: 'mj_l', cols: colsL },
            { tableName: 'mj_r', cols: colsR }
        ];

        const runJoin = async (joinType, workMem) => {
            const left = new ArrayScanNode('mj_l', null, leftRows, colsL);
            const right = new ArrayScanNode('mj_r', null, rightRows, colsR);
            const node = new PhysicalMergeJoin(
                left,
                right,
                [colExpr('mj_l', 'k')],
                [colExpr('mj_r', 'k')],
                joinType
            );
            const results = [];
            for await (const row of node.execute(buildMockCtx(ctxTables, workMem))) {
                results.push({
                    lId: row['public.mj_l']?.[0] ?? null,
                    rId: row['public.mj_r']?.[0] ?? null
                });
            }
            return { results, stats: node.lastExecutionStats };
        };

        for (const joinType of ['INNER', 'LEFT', 'RIGHT', 'FULL']) {
            const mem = await runJoin(joinType, '8MB');
            const spilled = await runJoin(joinType, '512B');
            expect(mem.stats.spilledGroups).toBe(0);
            expect(spilled.stats.spilledGroups).toBeGreaterThanOrEqual(1);
            expect(spilled.results).toEqual(mem.results);

            const expectedCount = joinType === 'INNER'
                ? (5 * 35 + 1)
                : (joinType === 'LEFT' || joinType === 'RIGHT' ? (5 * 35 + 3) : (5 * 35 + 5));
            expect(spilled.results).toHaveLength(expectedCount);
        }
    });

    test('PhysicalMergeJoin handles PhysicalSort inputs with NULLS LAST and residual predicates', async () => {
        const leftUnsorted = [
            [1, null, 10],
            [2, 20, 200],
            [3, 10, 5],
            [4, 10, 50]
        ];
        const rightUnsorted = [
            [10, 20, 100],
            [11, null, 1],
            [12, 10, 25]
        ];
        const colsL = [mkCol('id', 'INTEGER', true), mkCol('k'), mkCol('val')];
        const colsR = [mkCol('id', 'INTEGER', true), mkCol('k'), mkCol('min_val')];

        const sortL = new PhysicalSort(
            new ArrayScanNode('sl', null, leftUnsorted, colsL),
            [{ expression: colExpr('sl', 'k'), order: 'ASC' }]
        );
        const sortR = new PhysicalSort(
            new ArrayScanNode('sr', null, rightUnsorted, colsR),
            [{ expression: colExpr('sr', 'k'), order: 'ASC' }]
        );
        const residual = {
            type: 'BoundBinaryExpression',
            operator: 'MORE_THAN',
            left: colExpr('sl', 'val'),
            right: colExpr('sr', 'min_val'),
            dataType: 'BOOLEAN'
        };

        const mj = new PhysicalMergeJoin(
            sortL,
            sortR,
            [colExpr('sl', 'k')],
            [colExpr('sr', 'k')],
            'FULL',
            residual
        );

        const ctx = buildMockCtx([
            { tableName: 'sl', cols: colsL },
            { tableName: 'sr', cols: colsR }
        ], '4MB');

        const out = [];
        for await (const row of mj.execute(ctx)) {
            out.push([row['public.sl']?.[0] ?? null, row['public.sr']?.[0] ?? null]);
        }

        // k=10: id=3 fails val>min_val (5>25 false), id=4 matches id=12 (50>25); k=20 matches (200>100); NULLs unmatched
        expect(out).toContainEqual([4, 12]);
        expect(out).toContainEqual([2, 10]);
        expect(out).toContainEqual([3, null]);
        expect(out).toContainEqual([1, null]);
        expect(out).toContainEqual([null, 11]);
        expect(out).toHaveLength(5);
    });

    test('Optimizer.isNodeOrderedByKeys recognizes PK SeqScan, PhysicalSort, and chained PhysicalMergeJoin', () => {
        const optimizer = new Optimizer(null);
        const tableDesc = {
            schema: 'public',
            name: 't',
            primaryKey: 'a',
            getPrimaryKeyColumns: () => ['a', 'b'],
            columns: [mkCol('a', 'INTEGER', true), mkCol('b', 'INTEGER', true), mkCol('c', 'INTEGER')]
        };

        const pkSeq = new PhysicalSeqScan('t', 't', tableDesc);
        expect(optimizer.isNodeOrderedByKeys(pkSeq, [colExpr('t', 'a')])).toBe(true);
        expect(optimizer.isNodeOrderedByKeys(pkSeq, [colExpr('t', 'a'), colExpr('t', 'b')])).toBe(true);
        expect(optimizer.isNodeOrderedByKeys(pkSeq, [colExpr('t', 'b')])).toBe(false);

        const sortDesc = new PhysicalSort(pkSeq, [{ expression: colExpr('t', 'c'), order: 'DESC' }]);
        expect(optimizer.isNodeOrderedByKeys(sortDesc, [colExpr('t', 'c')])).toBe(false);

        const sortAsc = new PhysicalSort(pkSeq, [{ expression: colExpr('t', 'c'), order: 'ASC' }]);
        expect(optimizer.isNodeOrderedByKeys(sortAsc, [colExpr('t', 'c')])).toBe(true);

        const rightScan = new PhysicalSeqScan('u', 'u', {
            schema: 'public',
            name: 'u',
            primaryKey: 'a',
            getPrimaryKeyColumns: () => ['a'],
            columns: [mkCol('a', 'INTEGER', true)]
        });
        const innerMj = new PhysicalMergeJoin(pkSeq, rightScan, [colExpr('t', 'a')], [colExpr('u', 'a')], 'INNER');
        expect(optimizer.isNodeOrderedByKeys(innerMj, [colExpr('t', 'a')])).toBe(true);
        expect(optimizer.isNodeOrderedByKeys(innerMj, [colExpr('u', 'a')])).toBe(true);

        const leftMj = new PhysicalMergeJoin(pkSeq, rightScan, [colExpr('t', 'a')], [colExpr('u', 'a')], 'LEFT');
        expect(optimizer.isNodeOrderedByKeys(leftMj, [colExpr('u', 'a')])).toBe(false);
    });

    test('PhysicalBitmapOrScan deduplicates overlapping branch rows and formats EXPLAIN cleanly', async () => {
        const row1 = [1, 10, 20];
        row1._meta = { key: 'row:public.t:1', txId: 1 };
        const row2 = [2, 10, 99];
        row2._meta = { key: 'row:public.t:2', txId: 1 };
        const row3 = [3, 99, 20];
        row3._meta = { key: 'row:public.t:3', txId: 1 };

        const branchA = new ArrayScanNode('t', null, [row1, row2], []);
        branchA.toString = () => 'IndexScan [t USE INDEX idx_a (a)]';
        branchA.estimatedCost = 1.5;

        const branchB = new ArrayScanNode('t', null, [row1, row3], []);
        branchB.toString = () => 'IndexScan [t USE INDEX idx_b (b)]';
        branchB.estimatedCost = 1.5;

        const bitmapOr = new PhysicalBitmapOrScan('t', null, { schema: 'public', name: 't' }, [branchA, branchB]);
        bitmapOr.estimatedCost = 3.05;

        expect(bitmapOr.children).toHaveLength(0);
        expect(bitmapOr.explain()).toBe(
            'BitmapOrScan [t] (cost=3.05)\n' +
            '  IndexScan [t USE INDEX idx_a (a)] (cost=1.50)\n' +
            '  IndexScan [t USE INDEX idx_b (b)] (cost=1.50)\n'
        );

        const rows = [];
        for await (const r of bitmapOr.execute({
            tables: new Map(),
            columns: [],
            selectExpressions: [],
            fromClause: null
        })) {
            rows.push(r[0]);
        }
        expect(rows).toEqual([1, 2, 3]);
    });
});
