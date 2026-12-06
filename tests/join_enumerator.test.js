import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import { enumerateJoinOrder, DP_MAX_RELATIONS } from '../query-processor/optimizer/JoinEnumerator.js';
import { estimateJoinRows, annotateCosts } from '../query-processor/optimizer/CostModel.js';
import { collectSubtreeTableInfo } from '../query-processor/optimizer/PredicatePushdown.js';
import { PhysicalSeqScan, PhysicalSort } from '../query-processor/physical-plan/index.js';

function makeColStatsMap(entries) {
    const map = new Map();
    for (const [col, stats] of entries) {
        map.set(col, stats);
    }
    return map;
}

function makeMockCatalog(tableSpecs) {
    const counts = new Map();
    const colStats = new Map();
    const descriptors = new Map();
    const indexes = new Map();

    for (const spec of tableSpecs) {
        const key = `public.${spec.name}`;
        counts.set(key, spec.rows);
        if (spec.colStats) {
            colStats.set(key, makeColStatsMap(spec.colStats));
        }
        descriptors.set(spec.name, {
            name: spec.name,
            schema: 'public',
            primaryKey: spec.pk || 'id',
            columns: (spec.columns || ['id', 'k']).map(c => ({ name: c, dataType: 'INTEGER' })),
            getPrimaryKeyColumns() {
                return [spec.pk || 'id'];
            }
        });
        indexes.set(key, spec.indexes || []);
    }

    return {
        getRowCount(key) {
            return counts.get(key) ?? 0;
        },
        getColumnStats(key) {
            return colStats.get(key) ?? new Map();
        },
        getIndexesForTable(tableName, schema = 'public') {
            return indexes.get(`${schema}.${tableName}`) ?? [];
        },
        getTableDescriptor(name) {
            return descriptors.get(name);
        }
    };
}

function colExpr(table, column, dataType = 'INTEGER') {
    return { type: 'BoundColumn', table, column, dataType };
}

function eqExpr(leftTable, leftCol, rightTable, rightCol) {
    return {
        type: 'BoundBinaryExpression',
        operator: '=',
        left: colExpr(leftTable, leftCol),
        right: colExpr(rightTable, rightCol),
        dataType: 'BOOLEAN'
    };
}

function makeLeaf(catalog, tableName, rows) {
    const td = catalog.getTableDescriptor(tableName);
    const node = new PhysicalSeqScan(tableName, tableName, td);
    node.estimatedCost = rows * 1.01;
    return {
        node,
        tableInfo: collectSubtreeTableInfo(node),
        rows,
        cost: node.estimatedCost
    };
}

describe('DP Join Ordering & Cardinality Estimation (#92)', () => {
    test('estimateJoinRows uses nDistinct/nullFrac stats, PK uniqueness, and CROSS/non-equi formulas', () => {
        const catalog = makeMockCatalog([
            {
                name: 'users',
                rows: 1000,
                pk: 'id',
                columns: ['id', 'dept_id'],
                colStats: [['dept_id', { nDistinct: 20, nullFrac: 0.1 }]]
            },
            {
                name: 'depts',
                rows: 20,
                pk: 'id',
                columns: ['id'],
                colStats: [['id', { nDistinct: 20, nullFrac: 0 }]]
            }
        ]);

        const uNode = new PhysicalSeqScan('users', 'u', catalog.getTableDescriptor('users'));
        const dNode = new PhysicalSeqScan('depts', 'd', catalog.getTableDescriptor('depts'));

        const cross = estimateJoinRows({ leftRows: 1000, rightRows: 20 });
        expect(cross).toBe(20000);

        const nonEqui = estimateJoinRows({ leftRows: 1000, rightRows: 20, hasJoinCondition: true });
        expect(nonEqui).toBeCloseTo(6600, 4);

        const fkEqui = estimateJoinRows({
            leftRows: 1000,
            rightRows: 20,
            leftKeys: [colExpr('u', 'dept_id')],
            rightKeys: [colExpr('d', 'id')],
            hasJoinCondition: true,
            leftNode: uNode,
            rightNode: dNode,
            catalog
        });
        expect(fkEqui).toBeCloseTo(900, 4);

        // PK fallback without column stats should treat PK as unique (nDistinct = rows).
        const pkOnlyCatalog = makeMockCatalog([
            { name: 'a', rows: 500, pk: 'id' },
            { name: 'b', rows: 10, pk: 'id' }
        ]);
        const pkEqui = estimateJoinRows({
            leftRows: 500,
            rightRows: 10,
            leftKeys: [colExpr('a', 'id')],
            rightKeys: [colExpr('b', 'id')],
            hasJoinCondition: true,
            leftNode: new PhysicalSeqScan('a', 'a', pkOnlyCatalog.getTableDescriptor('a')),
            rightNode: new PhysicalSeqScan('b', 'b', pkOnlyCatalog.getTableDescriptor('b')),
            catalog: pkOnlyCatalog
        });
        expect(pkEqui).toBeCloseTo(10, 4);
    });

    test('DP enumerator improves cost over naive left-deep SQL order for skewed table sizes', () => {
        const catalog = makeMockCatalog([
            { name: 'big', rows: 5000, colStats: [['k', { nDistinct: 5000, nullFrac: 0 }]] },
            { name: 'med', rows: 500, colStats: [['k', { nDistinct: 500, nullFrac: 0 }]] },
            { name: 'tiny', rows: 5, colStats: [['k', { nDistinct: 5, nullFrac: 0 }]] }
        ]);
        const optimizer = new Optimizer(catalog);

        const leaves = [
            makeLeaf(catalog, 'big', 5000),
            makeLeaf(catalog, 'med', 500),
            makeLeaf(catalog, 'tiny', 5)
        ];
        const preds = [eqExpr('big', 'k', 'med', 'k'), eqExpr('med', 'k', 'tiny', 'k')];

        const { node, abovePreds } = enumerateJoinOrder({ leaves, predicates: preds, optimizer, catalog });
        expect(abovePreds).toHaveLength(0);
        expect(node.type).toBe('PhysicalHashJoin');

        // Top join should connect the tiny⋈med result (rows=5) with big rather than joining big⋈med first.
        const childTypes = node.children.map(c => c.type);
        expect(childTypes).toContain('PhysicalSeqScan');
        const scanSide = node.children.find(c => c.type === 'PhysicalSeqScan');
        expect(scanSide.tableName).toBe('big');

        const innerJoin = node.children.find(c => c.type !== 'PhysicalSeqScan');
        const innerTables = innerJoin.children.map(c => c.tableName).sort();
        expect(innerTables).toEqual(['med', 'tiny']);

        // Naive left-deep cost: (big ⋈_hj med) + big_med ⋈ tiny
        const naiveFirstCost = leaves[0].cost + leaves[1].cost + (10 + 500 * 0.05 + 5000 * 0.02);
        const naiveTotalCost = naiveFirstCost + leaves[2].cost + (10 + 5 * 0.05 + 500 * 0.02);
        expect(node.estimatedCost).toBeLessThan(naiveTotalCost);
    });

    test('DP enumerator constructs bushy trees when bushy preserves MergeJoin on both subtrees', () => {
        const catalog = makeMockCatalog([
            { name: 't1', rows: 200, pk: 'id', columns: ['id', 'x'] },
            { name: 't2', rows: 200, pk: 'id', columns: ['id', 'link'] },
            { name: 't3', rows: 200, pk: 'id', columns: ['id', 'link'] },
            { name: 't4', rows: 200, pk: 'id', columns: ['id', 'z'] }
        ]);
        const optimizer = new Optimizer(catalog);

        const leaves = [
            makeLeaf(catalog, 't1', 200),
            makeLeaf(catalog, 't2', 200),
            makeLeaf(catalog, 't3', 200),
            makeLeaf(catalog, 't4', 200)
        ];
        // t1.id=t2.id (PK MergeJoin), t3.id=t4.id (PK MergeJoin), t2.link=t3.link (unordered HashJoin)
        const preds = [
            eqExpr('t1', 'id', 't2', 'id'),
            eqExpr('t3', 'id', 't4', 'id'),
            eqExpr('t2', 'link', 't3', 'link')
        ];

        const { node } = enumerateJoinOrder({ leaves, predicates: preds, optimizer, catalog });
        expect(node.type).toBe('PhysicalHashJoin');
        expect(node.children[0].type).toBe('PhysicalMergeJoin');
        expect(node.children[1].type).toBe('PhysicalMergeJoin');

        const leftTables = node.children[0].children.map(c => c.tableName).sort();
        const rightTables = node.children[1].children.map(c => c.tableName).sort();
        expect([leftTables, rightTables]).toContainEqual(['t1', 't2']);
        expect([leftTables, rightTables]).toContainEqual(['t3', 't4']);
    });

    test('DP preserves interesting-order MergeJoin and picks cheapest join algorithm combination', () => {
        const catalog = makeMockCatalog([
            { name: 's1', rows: 200, pk: 'id', columns: ['id', 'k'] },
            { name: 's2', rows: 200, pk: 'id', columns: ['id', 'k'] },
            { name: 's3', rows: 100, pk: 'other', columns: ['other', 'k'] }
        ]);
        const optimizer = new Optimizer(catalog);

        // s1 and s2 naturally ordered on PK `id`; s3 explicitly sorted on `k` (unsorted PK `other`)
        const l1 = makeLeaf(catalog, 's1', 200);
        const l2 = makeLeaf(catalog, 's2', 200);
        const raw3 = new PhysicalSeqScan('s3', 's3', catalog.getTableDescriptor('s3'));
        const s3Sort = new PhysicalSort(raw3, [{ expression: colExpr('s3', 'k'), direction: 'ASC' }]);
        annotateCosts(s3Sort, catalog, optimizer.classifyPredicate.bind(optimizer));
        const l3 = {
            node: s3Sort,
            tableInfo: collectSubtreeTableInfo(s3Sort),
            rows: 100,
            cost: s3Sort.estimatedCost
        };

        const preds = [eqExpr('s1', 'id', 's2', 'id'), eqExpr('s2', 'k', 's3', 'k')];
        const { node } = enumerateJoinOrder({ leaves: [l1, l2, l3], predicates: preds, optimizer, catalog });

        // Bottom join s1⋈s2 uses MergeJoin (PK ordered), top join with s3 uses HashJoin (s2.k unordered).
        expect(node.type).toBe('PhysicalHashJoin');
        const joinChild = node.children.find(c => c.type === 'PhysicalMergeJoin');
        expect(joinChild).toBeDefined();
    });

    test('uses exact DP up to 8 relations and switches cleanly to connected greedy above maxDpRelations (10 relations)', () => {
        expect(DP_MAX_RELATIONS).toBe(8);

        // Verify 8-relation DP finishes rapidly and covers all relations
        const dpSpecs = [];
        for (let i = 1; i <= 8; i++) {
            dpSpecs.push({
                name: `d${i}`,
                rows: i === 5 ? 3 : 100 * i,
                pk: 'id',
                columns: ['id', 'prev_id']
            });
        }
        const dpCatalog = makeMockCatalog(dpSpecs);
        const dpOptimizer = new Optimizer(dpCatalog);
        const dpLeaves = dpSpecs.map(s => makeLeaf(dpCatalog, s.name, s.rows));
        const dpPreds = [];
        for (let i = 1; i < 8; i++) {
            dpPreds.push(eqExpr(`d${i}`, 'id', `d${i + 1}`, 'prev_id'));
        }
        const dpStart = performance.now();
        const dpRes = enumerateJoinOrder({ leaves: dpLeaves, predicates: dpPreds, optimizer: dpOptimizer, catalog: dpCatalog });
        expect(dpRes.abovePreds).toHaveLength(0);
        expect(dpRes.node).toBeDefined();
        expect(performance.now() - dpStart).toBeLessThan(200);

        // Verify greedy fallback above DP_MAX_RELATIONS (10 relations)
        const specs = [];
        for (let i = 1; i <= 10; i++) {
            specs.push({
                name: `g${i}`,
                rows: i === 5 ? 3 : 100 * i,
                pk: 'id',
                columns: ['id', 'prev_id']
            });
        }
        const catalog = makeMockCatalog(specs);
        const optimizer = new Optimizer(catalog);

        const leaves = specs.map(s => makeLeaf(catalog, s.name, s.rows));
        const preds = [];
        for (let i = 1; i < 10; i++) {
            preds.push(eqExpr(`g${i}`, 'id', `g${i + 1}`, 'prev_id'));
        }

        const start = performance.now();
        const { node, abovePreds } = enumerateJoinOrder({ leaves, predicates: preds, optimizer, catalog });
        const elapsed = performance.now() - start;

        expect(abovePreds).toHaveLength(0);
        expect(node).toBeDefined();
        expect(elapsed).toBeLessThan(100);

        // Collect all 10 leaf table names to guarantee connected greedy covered every relation.
        const visitedTables = new Set();
        const walk = (n) => {
            if (!n) return;
            if (n.tableName && (!n.children || n.children.length === 0)) {
                visitedTables.add(n.tableName);
                return;
            }
            for (const c of n.children || []) walk(c);
        };
        walk(node);
        expect(visitedTables.size).toBe(10);
    });
});
