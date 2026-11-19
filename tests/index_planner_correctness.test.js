import fs from 'fs';
import os from 'os';
import path from 'path';
import parseSql from '../parser/index.js';
import { Catalog } from '../catalog/index.js';
import { Binder } from '../query-processor/binder/Binder.js';
import { LogicalPlanner } from '../query-processor/planner/LogicalPlanner.js';
import { PredicatePushdown } from '../query-processor/optimizer/PredicatePushdown.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';
import { SecondaryIndex } from '../storage/lsm/SecondaryIndex.js';
import { IndexManager } from '../storage/lsm/IndexManager.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { buildRowKey } from '../storage/lsm/keyUtils.js';
import { PhysicalAggregate } from '../query-processor/physical-plan/PhysicalAggregate.js';
import { PhysicalSetOperation } from '../query-processor/physical-plan/PhysicalSetOperation.js';
import {
    Decimal,
    DateValue,
    TimeValue,
    TimestampValue,
    TimestampTZValue,
    IntervalValue,
    encodePrimaryKey,
    toStorageRow,
    serializeKeyValue
} from '../execution-engine/ValueUtils.js';

describe('PR 4 (#185): SecondaryIndex Encodings, BigInt Safety & Optimizer Correctness', () => {
    describe('SecondaryIndex order-preserving key encodings', () => {
        let tempDir;
        let idx;

        beforeEach(async () => {
            tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-secidx-enc-'));
            idx = new SecondaryIndex(tempDir, {
                name: 'idx_test',
                tableName: 't',
                columns: ['v'],
                includeColumns: [],
                unique: false,
                schema: 'public'
            });
            await idx.open();
        });

        afterEach(async () => {
            await idx.close();
            fs.rmSync(tempDir, { recursive: true, force: true });
        });

        test('NULL sorts strictly before non-null values for every supported SQL type', () => {
            const nullEnc = idx._encodeValue(null, 'TEXT');
            const samples = [
                [false, 'BOOLEAN'],
                [true, 'BOOLEAN'],
                [-32768, 'SMALLINT'],
                [-2147483648, 'INTEGER'],
                [-9223372036854775808n, 'BIGINT'],
                [-3.4e38, 'REAL'],
                [-1e308, 'DOUBLE PRECISION'],
                [new Decimal('-1e100'), 'NUMERIC'],
                ['', 'TEXT'],
                ['\0', 'TEXT'],
                [new DateValue('0001-01-01'), 'DATE'],
                [new TimeValue('00:00:00'), 'TIME'],
                [new TimestampValue('0001-01-01T00:00:00'), 'TIMESTAMP']
            ];

            for (const [val, type] of samples) {
                const enc = idx._encodeValue(val, type);
                expect(nullEnc < enc).toBe(true);
            }
        });

        test('TEXT keys sort strictly in lexicographic order including prefixes and special characters', () => {
            const table = { columns: [{ name: 'v', dataType: 'TEXT' }] };
            const strings = ['', '\0', ' ', '#', '$', '%', 'a', 'a\0', 'aa', 'ab', 'abc', 'b', 'ba', 'z', '|', '~'];
            const keys = strings.map((s, i) => idx.buildIndexKey([s], encodePrimaryKey(i, 'INTEGER'), table));

            for (let i = 0; i < keys.length - 1; i++) {
                expect(keys[i] < keys[i + 1]).toBe(true);
            }
        });

        test('composite TEXT+INT keys maintain exact tuple order across prefixes', () => {
            const compIdx = new SecondaryIndex(tempDir, {
                name: 'idx_comp',
                tableName: 't',
                columns: ['a', 'b'],
                includeColumns: [],
                unique: false,
                schema: 'public'
            });
            const table = {
                columns: [
                    { name: 'a', dataType: 'TEXT' },
                    { name: 'b', dataType: 'INTEGER' }
                ]
            };
            const tuples = [
                [null, 1],
                ['', null],
                ['', -10],
                ['a', null],
                ['a', 1],
                ['a', 2],
                ['ab', null],
                ['ab', -5],
                ['ab', 1],
                ['b', 0]
            ];
            const keys = tuples.map((row, i) => compIdx.buildIndexKey(row, encodePrimaryKey(i, 'INTEGER'), table));

            for (let i = 0; i < keys.length - 1; i++) {
                expect(keys[i] < keys[i + 1]).toBe(true);
            }
        });

        test('NUMERIC/DECIMAL encoding preserves exact numerical order across 30+ edge cases', () => {
            const orderedDecimals = [
                '-1e20',
                '-99999999999999999999.99',
                '-100.5',
                '-100',
                '-20',
                '-1.23',
                '-1.201',
                '-1.2',
                '-1.1',
                '-1',
                '-0.1',
                '-0.01',
                '-0.00001',
                '-1e-20',
                '0',
                '1e-20',
                '0.00001',
                '0.01',
                '0.1',
                '1',
                '1.1',
                '1.2',
                '1.201',
                '1.23',
                '5',
                '20',
                '100',
                '100.5',
                '99999999999999999999.99',
                '1e20'
            ];

            const table = { columns: [{ name: 'v', dataType: 'NUMERIC' }] };
            const keys = orderedDecimals.map((val, i) =>
                idx.buildIndexKey([new Decimal(val)], encodePrimaryKey(i, 'INTEGER'), table)
            );

            for (let i = 0; i < keys.length - 1; i++) {
                expect(keys[i] < keys[i + 1]).toBe(true);
            }

            // Canonical equality across scale, sign of zero, and JS numeric types
            expect(idx._encodeValue('-0', 'NUMERIC')).toBe(idx._encodeValue('0', 'NUMERIC'));
            expect(idx._encodeValue(new Decimal('-0.00'), 'NUMERIC')).toBe(idx._encodeValue(0, 'NUMERIC'));
            expect(idx._encodeValue('20.00', 'NUMERIC')).toBe(idx._encodeValue(20, 'NUMERIC'));
            expect(idx._encodeValue(20n, 'NUMERIC')).toBe(idx._encodeValue(new Decimal('20.000'), 'NUMERIC'));
            expect(idx._encodeValue('-1.200', 'NUMERIC')).toBe(idx._encodeValue('-1.2', 'NUMERIC'));
        });

        test('REAL and DOUBLE PRECISION normalize -0.0 to +0.0 and preserve signed order', () => {
            expect(idx._encodeValue(-0.0, 'REAL')).toBe(idx._encodeValue(0.0, 'REAL'));
            // Float32 underflow of -1e-46 rounds to -0.0 in IEEE 754 single precision
            expect(idx._encodeValue(-1e-46, 'REAL')).toBe(idx._encodeValue(0.0, 'REAL'));
            expect(idx._encodeValue(-0.0, 'DOUBLE PRECISION')).toBe(idx._encodeValue(0.0, 'DOUBLE PRECISION'));

            const floats = [-1e10, -100.5, -1.5, -0.001, 0, 0.001, 1.5, 100.5, 1e10];
            for (const type of ['REAL', 'DOUBLE PRECISION']) {
                const encoded = floats.map(f => idx._encodeValue(f, type));
                for (let i = 0; i < encoded.length - 1; i++) {
                    expect(encoded[i] < encoded[i + 1]).toBe(true);
                }
            }
        });

        test('BIGINT encoding unwraps storage objects and preserves full 64-bit signed order', () => {
            const values = [
                -9223372036854775808n,
                -9007199254740993n,
                -1n,
                0n,
                1n,
                9007199254740992n,
                9007199254740993n,
                9223372036854775807n
            ];
            const encoded = values.map(v => idx._encodeValue(v, 'BIGINT'));
            for (let i = 0; i < encoded.length - 1; i++) {
                expect(encoded[i] < encoded[i + 1]).toBe(true);
            }
            expect(idx._encodeValue({ __bigint: '9007199254740993' }, 'BIGINT')).toBe(
                idx._encodeValue(9007199254740993n, 'BIGINT')
            );
        });

        test('extractPKFromKey handles special characters in index names safely', () => {
            const specialIdx = new SecondaryIndex(tempDir, {
                name: 'idx|weird$name',
                tableName: 't',
                columns: ['v'],
                includeColumns: [],
                unique: false,
                schema: 'public'
            });
            const table = { columns: [{ name: 'v', dataType: 'TEXT' }] };
            const pk = encodePrimaryKey('pk_val', 'TEXT');
            const key = specialIdx.buildIndexKey(['hello'], pk, table);
            expect(specialIdx.extractPKFromKey(key)).toBe(pk);
        });
    });

    describe('SecondaryIndex scan bounds (TEXT, NUMERIC, NULL skipping, composite asymmetric)', () => {
        let tempDir;

        beforeEach(() => {
            tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-secidx-scan-'));
        });

        afterEach(() => {
            fs.rmSync(tempDir, { recursive: true, force: true });
        });

        async function collectPKs(index, startVals, endVals, colDefs, options) {
            const pks = [];
            for await (const entry of index.scan(startVals, endVals, colDefs, options)) {
                pks.push(index.extractPKFromKey(entry.key));
            }
            return pks;
        }

        test('TEXT range and exact scans respect prefix ordering and skip NULLs on upper-only bounds', async () => {
            const index = new SecondaryIndex(tempDir, {
                name: 'idx_txt',
                tableName: 't',
                columns: ['s'],
                includeColumns: [],
                unique: false,
                schema: 'public'
            });
            await index.open();
            try {
                const colDefs = [{ name: 's', dataType: 'TEXT' }];
                const table = { columns: colDefs };
                const entries = [
                    [null, 'p_null'],
                    ['', 'p_empty'],
                    ['a', 'p_a'],
                    ['ab', 'p_ab'],
                    ['abc', 'p_abc'],
                    ['b', 'p_b']
                ].map(([val, pk]) => index.buildInsertEntry([val], pk, table));
                await index.lsm.batch(entries);

                // Exact match 'a' must NOT match 'ab'
                expect(await collectPKs(index, ['a'], ['a'], colDefs)).toEqual(['p_a']);
                // Strict < 'ab' with excludeNulls returns '', 'a' (skips NULL and 'ab')
                expect(await collectPKs(index, [], ['ab'], colDefs, { endInclusive: false, excludeNulls: true }))
                    .toEqual(['p_empty', 'p_a']);
                // Inclusive <= 'ab' with excludeNulls returns '', 'a', 'ab'
                expect(await collectPKs(index, [], ['ab'], colDefs, { endInclusive: true, excludeNulls: true }))
                    .toEqual(['p_empty', 'p_a', 'p_ab']);
                // Strict > 'a' returns 'ab', 'abc', 'b'
                expect(await collectPKs(index, ['a'], [], colDefs, { startInclusive: false }))
                    .toEqual(['p_ab', 'p_abc', 'p_b']);
                // Inclusive >= 'a' returns 'a', 'ab', 'abc', 'b'
                expect(await collectPKs(index, ['a'], [], colDefs, { startInclusive: true }))
                    .toEqual(['p_a', 'p_ab', 'p_abc', 'p_b']);
            } finally {
                await index.close();
            }
        });

        test('NUMERIC range scan returns 20 and 100 for >= 20 and excludes NULL for < 20', async () => {
            const index = new SecondaryIndex(tempDir, {
                name: 'idx_num',
                tableName: 't',
                columns: ['price'],
                includeColumns: [],
                unique: false,
                schema: 'public'
            });
            await index.open();
            try {
                const colDefs = [{ name: 'price', dataType: 'NUMERIC' }];
                const table = { columns: colDefs };
                const entries = [
                    [null, 'p_null'],
                    [new Decimal('-50'), 'p_neg'],
                    [new Decimal('5'), 'p_5'],
                    [new Decimal('20.00'), 'p_20'],
                    [new Decimal('100'), 'p_100']
                ].map(([val, pk]) => index.buildInsertEntry([val], pk, table));
                await index.lsm.batch(entries);

                expect(await collectPKs(index, [20], [], colDefs, { startInclusive: true }))
                    .toEqual(['p_20', 'p_100']);
                expect(await collectPKs(index, [20], [], colDefs, { startInclusive: false }))
                    .toEqual(['p_100']);
                expect(await collectPKs(index, [], [20], colDefs, { endInclusive: false, excludeNulls: true }))
                    .toEqual(['p_neg', 'p_5']);
            } finally {
                await index.close();
            }
        });

        test('composite index supports asymmetric partial prefix bounds without crashing or leaking', async () => {
            const index = new SecondaryIndex(tempDir, {
                name: 'idx_ab',
                tableName: 't',
                columns: ['a', 'b'],
                includeColumns: [],
                unique: false,
                schema: 'public'
            });
            await index.open();
            try {
                const colDefs = [
                    { name: 'a', dataType: 'TEXT' },
                    { name: 'b', dataType: 'INTEGER' }
                ];
                const table = { columns: colDefs };
                const entries = [
                    ['a', null, 'p_a_null'],
                    ['a', 1, 'p_a_1'],
                    ['a', 5, 'p_a_5'],
                    ['a', 6, 'p_a_6'],
                    ['a', 10, 'p_a_10'],
                    ['ab', 7, 'p_ab_7'],
                    ['b', 2, 'p_b_2']
                ].map(([a, b, pk]) => index.buildInsertEntry([a, b], pk, table));
                await index.lsm.batch(entries);

                // WHERE a = 'a' AND b > 5 -> startValues = ['a', 5], endValues = ['a']
                expect(await collectPKs(index, ['a', 5], ['a'], colDefs, {
                    startInclusive: false,
                    endInclusive: true,
                    startColumnDefs: colDefs,
                    endColumnDefs: [colDefs[0]]
                })).toEqual(['p_a_6', 'p_a_10']);

                // WHERE a = 'a' AND b < 5 -> startValues = ['a'], endValues = ['a', 5], skip NULL in b
                expect(await collectPKs(index, ['a'], ['a', 5], colDefs, {
                    startInclusive: true,
                    endInclusive: false,
                    excludeNulls: true,
                    startColumnDefs: [colDefs[0]],
                    endColumnDefs: colDefs
                })).toEqual(['p_a_1']);

                // WHERE a = 'a' (equality only) MUST still return ('a', NULL)
                expect(await collectPKs(index, ['a'], ['a'], colDefs, {
                    startInclusive: true,
                    endInclusive: true,
                    excludeNulls: false,
                    startColumnDefs: [colDefs[0]],
                    endColumnDefs: [colDefs[0]]
                })).toEqual(['p_a_null', 'p_a_1', 'p_a_5', 'p_a_6', 'p_a_10']);
            } finally {
                await index.close();
            }
        });
    });

    describe('serializeKeyValue & BigInt safety across Aggregate, SetOperation, and Unique Index Backfill', () => {
        test('serializeKeyValue handles BigInt, Decimal, -0, temporal types, and avoids delimiter collisions', () => {
            expect(serializeKeyValue(9007199254740993n)).not.toBe(serializeKeyValue(9007199254740992n));
            expect(serializeKeyValue(20)).toBe(serializeKeyValue(20n));
            expect(serializeKeyValue(new Decimal('20.00'))).toBe(serializeKeyValue(20));
            expect(serializeKeyValue(-0)).toBe(serializeKeyValue(0));
            expect(serializeKeyValue(new Decimal('-0'))).toBe(serializeKeyValue(0n));
            expect(serializeKeyValue(1)).not.toBe(serializeKeyValue('1'));
            expect(serializeKeyValue(null)).not.toBe(serializeKeyValue('null'));
            expect(serializeKeyValue(['a,b'])).not.toBe(serializeKeyValue(['a', 'b']));
            expect(serializeKeyValue(['a",str:"b'])).not.toBe(serializeKeyValue(['a', 'b']));
            expect(serializeKeyValue(new DateValue('2024-01-01'))).toBe('date:2024-01-01');
            expect(serializeKeyValue(new TimeValue('12:30:00'))).toBe('time:12:30:00');
            expect(serializeKeyValue(new TimestampValue('2024-01-01T12:30:00'))).toBe('timestamp:2024-01-01T12:30:00');
            expect(serializeKeyValue(new TimestampTZValue('2024-01-01T12:30:00.000Z'))).toBe('timestamptz:2024-01-01T12:30:00.000Z');
            expect(serializeKeyValue(new IntervalValue('P1D'))).toBe('interval:P1D');
            expect(serializeKeyValue({ __bigint: '42' })).toBe(serializeKeyValue(42n));
        });

        test('PhysicalAggregate groups BIGINT keys above MAX_SAFE_INTEGER accurately', async () => {
            const mockChild = {
                async *execute() {
                    yield [9007199254740992n, 1];
                    yield [9007199254740993n, 2];
                    yield [9007199254740992n, 3];
                }
            };
            const groupExpr = { type: 'BoundColumn', column: 'id', table: 't', dataType: 'BIGINT' };
            const agg = new PhysicalAggregate(mockChild, [groupExpr], null, true);

            const ctx = {
                tables: new Map([['t', { columns: [{ name: 'id', dataType: 'BIGINT' }, { name: 'v', dataType: 'INTEGER' }] }]]),
                columns: [
                    { name: 'id', tableName: 't', dataType: 'BIGINT' },
                    { name: 'v', tableName: 't', dataType: 'INTEGER' }
                ],
                selectExpressions: [],
                fromClause: null
            };

            const groups = [];
            for await (const g of agg.execute(ctx)) {
                groups.push(g);
            }
            expect(groups).toHaveLength(2);
            expect(groups[0].rows).toHaveLength(2);
            expect(groups[1].rows).toHaveLength(1);
        });

        test('PhysicalSetOperation handles BIGINT rows without TypeError', async () => {
            const makeChild = (rows) => ({
                async *execute() {
                    for (const r of rows) yield { _projected: r };
                }
            });
            const left = makeChild([[9007199254740992n], [9007199254740993n]]);
            const right = makeChild([[9007199254740993n], [9007199254740994n]]);

            const union = new PhysicalSetOperation(left, right, 'UNION', false, []);
            const unionRows = [];
            for await (const r of union.execute({})) unionRows.push(r._projected[0]);
            expect(unionRows).toEqual([9007199254740992n, 9007199254740993n, 9007199254740994n]);

            const intersect = new PhysicalSetOperation(left, right, 'INTERSECT', false, []);
            const interRows = [];
            for await (const r of intersect.execute({})) interRows.push(r._projected[0]);
            expect(interRows).toEqual([9007199254740993n]);

            const except = new PhysicalSetOperation(left, right, 'EXCEPT', false, []);
            const excRows = [];
            for await (const r of except.execute({})) excRows.push(r._projected[0]);
            expect(excRows).toEqual([9007199254740992n]);
        });

        test('IndexManager.createIndex UNIQUE backfill handles BIGINT and NUMERIC storage rows', async () => {
            const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-idxmgr-bigint-'));
            const lsm = new LSMTree(path.join(tempDir, 'primary'));
            const indexManager = new IndexManager(tempDir);
            await lsm.open();
            await indexManager.init(new Map());

            try {
                const bigTable = {
                    name: 'bigs',
                    schema: 'public',
                    columns: [
                        { name: 'id', dataType: 'INTEGER', primaryKey: true },
                        { name: 'b', dataType: 'BIGINT' }
                    ]
                };

                await lsm.put(buildRowKey('bigs', encodePrimaryKey(1, 'INTEGER')), toStorageRow([1, 9007199254740992n]));
                await lsm.put(buildRowKey('bigs', encodePrimaryKey(2, 'INTEGER')), toStorageRow([2, 9007199254740993n]));
                await lsm.put(buildRowKey('bigs', encodePrimaryKey(3, 'INTEGER')), toStorageRow([3, null]));
                await lsm.put(buildRowKey('bigs', encodePrimaryKey(4, 'INTEGER')), toStorageRow([4, null]));

                const idx = await indexManager.createIndex({
                    name: 'idx_uniq_big',
                    tableName: 'bigs',
                    columns: ['b'],
                    includeColumns: [],
                    unique: true,
                    schema: 'public'
                }, bigTable, lsm);

                expect(await idx.hasUniqueViolation([5, 9007199254740993n], bigTable)).toBe(true);
                expect(await idx.hasUniqueViolation([5, 9007199254740994n], bigTable)).toBe(false);

                // Duplicate BIGINT row must fail UNIQUE index backfill cleanly (not crash on BigInt)
                await lsm.put(buildRowKey('bigs', encodePrimaryKey(5, 'INTEGER')), toStorageRow([5, 9007199254740992n]));
                await expect(indexManager.createIndex({
                    name: 'idx_uniq_big_dup',
                    tableName: 'bigs',
                    columns: ['b'],
                    includeColumns: [],
                    unique: true,
                    schema: 'public'
                }, bigTable, lsm)).rejects.toThrow(/duplicate values/i);

                // Duplicate NUMERIC across different scales (20 vs 20.00) must also fail UNIQUE backfill
                const numTable = {
                    name: 'nums',
                    schema: 'public',
                    columns: [
                        { name: 'id', dataType: 'INTEGER', primaryKey: true },
                        { name: 'price', dataType: 'NUMERIC' }
                    ]
                };
                await lsm.put(buildRowKey('nums', encodePrimaryKey(1, 'INTEGER')), toStorageRow([1, new Decimal('20')]));
                await lsm.put(buildRowKey('nums', encodePrimaryKey(2, 'INTEGER')), toStorageRow([2, new Decimal('20.00')]));
                await expect(indexManager.createIndex({
                    name: 'idx_uniq_num_dup',
                    tableName: 'nums',
                    columns: ['price'],
                    includeColumns: [],
                    unique: true,
                    schema: 'public'
                }, numTable, lsm)).rejects.toThrow(/duplicate values/i);
            } finally {
                await indexManager.close();
                await lsm.close();
                fs.rmSync(tempDir, { recursive: true, force: true });
            }
        });
    });

    describe('PredicatePushdown & Optimizer.canEliminateSort correctness', () => {
        let testDir;
        let catalog;
        let binder;
        let planner;
        let pushdown;
        let optimizer;

        beforeEach(async () => {
            testDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-opt-correct-'));
            catalog = new Catalog(testDir);
            await catalog.open();
            await catalog.createTable('public', 'a', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'x', dataType: 'INTEGER' },
                { name: 'y', dataType: 'TEXT' },
                { name: 'nn', dataType: 'INTEGER', notNull: true }
            ]);
            await catalog.createTable('public', 'b', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'y', dataType: 'INTEGER' },
                { name: 's', dataType: 'TEXT' }
            ]);
            await catalog.createTable('public', 'c', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'z', dataType: 'INTEGER' }
            ]);
            await catalog.createIndex({ name: 'idx_a_x', tableName: 'a', columns: ['x'], schema: 'public' });
            await catalog.createIndex({ name: 'idx_a_x_y', tableName: 'a', columns: ['x', 'y'], schema: 'public' });
            await catalog.createIndex({ name: 'idx_a_x_nn', tableName: 'a', columns: ['x', 'nn'], schema: 'public' });
            catalog.updateStats('public.a', 1000);

            binder = new Binder(catalog);
            planner = new LogicalPlanner();
            pushdown = new PredicatePushdown();
            optimizer = new Optimizer(catalog);
        });

        afterEach(async () => {
            await catalog.close();
            fs.rmSync(testDir, { recursive: true, force: true });
        });

        function findNode(root, predicate) {
            if (!root) return null;
            if (predicate(root)) return root;
            for (const child of root.children || []) {
                const found = findNode(child, predicate);
                if (found) return found;
            }
            return null;
        }

        test('PredicatePushdown keeps cross-table CAST, COALESCE, NULLIF, CASE, BETWEEN predicates above JOIN', () => {
            const crossTableQueries = [
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE a.x = COALESCE(b.y, 0);',
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE a.x = b.s::INTEGER;',
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE a.x = CASE WHEN b.y > 0 THEN b.y ELSE 0 END;',
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE a.x BETWEEN b.y AND 100;',
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE NULLIF(a.x, b.y) IS NULL;'
            ];

            for (const sql of crossTableQueries) {
                const bound = binder.bind(parseSql(sql));
                const logical = planner.plan(bound);
                const pushed = pushdown.optimize(logical);

                // Filter must remain ABOVE the LogicalJoin, not pushed into either scan
                const joinNode = findNode(pushed, n => n.type === 'LogicalJoin');
                expect(joinNode).not.toBeNull();
                expect(joinNode.children[0].type).toBe('LogicalScan');
                expect(joinNode.children[1].type).toBe('LogicalScan');
                const filterAboveJoin = findNode(pushed, n => n.type === 'LogicalFilter' && n.children[0] === joinNode);
                expect(filterAboveJoin).not.toBeNull();
            }
        });

        test('PredicatePushdown still pushes single-table CAST/COALESCE/IS NULL predicates to the safe join side', () => {
            const bound = binder.bind(parseSql(
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE COALESCE(a.x, 0) > 10 AND b.s::INTEGER = 5;'
            ));
            const pushed = pushdown.optimize(planner.plan(bound));
            const joinNode = findNode(pushed, n => n.type === 'LogicalJoin');

            expect(joinNode.children[0].type).toBe('LogicalFilter');
            expect(joinNode.children[1].type).toBe('LogicalFilter');

            // LEFT JOIN must NOT push b.y IS NULL to the nullable right side
            const leftJoinBound = binder.bind(parseSql(
                'SELECT * FROM a LEFT JOIN b ON a.id = b.id WHERE b.y IS NULL;'
            ));
            const leftJoinPushed = pushdown.optimize(planner.plan(leftJoinBound));
            const leftJoin = findNode(leftJoinPushed, n => n.type === 'LogicalJoin');
            expect(leftJoin.children[1].type).toBe('LogicalScan');
        });

        test('PredicatePushdown never pushes subquery predicates below JOIN and detects correlated tables', () => {
            const subquerySqls = [
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE EXISTS (SELECT 1 FROM c WHERE c.z = a.x AND c.id = b.id);',
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE a.x IN (SELECT c.z FROM c WHERE c.id = b.id);',
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE a.x = (SELECT MAX(c.z) FROM c WHERE c.id = b.id);',
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE a.x > ANY (SELECT c.z FROM c WHERE c.id = b.id);',
                'SELECT * FROM a JOIN b ON a.id = b.id WHERE a.x > ALL (SELECT c.z FROM c WHERE c.id = b.id);'
            ];

            for (const sql of subquerySqls) {
                const bound = binder.bind(parseSql(sql));
                const tables = pushdown._getTablesInCondition(bound.where);
                expect(tables).toEqual(expect.arrayContaining(['a', 'b']));

                const pushed = pushdown.optimize(planner.plan(bound));
                const joinNode = findNode(pushed, n => n.type === 'LogicalJoin');
                expect(joinNode.children[0].type).toBe('LogicalScan');
                expect(joinNode.children[1].type).toBe('LogicalScan');
            }
        });

        test('Optimizer.canEliminateSort safely handles non-column expressions and nullable unconstrained columns', () => {
            // Non-column ORDER BY expressions over an indexed scan must NOT throw TypeError
            const nonColQueries = [
                'SELECT x FROM a WHERE x > 10 ORDER BY x + 1;',
                'SELECT x, id FROM a WHERE x > 10 ORDER BY 1;',
                'SELECT x FROM a WHERE x > 10 ORDER BY COALESCE(x, 0);'
            ];
            for (const sql of nonColQueries) {
                const bound = binder.bind(parseSql(sql));
                const physical = optimizer.optimize(pushdown.optimize(planner.plan(bound)));
                expect(findNode(physical, n => n.type === 'PhysicalSort')).not.toBeNull();
            }

            // Single-column constrained ASC ORDER BY eliminates sort
            const elimBound = binder.bind(parseSql('SELECT x FROM a WHERE x > 10 ORDER BY x ASC;'));
            const elimPhysical = optimizer.optimize(pushdown.optimize(planner.plan(elimBound)));
            expect(findNode(elimPhysical, n => n.type === 'PhysicalSort')).toBeNull();
            expect(findNode(elimPhysical, n => n.type === 'PhysicalIndexScan')).not.toBeNull();

            // Composite index (x, y) with nullable unconstrained y must NOT eliminate sort (NULLS LAST vs index NULLS FIRST)
            const nullableSortBound = binder.bind(parseSql('SELECT x, y FROM a WHERE x = 5 ORDER BY x, y ASC;'));
            const nullableSortPhysical = optimizer.optimize(pushdown.optimize(planner.plan(nullableSortBound)));
            expect(findNode(nullableSortPhysical, n => n.type === 'PhysicalSort')).not.toBeNull();

            // Composite index (x, nn) where nn is NOT NULL can eliminate sort
            const notNullSortBound = binder.bind(parseSql('SELECT x, nn FROM a WHERE x = 5 AND nn > 0 ORDER BY x, nn ASC;'));
            const notNullSortPhysical = optimizer.optimize(pushdown.optimize(planner.plan(notNullSortBound)));
            expect(findNode(notNullSortPhysical, n => n.type === 'PhysicalSort')).toBeNull();
        });
    });
});
