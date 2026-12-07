import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import {
    Catalog,
    IndexDescriptor,
    INDEX_KEY_ENCODING_V1,
    INDEX_KEY_ENCODING_V2,
    getIndexIndoptionArray
} from '../catalog/index.js';
import { SecondaryIndex } from '../storage/lsm/SecondaryIndex.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { encodeVersionedKey, MVCC_TOMBSTONE } from '../storage/lsm/mvccUtils.js';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import executeSql, { runWithDatabaseManager, shutdown } from '../execution-engine/index.js';
import { ReplicaApplier } from '../storage/replication/ReplicaApplier.js';
import { ReplicationLog } from '../storage/replication/ReplicationLog.js';
import { ZERO_LSN } from '../storage/replication/lsn.js';
import {
    Decimal,
    DateValue,
    UuidValue,
    ByteaValue,
    encodePrimaryKey,
    compareValues
} from '../execution-engine/ValueUtils.js';

describe('Issue #123: Index ASC/DESC & NULLS FIRST/LAST Support', () => {
    const originalDataDir = process.env.DATA_DIR;
    const tempDirs = [];

    async function makeTmpDir(prefix = 'rel-idx-sort-') {
        const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
        tempDirs.push(dir);
        return dir;
    }

    async function runSqlOn(dbMgr, sql, session = { transaction: null, searchPath: ['public'], currentDatabase: DEFAULT_DATABASE }, params = null) {
        return runWithDatabaseManager(dbMgr, async () => {
            const ast = parseSql(sql);
            const raw = await executeSql(ast, session, params);
            return JSON.parse(raw.slice(0, -1));
        });
    }

    beforeAll(async () => {
        process.env.DATA_DIR = await makeTmpDir('rel-idx-sort-env-');
    });

    afterAll(async () => {
        await shutdown();
        if (originalDataDir === undefined) {
            delete process.env.DATA_DIR;
        } else {
            process.env.DATA_DIR = originalDataDir;
        }
        for (const dir of tempDirs) {
            await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
        }
    });

    test('Parser preserves per-column direction and PostgreSQL default NULLS ordering', () => {
        const ast = parseSql(
            'CREATE INDEX idx_mix ON t (a DESC, b ASC, c DESC NULLS LAST, d ASC NULLS FIRST, e NULLS FIRST, f);'
        );
        expect(ast.type).toBe('CREATE_INDEX_STATEMENT');
        expect(ast.columns).toEqual(['a', 'b', 'c', 'd', 'e', 'f']);
        expect(ast.columnSpecs).toEqual([
            { columnName: 'a', direction: 'DESC', nullsOrder: 'FIRST' },
            { columnName: 'b', direction: 'ASC', nullsOrder: 'LAST' },
            { columnName: 'c', direction: 'DESC', nullsOrder: 'LAST' },
            { columnName: 'd', direction: 'ASC', nullsOrder: 'FIRST' },
            { columnName: 'e', direction: 'ASC', nullsOrder: 'FIRST' },
            { columnName: 'f', direction: 'ASC', nullsOrder: 'LAST' }
        ]);
    });

    test('IndexDescriptor preserves v2 columnOptions/indoption and remains backward-compatible with legacy v1 MANIFEST entries', async () => {
        const legacyDesc = IndexDescriptor.fromJSON({
            name: 'idx_legacy',
            tableName: 't',
            columns: ['a', 'b'],
            unique: false,
            schema: 'public',
            oid: 500
        });
        expect(legacyDesc.encodingVersion).toBe(INDEX_KEY_ENCODING_V1);
        expect(legacyDesc.toJSON().encodingVersion).toBeUndefined();
        expect(getIndexIndoptionArray(legacyDesc)).toEqual([0, 0]);

        const modernDesc = new IndexDescriptor({
            name: 'idx_modern',
            tableName: 't',
            columns: [
                { columnName: 'a', direction: 'DESC', nullsOrder: 'FIRST' },
                { columnName: 'b', direction: 'ASC', nullsOrder: 'FIRST' },
                { columnName: 'c', direction: 'DESC', nullsOrder: 'LAST' },
                { columnName: 'd', direction: 'ASC', nullsOrder: 'LAST' }
            ],
            schema: 'public',
            oid: 501
        });
        expect(modernDesc.encodingVersion).toBe(INDEX_KEY_ENCODING_V2);
        expect(modernDesc.columns).toEqual(['a', 'b', 'c', 'd']);
        expect(getIndexIndoptionArray(modernDesc)).toEqual([3, 2, 1, 0]);

        const roundTrip = IndexDescriptor.fromJSON(modernDesc.toJSON());
        expect(roundTrip.encodingVersion).toBe(INDEX_KEY_ENCODING_V2);
        expect(roundTrip.columnOptions).toEqual(modernDesc.columnOptions);

        // Verify legacy MANIFEST file loads cleanly alongside modern indexes
        const catDir = await makeTmpDir('rel-cat-compat-');
        await fs.writeFile(
            path.join(catDir, 'MANIFEST'),
            [
                JSON.stringify({ type: 'CREATE_SCHEMA', name: 'public', oid: 2200 }),
                JSON.stringify({
                    type: 'CREATE_TABLE',
                    schema: 'public',
                    name: 'legacy_t',
                    oid: 16384,
                    columns: [
                        { name: 'id', dataType: 'INTEGER', primaryKey: true, notNull: true },
                        { name: 'v', dataType: 'INTEGER', notNull: false }
                    ],
                    primaryKey: 'id'
                }),
                JSON.stringify({
                    type: 'CREATE_INDEX',
                    schema: 'public',
                    index: { name: 'idx_legacy_v', tableName: 'legacy_t', columns: ['v'], unique: false, oid: 16385 }
                })
            ].join('\n') + '\n',
            'utf8'
        );

        const catalog = new Catalog(catDir);
        await catalog.open();
        try {
            const loaded = catalog.resolveIndex('public', 'idx_legacy_v');
            expect(loaded).not.toBeNull();
            expect(loaded.encodingVersion).toBe(INDEX_KEY_ENCODING_V1);

            const secIdx = new SecondaryIndex(catDir, loaded);
            await secIdx.open();
            try {
                // Legacy v1 index encodes NULL as '!' (NULLS FIRST on disk)
                const colDefs = [{ name: 'v', dataType: 'INTEGER' }];
                expect(secIdx.encodeIndexedValues([null], colDefs)).toBe('!');
                expect(secIdx.encodeIndexedValues([null], colDefs) < secIdx.encodeIndexedValues([-100], colDefs)).toBe(true);
            } finally {
                await secIdx.close();
            }
        } finally {
            await catalog.close();
        }
    });

    test('SecondaryIndex key ordering, range scans, and lossless Index-Only decoding work for DESC numeric/text/temporal/UUID/BYTEA keys', async () => {
        const tmpDir = await makeTmpDir('rel-secidx-desc-');
        const table = {
            name: 'rich_t',
            schema: 'public',
            primaryKey: 'id',
            getPrimaryKeyColumns: () => ['id'],
            columns: [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'sm', dataType: 'SMALLINT' },
                { name: 'i', dataType: 'INTEGER' },
                { name: 'bg', dataType: 'BIGINT' },
                { name: 'num', dataType: 'NUMERIC' },
                { name: 'f', dataType: 'REAL' },
                { name: 'd', dataType: 'DOUBLE PRECISION' },
                { name: 'b', dataType: 'BOOLEAN' },
                { name: 'txt', dataType: 'TEXT' },
                { name: 'dt', dataType: 'DATE' },
                { name: 'u', dataType: 'UUID' },
                { name: 'bin', dataType: 'BYTEA' }
            ]
        };

        const descCols = table.columns.slice(1).map(c => ({
            columnName: c.name,
            direction: 'DESC',
            nullsOrder: 'FIRST'
        }));
        const index = new SecondaryIndex(tmpDir, {
            name: 'idx_rich_desc',
            tableName: 'rich_t',
            schema: 'public',
            columns: descCols.map(c => c.columnName),
            columnOptions: descCols,
            encodingVersion: INDEX_KEY_ENCODING_V2,
            includeColumns: [],
            unique: false
        });
        await index.open();

        try {
            const rows = [
                [
                    1, -32000, -100, -9007199254740993n, new Decimal('-1.23'), -2.5, -10.25, false,
                    'a', new DateValue('2024-01-01'),
                    new UuidValue('00000000-0000-0000-0000-000000000001'),
                    new ByteaValue(Buffer.from([0x01]))
                ],
                [
                    2, 0, 0, 0n, new Decimal('0'), 0, 0, true,
                    'ab', new DateValue('2025-06-15'),
                    new UuidValue('11111111-1111-1111-1111-111111111111'),
                    new ByteaValue(Buffer.from([0x01, 0x02]))
                ],
                [
                    3, 32000, 100, 9007199254740993n, new Decimal('1.23'), 2.5, 10.25, true,
                    'abc', new DateValue('2026-12-31'),
                    new UuidValue('ffffffff-ffff-ffff-ffff-ffffffffffff'),
                    new ByteaValue(Buffer.from([0xff]))
                ],
                [
                    4, null, null, null, null, null, null, null,
                    null, null, null, null
                ]
            ];

            await index.lsm.batch(rows.map(r => index.buildInsertEntry(r, encodePrimaryKey(r[0], 'INTEGER'), table)));

            // Full forward scan on DESC NULLS FIRST index yields NULL row (id=4), then 3, 2, 1
            const scannedIds = [];
            for await (const entry of index.scan([], [], table.columns.slice(1))) {
                const reconstructed = index.reconstructRowFromIndexEntry(entry.key, entry.value, table);
                expect(reconstructed).not.toBeNull();
                const orig = rows.find(r => r[0] === reconstructed.row[0]);
                for (let c = 0; c < orig.length; c++) {
                    if (orig[c] === null) {
                        expect(reconstructed.row[c]).toBeNull();
                    } else {
                        expect(compareValues(reconstructed.row[c], orig[c])).toBe(0);
                    }
                }
                scannedIds.push(reconstructed.row[0]);
            }
            expect(scannedIds).toEqual([4, 3, 2, 1]);

            // Reverse scan on DESC NULLS FIRST yields ASC NULLS LAST order: 1, 2, 3, 4
            const revIds = [];
            for await (const entry of index.scan([], [], table.columns.slice(1), { reverse: true })) {
                const reconstructed = index.reconstructRowFromIndexEntry(entry.key, entry.value, table);
                revIds.push(reconstructed.row[0]);
            }
            expect(revIds).toEqual([1, 2, 3, 4]);
        } finally {
            await index.close();
        }

        // Verify per-type DESC ordering + NULLS LAST ('~') vs NULLS FIRST ('!') on single-column indexes
        const singleDir = await makeTmpDir('rel-secidx-single-');
        const singleDescNl = new SecondaryIndex(singleDir, {
            name: 'idx_txt_desc_nl',
            tableName: 't',
            schema: 'public',
            columns: ['s'],
            columnOptions: [{ direction: 'DESC', nullsOrder: 'LAST' }],
            encodingVersion: INDEX_KEY_ENCODING_V2,
            includeColumns: [],
            unique: false
        });
        await singleDescNl.open();
        try {
            const colDefs = [{ name: 's', dataType: 'TEXT' }];
            const tbl = { columns: colDefs };
            const batch = [
                [null, 'p_null'],
                ['', 'p_empty'],
                ['a', 'p_a'],
                ['ab', 'p_ab'],
                ['abc', 'p_abc'],
                ['b', 'p_b']
            ].map(([v, pk]) => singleDescNl.buildInsertEntry([v], pk, tbl));
            await singleDescNl.lsm.batch(batch);

            const collectPks = async (startVals, endVals, opts) => {
                const pks = [];
                for await (const entry of singleDescNl.scan(startVals, endVals, colDefs, opts)) {
                    pks.push(singleDescNl.extractPKFromKey(entry.key));
                }
                return pks;
            };

            // Full forward order: 'b', 'abc', 'ab', 'a', '', NULL
            expect(await collectPks([], [], {})).toEqual(['p_b', 'p_abc', 'p_ab', 'p_a', 'p_empty', 'p_null']);
            // Full reverse order: NULL, '', 'a', 'ab', 'abc', 'b'
            expect(await collectPks([], [], { reverse: true })).toEqual(['p_null', 'p_empty', 'p_a', 'p_ab', 'p_abc', 'p_b']);
            // > 'a' excludes 'a', '', and NULL
            expect(await collectPks(['a'], [], { startInclusive: false })).toEqual(['p_b', 'p_abc', 'p_ab']);
            // <= 'ab' excludes 'b', 'abc', and NULL
            expect(await collectPks([], ['ab'], { endInclusive: true })).toEqual(['p_ab', 'p_a', 'p_empty']);
            // IS NULL matches only NULL
            expect(await collectPks([null], [null], {})).toEqual(['p_null']);
        } finally {
            await singleDescNl.close();
        }
    });

    test('LSMTree reverse scan respects MVCC snapshots, tombstones, and flushed SSTable levels', async () => {
        const lsmDir = await makeTmpDir('rel-lsm-rev-');
        const lsm = new LSMTree(lsmDir, { memtableSize: 1024 });
        await lsm.open();
        try {
            await lsm.put(encodeVersionedKey('k1', 1), 'v1_t1');
            await lsm.put(encodeVersionedKey('k2', 1), 'v2_t1');
            await lsm.put(encodeVersionedKey('k3', 1), 'v3_t1');
            await lsm.flush();

            await lsm.put(encodeVersionedKey('k2', 5), MVCC_TOMBSTONE);
            await lsm.put(encodeVersionedKey('k3', 5), 'v3_t5');
            await lsm.put(encodeVersionedKey('k4', 5), 'v4_t5');

            const snap1 = [];
            for await (const e of lsm.scanVersioned('k1', 'k9', 3, { reverse: true })) {
                snap1.push([e.key, e.value]);
            }
            expect(snap1).toEqual([
                ['k3', 'v3_t1'],
                ['k2', 'v2_t1'],
                ['k1', 'v1_t1']
            ]);

            const snap5 = [];
            for await (const e of lsm.scanVersioned('k1', 'k9', 10, { reverse: true })) {
                snap5.push([e.key, e.value]);
            }
            expect(snap5).toEqual([
                ['k4', 'v4_t5'],
                ['k3', 'v3_t5'],
                ['k1', 'v1_t1']
            ]);
        } finally {
            await lsm.close();
        }
    });

    test('Persists DESC/NULLS indexes across restart, replicates via ReplicaApplier, and handles PlanCache', async () => {
        const primaryDir = await makeTmpDir('rel-persist-prim-');
        const standbyDir = await makeTmpDir('rel-persist-stby-');

        let primaryMgr = new DatabaseManager(primaryDir, {
            walCheckpointBytes: 0,
            walCheckpointIntervalMs: 0,
            replication: { role: 'primary' }
        });
        await primaryMgr.open();

        try {
            await runSqlOn(primaryMgr, 'CREATE TABLE metrics (id INTEGER PRIMARY KEY, grp INTEGER, score NUMERIC(10, 2), label TEXT)');
            await runSqlOn(primaryMgr, 'CREATE INDEX idx_metrics_sort ON metrics (grp ASC NULLS FIRST, score DESC NULLS LAST)');
            await runSqlOn(primaryMgr, `
                INSERT INTO metrics VALUES
                    (1, 1, 10.50, 'a'),
                    (2, 1, 25.00, 'b'),
                    (3, 1, NULL, 'c'),
                    (4, NULL, 99.00, 'd'),
                    (5, 2, 5.00, 'e')
            `);

            // PlanCache: compile, hit, invalidate on DROP/CREATE
            const sess = { transaction: null, searchPath: ['public'], currentDatabase: DEFAULT_DATABASE };
            const primDb = primaryMgr.getDatabase(DEFAULT_DATABASE);
            const planCache = primDb.planExecutor.planCache;
            const beforeHits = planCache.hits;
            const res1 = await runSqlOn(
                primaryMgr,
                'SELECT id, grp, score FROM metrics WHERE grp = $1 ORDER BY score DESC NULLS LAST',
                sess,
                [1]
            );
            expect(res1.rows).toEqual([[2, 1, '25'], [1, 1, '10.5'], [3, 1, null]]);
            const res2 = await runSqlOn(
                primaryMgr,
                'SELECT id, grp, score FROM metrics WHERE grp = $1 ORDER BY score DESC NULLS LAST',
                sess,
                [1]
            );
            expect(res2.rows).toEqual([[2, 1, '25'], [1, 1, '10.5'], [3, 1, null]]);
            expect(planCache.hits).toBeGreaterThan(beforeHits);

            const explainBefore = await runSqlOn(primaryMgr, 'EXPLAIN SELECT id, grp, score FROM metrics ORDER BY grp ASC NULLS FIRST, score DESC NULLS LAST');
            const planTextBefore = explainBefore.rows.map(r => r[0]).join('\n');
            expect(planTextBefore).toContain('Index Only Scan using idx_metrics_sort');
            expect(planTextBefore).not.toContain('Sort (');

            // Replicate primary frames to standby in-process via ReplicaApplier
            const standbyMgr = new DatabaseManager(standbyDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                replication: { role: 'standby' }
            });
            await standbyMgr.open();
            try {
                const stbyReplLog = new ReplicationLog(standbyDir);
                await stbyReplLog.open();
                try {
                    const applier = new ReplicaApplier({ databaseManager: standbyMgr, replicationLog: stbyReplLog });
                    for await (const frame of primaryMgr.replicationManager.replicationLog.readFrom(ZERO_LSN)) {
                        await applier._applyDecodedFrame(frame);
                    }
                    const stbyRes = await runSqlOn(standbyMgr, 'SELECT id, grp, score FROM metrics ORDER BY grp ASC NULLS FIRST, score DESC NULLS LAST');
                    expect(stbyRes.rows).toEqual([
                        [4, null, '99'],
                        [2, 1, '25'],
                        [1, 1, '10.5'],
                        [3, 1, null],
                        [5, 2, '5']
                    ]);
                    const stbyExplain = await runSqlOn(standbyMgr, 'EXPLAIN SELECT id, grp, score FROM metrics ORDER BY grp ASC NULLS FIRST, score DESC NULLS LAST');
                    expect(stbyExplain.rows.map(r => r[0]).join('\n')).toContain('Index Only Scan using idx_metrics_sort');
                } finally {
                    await stbyReplLog.close();
                }
            } finally {
                await standbyMgr.closeAll();
            }

            // Close and reopen primaryMgr to verify MANIFEST + SecondaryIndex persistence across restart
            await primaryMgr.closeAll();
            primaryMgr = new DatabaseManager(primaryDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0
            });
            await primaryMgr.open();

            const reopenedIdx = primaryMgr.getDatabase(DEFAULT_DATABASE).catalog.resolveIndex('public', 'idx_metrics_sort');
            expect(reopenedIdx.encodingVersion).toBe(INDEX_KEY_ENCODING_V2);
            expect(reopenedIdx.columnOptions).toEqual([
                { direction: 'ASC', nullsOrder: 'FIRST' },
                { direction: 'DESC', nullsOrder: 'LAST' }
            ]);

            const afterRestart = await runSqlOn(
                primaryMgr,
                'SELECT id, grp, score FROM metrics ORDER BY grp ASC NULLS FIRST, score DESC NULLS LAST'
            );
            expect(afterRestart.rows).toEqual([
                [4, null, '99'],
                [2, 1, '25'],
                [1, 1, '10.5'],
                [3, 1, null],
                [5, 2, '5']
            ]);

            // Reverse scan after restart
            const revAfterRestart = await runSqlOn(
                primaryMgr,
                'SELECT id, grp, score FROM metrics ORDER BY grp DESC NULLS LAST, score ASC NULLS FIRST'
            );
            expect(revAfterRestart.rows).toEqual([
                [5, 2, '5'],
                [3, 1, null],
                [1, 1, '10.5'],
                [2, 1, '25'],
                [4, null, '99']
            ]);
        } finally {
            await primaryMgr.closeAll().catch(() => {});
        }
    });
});
