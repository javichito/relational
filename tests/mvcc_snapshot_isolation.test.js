import fs from 'fs';
import os from 'os';
import path from 'path';
import parseSql from '../parser/index.js';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { SecondaryIndex } from '../storage/lsm/SecondaryIndex.js';
import {
    encodeVersionedKey,
    decodeVersionedKey,
    isMvccTombstone,
    buildVersionScanRange,
    MVCC_TOMBSTONE
} from '../storage/lsm/mvccUtils.js';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { TransactionManager, TX_EPOCH_FILENAME } from '../execution-engine/TransactionManager.js';
import { buildRowKey } from '../storage/lsm/keyUtils.js';
import { encodePrimaryKey, toStorageRow } from '../execution-engine/ValueUtils.js';

describe('MVCC Storage Versioning, Snapshot Isolation, RYOW & Compaction GC (#10)', () => {
    let tempDir;
    let executeSql;
    let getDatabaseManager;
    let cleanupSession;
    let shutdown;

    /**
     * Execute a SQL statement in-process against `executeSql` and parse its JSON response.
     * @param {string} sql
     * @param {Object} session
     * @returns {Promise<Object>}
     */
    async function runSql(sql, session) {
        const raw = await executeSql(parseSql(sql), session);
        const trimmed = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
        return JSON.parse(trimmed);
    }

    /**
     * Collect all entries from an async iterable into an array.
     * @param {AsyncIterable} iter
     * @returns {Promise<Array>}
     */
    async function collectAsync(iter) {
        const out = [];
        for await (const item of iter) {
            out.push(item);
        }
        return out;
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-mvcc-si-'));
        process.env.DATA_DIR = tempDir;

        const engine = await import('../execution-engine/index.js');
        executeSql = engine.default;
        getDatabaseManager = engine.getDatabaseManager;
        cleanupSession = engine.cleanupSession;
        shutdown = engine.shutdown;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('1. MVCC Key Encoding & LSMTree Versioned Storage APIs', () => {
        test('encodeVersionedKey/decodeVersionedKey preserve sort invariants including prefix keys and legacy keys', () => {
            const k1 = 'row:public.t:s61';     // 'a'
            const k2 = 'row:public.t:s6162';   // 'ab' (k1 is a proper prefix of k2)

            const k1v1 = encodeVersionedKey(k1, 1);
            const k1v10 = encodeVersionedKey(k1, 10);
            const k1v1000 = encodeVersionedKey(k1, 1000);
            const k1Range = buildVersionScanRange(k1);
            const k2v1000 = encodeVersionedKey(k2, 1000);

            // Strict ordering: legacy K1 < K1@1000 < K1@10 < K1@1 < K1_end < K2 < K2@1000
            expect(k1 < k1v1000).toBe(true);
            expect(k1v1000 < k1v10).toBe(true);
            expect(k1v10 < k1v1).toBe(true);
            expect(k1v1 < k1Range.endKey).toBe(true);
            expect(k1Range.endKey < k2).toBe(true);
            expect(k2 < k2v1000).toBe(true);

            expect(decodeVersionedKey(k1)).toEqual({ logicalKey: k1, txId: 0, isVersioned: false });
            expect(decodeVersionedKey(k1v1)).toEqual({ logicalKey: k1, txId: 1, isVersioned: true });
            expect(decodeVersionedKey(k1v1000)).toEqual({ logicalKey: k1, txId: 1000, isVersioned: true });
            expect(isMvccTombstone(MVCC_TOMBSTONE)).toBe(true);
            expect(isMvccTombstone([1, 'row'])).toBe(false);
            expect(isMvccTombstone(null)).toBe(false);
        });

        test('getVersionedWithMeta and scanVersioned resolve versions across MemTable, SSTables, legacy keys, and tombstones', async () => {
            const lsmDir = path.join(tempDir, 'lsm_mvcc_unit');
            const lsm = new LSMTree(lsmDir);
            await lsm.open();

            try {
                // Legacy unversioned key (txId = 0) + versioned updates across SSTable and MemTable
                await lsm.put('row:public.items:k1', [1, 'legacy']);
                await lsm.put(encodeVersionedKey('row:public.items:k1', 5), [1, 'v5']);
                await lsm.put(encodeVersionedKey('row:public.items:k2', 3), [2, 'v3']);
                await lsm.checkpoint();

                // Newer versions in activeMemtable (including tombstone shadowing k1 and re-insert of k2)
                await lsm.put(encodeVersionedKey('row:public.items:k1', 10), MVCC_TOMBSTONE);
                await lsm.put(encodeVersionedKey('row:public.items:k2', 8), [2, 'v8']);
                await lsm.put(encodeVersionedKey('row:public.items:k3', 12), [3, 'v12']);

                // Point lookups across snapshots
                expect(await lsm.getVersionedWithMeta('row:public.items:k1', 0)).toEqual({ value: [1, 'legacy'], txId: 0 });
                expect(await lsm.getVersionedWithMeta('row:public.items:k1', 4)).toEqual({ value: [1, 'legacy'], txId: 0 });
                expect(await lsm.getVersionedWithMeta('row:public.items:k1', 5)).toEqual({ value: [1, 'v5'], txId: 5 });
                expect(await lsm.getVersionedWithMeta('row:public.items:k1', 9)).toEqual({ value: [1, 'v5'], txId: 5 });
                expect(await lsm.getVersionedWithMeta('row:public.items:k1', 10)).toBeNull();
                expect(await lsm.getVersioned('row:public.items:k1', Infinity)).toBeNull();

                expect(await lsm.getVersionedWithMeta('row:public.items:k2', 2)).toBeNull();
                expect(await lsm.getVersionedWithMeta('row:public.items:k2', 5)).toEqual({ value: [2, 'v3'], txId: 3 });
                expect(await lsm.getVersionedWithMeta('row:public.items:k2', 8)).toEqual({ value: [2, 'v8'], txId: 8 });

                // Range scans across snapshots
                const at0 = await collectAsync(lsm.scanVersioned('row:public.items:', 'row:public.items:~', 0));
                expect(at0).toEqual([{ key: 'row:public.items:k1', value: [1, 'legacy'], txId: 0 }]);

                const at5 = await collectAsync(lsm.scanVersioned('row:public.items:', 'row:public.items:~', 5));
                expect(at5).toEqual([
                    { key: 'row:public.items:k1', value: [1, 'v5'], txId: 5 },
                    { key: 'row:public.items:k2', value: [2, 'v3'], txId: 3 }
                ]);

                const at10 = await collectAsync(lsm.scanVersioned('row:public.items:', 'row:public.items:~', 10));
                expect(at10).toEqual([
                    { key: 'row:public.items:k2', value: [2, 'v8'], txId: 8 }
                ]);

                const atLatest = await collectAsync(lsm.scanVersioned('row:public.items:', 'row:public.items:~', Infinity));
                expect(atLatest).toEqual([
                    { key: 'row:public.items:k2', value: [2, 'v8'], txId: 8 },
                    { key: 'row:public.items:k3', value: [3, 'v12'], txId: 12 }
                ]);
            } finally {
                await lsm.close();
            }
        });
    });

    describe('2. Multi-Session MVCC, Snapshot Isolation & Conflict Detection', () => {
        beforeEach(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS si_accounts;', admin);
            await runSql('DROP TABLE IF EXISTS si_logs;', admin);
            await runSql('CREATE TABLE si_accounts (id INTEGER PRIMARY KEY, name TEXT, bal INTEGER, tier TEXT);', admin);
            await runSql('CREATE INDEX idx_si_tier ON si_accounts (tier);', admin);
            await runSql('CREATE UNIQUE INDEX idx_si_name ON si_accounts (name);', admin);
            await runSql("INSERT INTO si_accounts VALUES (1, 'Alice', 100, 'gold');", admin);
            await runSql("INSERT INTO si_accounts VALUES (2, 'Bob', 200, 'silver');", admin);
            await runSql("INSERT INTO si_accounts VALUES (3, 'Carol', 300, 'gold');", admin);

            await runSql('CREATE TABLE si_logs (id INTEGER PRIMARY KEY, account_id INTEGER, note TEXT);', admin);
            await runSql("INSERT INTO si_logs VALUES (1, 1, 'init');", admin);
        });

        test('REPEATABLE READ isolates SELECTs from concurrent INSERT, UPDATE, and DELETE on both SeqScan and IndexScan', async () => {
            const reader = { transaction: null };
            const writer = { transaction: null };

            // Confirm the indexed query uses PhysicalIndexScan
            const explain = await runSql("EXPLAIN SELECT id, name, bal FROM si_accounts WHERE tier = 'gold';", reader);
            const planStr = explain.rows.map(r => r[0]).join('\n');
            expect(planStr).toMatch(/IndexScan \[si_accounts USE INDEX idx_si_tier/);

            await runSql('BEGIN;', reader);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', reader);

            // First query pins reader's snapshot
            const seqBefore = await runSql('SELECT id, bal, tier FROM si_accounts ORDER BY id ASC;', reader);
            expect(seqBefore.rows).toEqual([
                [1, 100, 'gold'],
                [2, 200, 'silver'],
                [3, 300, 'gold']
            ]);

            const idxBefore = await runSql("SELECT id, bal FROM si_accounts WHERE tier = 'gold' ORDER BY id ASC;", reader);
            expect(idxBefore.rows).toEqual([
                [1, 100],
                [3, 300]
            ]);

            // Concurrent writer performs committed INSERT, UPDATE (moving tier), and DELETE
            await runSql("INSERT INTO si_accounts VALUES (4, 'Dave', 400, 'gold');", writer);
            await runSql("UPDATE si_accounts SET bal = 999, tier = 'platinum' WHERE id = 1;", writer);
            await runSql('DELETE FROM si_accounts WHERE id = 3;', writer);
            await runSql("INSERT INTO si_logs VALUES (2, 4, 'new_log');", writer);

            // Reader MUST still see its exact original snapshot across SeqScan, IndexScan, subqueries, and JOINs
            const seqAfter = await runSql('SELECT id, bal, tier FROM si_accounts ORDER BY id ASC;', reader);
            expect(seqAfter.rows).toEqual(seqBefore.rows);

            const idxGoldAfter = await runSql("SELECT id, bal FROM si_accounts WHERE tier = 'gold' ORDER BY id ASC;", reader);
            expect(idxGoldAfter.rows).toEqual([
                [1, 100],
                [3, 300]
            ]);

            const idxPlatinumAfter = await runSql("SELECT id, bal FROM si_accounts WHERE tier = 'platinum';", reader);
            expect(idxPlatinumAfter.rows).toEqual([]);

            const subqAfter = await runSql(
                'SELECT id FROM si_accounts WHERE id IN (SELECT account_id FROM si_logs) ORDER BY id ASC;',
                reader
            );
            expect(subqAfter.rows).toEqual([[1]]);

            const joinAfter = await runSql(
                'SELECT si_accounts.id, si_logs.note FROM si_accounts INNER JOIN si_logs ON si_accounts.id = si_logs.account_id ORDER BY si_accounts.id ASC;',
                reader
            );
            expect(joinAfter.rows).toEqual([[1, 'init']]);

            await runSql('COMMIT;', reader);

            // After COMMIT, a fresh statement sees all committed mutations
            const freshSeq = await runSql('SELECT id, bal, tier FROM si_accounts ORDER BY id ASC;', reader);
            expect(freshSeq.rows).toEqual([
                [1, 999, 'platinum'],
                [2, 200, 'silver'],
                [4, 400, 'gold']
            ]);
            const freshIdx = await runSql("SELECT id, bal FROM si_accounts WHERE tier = 'gold' ORDER BY id ASC;", reader);
            expect(freshIdx.rows).toEqual([[4, 400]]);
        });

        test('SERIALIZABLE enforces snapshot isolation across SeqScan and IndexScan', async () => {
            const s1 = { transaction: null };
            const s2 = { transaction: null };

            await runSql('BEGIN;', s1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', s1);
            const first = await runSql("SELECT id, bal FROM si_accounts WHERE tier = 'gold' ORDER BY id ASC;", s1);
            expect(first.rows).toEqual([[1, 100], [3, 300]]);

            await runSql("UPDATE si_accounts SET bal = 500 WHERE id = 1;", s2);
            await runSql("INSERT INTO si_accounts VALUES (5, 'Erin', 50, 'gold');", s2);

            const second = await runSql("SELECT id, bal FROM si_accounts WHERE tier = 'gold' ORDER BY id ASC;", s1);
            expect(second.rows).toEqual([[1, 100], [3, 300]]);

            await runSql('COMMIT;', s1);
        });

        test('READ COMMITTED observes newly committed writes on next statement and never sees dirty uncommitted writes', async () => {
            const reader = { transaction: null };
            const writer = { transaction: null };

            await runSql('BEGIN;', reader);
            await runSql('BEGIN;', writer);

            // Writer buffers uncommitted changes
            await runSql('UPDATE si_accounts SET bal = 777 WHERE id = 1;', writer);
            await runSql("INSERT INTO si_accounts VALUES (9, 'Ghost', 900, 'gold');", writer);

            // Reader must NOT see uncommitted dirty writes
            const beforeCommit = await runSql('SELECT id, bal FROM si_accounts ORDER BY id ASC;', reader);
            expect(beforeCommit.rows).toEqual([[1, 100], [2, 200], [3, 300]]);
            const idxBeforeCommit = await runSql("SELECT id FROM si_accounts WHERE tier = 'gold' ORDER BY id ASC;", reader);
            expect(idxBeforeCommit.rows).toEqual([[1], [3]]);

            // Writer commits -> READ COMMITTED reader immediately sees committed changes on next statement
            await runSql('COMMIT;', writer);

            const afterCommit = await runSql('SELECT id, bal FROM si_accounts ORDER BY id ASC;', reader);
            expect(afterCommit.rows).toEqual([[1, 777], [2, 200], [3, 300], [9, 900]]);
            const idxAfterCommit = await runSql("SELECT id FROM si_accounts WHERE tier = 'gold' ORDER BY id ASC;", reader);
            expect(idxAfterCommit.rows).toEqual([[1], [3], [9]]);

            await runSql('COMMIT;', reader);
        });

        test('Lazy snapshot acquisition takes effect on first query after SET TRANSACTION ISOLATION LEVEL', async () => {
            const s1 = { transaction: null };
            const s2 = { transaction: null };

            await runSql('BEGIN;', s1);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s1);
            // Snapshot has NOT been acquired yet
            expect(s1.transaction.snapshot).toBeNull();

            // Commit happens AFTER s1's BEGIN/SET TRANSACTION, but BEFORE s1's first SELECT
            await runSql("INSERT INTO si_accounts VALUES (10, 'PreFirstQuery', 1000, 'gold');", s2);

            // First query acquires snapshot -> MUST see row 10
            const r1 = await runSql('SELECT id FROM si_accounts WHERE id = 10;', s1);
            expect(r1.rows).toEqual([[10]]);
            expect(s1.transaction.snapshot).not.toBeNull();

            // Changing isolation level AFTER first query must fail with 25001
            await expect(
                runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', { ...s1, trackFailedTransaction: true })
            ).rejects.toMatchObject({ sqlState: '25001' });

            // Re-run clean lazy test to verify subsequent commit is NOT visible
            const s3 = { transaction: null };
            await runSql('BEGIN;', s3);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s3);
            await runSql("INSERT INTO si_accounts VALUES (11, 'BeforePin', 1100, 'gold');", s2);

            expect((await runSql('SELECT id FROM si_accounts WHERE id = 11;', s3)).rows).toEqual([[11]]);

            // Commit AFTER s3 pinned its snapshot -> must NOT be visible to s3
            await runSql("INSERT INTO si_accounts VALUES (12, 'AfterPin', 1200, 'gold');", s2);
            expect((await runSql('SELECT id FROM si_accounts WHERE id = 12;', s3)).rows).toEqual([]);

            await runSql('COMMIT;', s3);
            expect((await runSql('SELECT id FROM si_accounts WHERE id = 12;', s3)).rows).toEqual([[12]]);
        });

        test('First-updater-wins conflict detection throws SQLSTATE 40001 on concurrent UPDATE/DELETE and 23505 on concurrent duplicate INSERT', async () => {
            const s1 = { transaction: null };
            const s2 = { transaction: null };

            // Concurrent UPDATE conflict under REPEATABLE READ (40001)
            await runSql('BEGIN;', s1);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s1);
            await runSql('SELECT bal FROM si_accounts WHERE id = 1;', s1);

            await runSql('BEGIN;', s2);
            await runSql('UPDATE si_accounts SET bal = 555 WHERE id = 1;', s2);
            await runSql('COMMIT;', s2);

            await expect(runSql('UPDATE si_accounts SET bal = bal + 10 WHERE id = 1;', s1)).rejects.toMatchObject({
                sqlState: '40001',
                message: expect.stringMatching(/concurrent update/i)
            });
            expect(s1.transaction).toBeNull();
            expect((await runSql('SELECT bal FROM si_accounts WHERE id = 1;', s2)).rows).toEqual([[555]]);

            // Concurrent DELETE vs UPDATE conflict under REPEATABLE READ (40001)
            await runSql('BEGIN;', s1);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s1);
            await runSql('SELECT bal FROM si_accounts WHERE id = 2;', s1);

            await runSql('UPDATE si_accounts SET bal = 222 WHERE id = 2;', s2);

            await expect(runSql('DELETE FROM si_accounts WHERE id = 2;', s1)).rejects.toMatchObject({ sqlState: '40001' });
            expect((await runSql('SELECT bal FROM si_accounts WHERE id = 2;', s2)).rows).toEqual([[222]]);

            // Concurrent duplicate PK INSERT (blocks on PK row lock, then 23505 after holder commits)
            await runSql('BEGIN;', s1);
            await runSql("INSERT INTO si_accounts VALUES (50, 'S1User', 50, 'gold');", s1);

            const s2DupInsert = runSql("INSERT INTO si_accounts VALUES (50, 'S2User', 60, 'gold');", s2);
            await runSql('COMMIT;', s1);
            await expect(s2DupInsert).rejects.toMatchObject({ sqlState: '23505' });

            // Concurrent duplicate UNIQUE index INSERT (23505 at COMMIT)
            await runSql('BEGIN;', s1);
            await runSql("INSERT INTO si_accounts VALUES (60, 'UniqueRace', 10, 'gold');", s1);

            await runSql("INSERT INTO si_accounts VALUES (61, 'UniqueRace', 20, 'gold');", s2);

            await expect(runSql('COMMIT;', s1)).rejects.toMatchObject({ sqlState: '23505' });
        });

        test('cleanupSession releases pinned snapshots and aborts uncommitted writes on disconnect', async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const txManager = db.txManager;
            const baselineSnapshots = txManager.getActiveSnapshotCount();

            const abandoned = { transaction: null };
            const writer = { transaction: null };

            await runSql('BEGIN;', abandoned);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', abandoned);
            await runSql('SELECT * FROM si_accounts;', abandoned);
            await runSql("INSERT INTO si_accounts VALUES (99, 'Abandoned', 1, 'gold');", abandoned);

            const pinnedReadTs = abandoned.transaction.snapshot.readTs;
            expect(txManager.getActiveSnapshotCount()).toBe(baselineSnapshots + 1);

            // Advance lastCommittedTs via another session while abandoned session pins safeGcTs
            await runSql('UPDATE si_accounts SET bal = 101 WHERE id = 1;', writer);
            expect(txManager.lastCommittedTs).toBeGreaterThan(pinnedReadTs);
            expect(txManager.getSafeGcTs()).toBe(pinnedReadTs);

            // Simulate sudden client disconnect
            cleanupSession(abandoned);

            expect(abandoned.transaction).toBeNull();
            expect(txManager.getActiveSnapshotCount()).toBe(baselineSnapshots);
            expect(txManager.getSafeGcTs()).toBe(txManager.lastCommittedTs);
            expect((await runSql('SELECT id FROM si_accounts WHERE id = 99;', writer)).rows).toEqual([]);
        });
    });

    describe('3. Compaction Version GC (Primary & Secondary Index LSMs)', () => {
        test('Active snapshot preserves superseded versions across flush + compact; releasing snapshot reclaims old versions and MVCC tombstones', async () => {
            const gcDir = path.join(tempDir, 'gc_primary');
            const txManager = new TransactionManager(gcDir);
            await txManager.open();

            const lsm = new LSMTree(gcDir, { getSafeGcTs: () => txManager.getSafeGcTs() });
            await lsm.open();

            try {
                const k1 = buildRowKey('items', encodePrimaryKey(1, 'INTEGER'), 'public');
                const k2 = buildRowKey('items', encodePrimaryKey(2, 'INTEGER'), 'public');

                // Commit 1: insert k1=v1 and k2=alive
                const ts1 = await txManager.allocateCommitTs();
                await lsm.batch([
                    { type: 'put', key: encodeVersionedKey(k1, ts1), value: toStorageRow([1, 'v1']) },
                    { type: 'put', key: encodeVersionedKey(k2, ts1), value: toStorageRow([2, 'alive']) }
                ]);
                txManager.publishCommitTs(ts1);
                await lsm.flush();

                // Pin snapshot S1 at ts1
                const snap1 = txManager.acquireSnapshot();
                expect(snap1.readTs).toBe(ts1);

                // Commit 2: update k1=v2 and delete k2 (MVCC tombstone)
                const ts2 = await txManager.allocateCommitTs();
                await lsm.batch([
                    { type: 'put', key: encodeVersionedKey(k1, ts2), value: toStorageRow([1, 'v2']) },
                    { type: 'put', key: encodeVersionedKey(k2, ts2), value: MVCC_TOMBSTONE }
                ]);
                txManager.publishCommitTs(ts2);
                await lsm.flush();

                // Commit 3: update k1=v3
                const ts3 = await txManager.allocateCommitTs();
                await lsm.batch([
                    { type: 'put', key: encodeVersionedKey(k1, ts3), value: toStorageRow([1, 'v3']) }
                ]);
                txManager.publishCommitTs(ts3);
                await lsm.flush();

                // Compact WHILE snap1 is active (safeGcTs === ts1)
                await lsm.compact();
                expect(lsm.sstables.length).toBe(1);

                // snap1 MUST still see k1=v1 and k2=alive!
                expect(await lsm.getVersioned(k1, snap1.readTs)).toEqual([1, 'v1']);
                expect(await lsm.getVersioned(k2, snap1.readTs)).toEqual([2, 'alive']);
                expect(await lsm.getVersioned(k1, ts3)).toEqual([1, 'v3']);
                expect(await lsm.getVersioned(k2, ts3)).toBeNull();

                const rawWhilePinned = await collectAsync(lsm.scanRaw(null, null));
                // All 3 versions of k1 + both alive & tombstone versions of k2 must be preserved while snap1 is active
                expect(rawWhilePinned.length).toBe(5);

                // Release snap1 -> safeGcTs advances to ts3
                txManager.releaseSnapshot(snap1);
                expect(txManager.getSafeGcTs()).toBe(ts3);

                // Next compact() must reclaim superseded versions (k1@ts1, k1@ts2) AND k2's old version + MVCC tombstone
                await lsm.compact();
                expect(lsm.sstables.length).toBe(1);

                const rawAfterGc = await collectAsync(lsm.scanRaw(null, null));
                expect(rawAfterGc.length).toBe(1);
                expect(decodeVersionedKey(rawAfterGc[0].key)).toEqual({
                    logicalKey: k1,
                    txId: ts3,
                    isVersioned: true
                });
                expect(rawAfterGc[0].value).toEqual([1, 'v3']);
            } finally {
                await lsm.close();
                txManager.close();
            }
        });

        test('SecondaryIndex compaction GC preserves index versions for active snapshots and reclaims deleted index tombstones after release', async () => {
            const idxBaseDir = path.join(tempDir, 'gc_index');
            const txManager = new TransactionManager(idxBaseDir);
            await txManager.open();

            const table = {
                name: 'users',
                schema: 'public',
                columns: [
                    { name: 'id', dataType: 'INTEGER', primaryKey: true },
                    { name: 'email', dataType: 'TEXT' }
                ]
            };
            const indexDef = {
                name: 'idx_gc_email',
                tableName: 'users',
                schema: 'public',
                columns: ['email'],
                includeColumns: [],
                unique: false
            };

            const secIdx = new SecondaryIndex(idxBaseDir, indexDef, {
                getSafeGcTs: () => txManager.getSafeGcTs()
            });
            await secIdx.open();

            try {
                const pk1 = encodePrimaryKey(1, 'INTEGER');

                const ts1 = await txManager.allocateCommitTs();
                await secIdx.lsm.batch([secIdx.buildInsertEntry([1, 'old@example.com'], pk1, table, ts1)]);
                txManager.publishCommitTs(ts1);
                await secIdx.flush();

                const snap1 = txManager.acquireSnapshot();

                const ts2 = await txManager.allocateCommitTs();
                await secIdx.lsm.batch(
                    secIdx.buildUpdateEntries([1, 'old@example.com'], [1, 'new@example.com'], pk1, pk1, table, ts2)
                );
                txManager.publishCommitTs(ts2);
                await secIdx.flush();

                await secIdx.lsm.compact();

                // Active snapshot still finds old@example.com via secondary index
                const oldAtSnap1 = await collectAsync(
                    secIdx.scanVersioned(['old@example.com'], ['old@example.com'], [table.columns[1]], { readTs: snap1.readTs })
                );
                expect(oldAtSnap1.length).toBe(1);

                // Latest snapshot finds new@example.com and NOT old@example.com
                const oldAtLatest = await collectAsync(
                    secIdx.scanVersioned(['old@example.com'], ['old@example.com'], [table.columns[1]], { readTs: ts2 })
                );
                expect(oldAtLatest.length).toBe(0);
                const newAtLatest = await collectAsync(
                    secIdx.scanVersioned(['new@example.com'], ['new@example.com'], [table.columns[1]], { readTs: ts2 })
                );
                expect(newAtLatest.length).toBe(1);

                // Release snap1 and compact -> old@example.com entry and tombstone are reclaimed completely
                txManager.releaseSnapshot(snap1);
                await secIdx.lsm.compact();

                const rawIdxEntries = await collectAsync(secIdx.lsm.scanRaw(null, null));
                expect(rawIdxEntries.length).toBe(1);
                expect(decodeVersionedKey(rawIdxEntries[0].key).txId).toBe(ts2);
            } finally {
                await secIdx.close();
                txManager.close();
            }
        });
    });

    describe('4. Restart commitTs Monotonicity & Crash Recovery', () => {
        test('DatabaseManager preserves monotonic commitTs across closeAll and reopen via TX_EPOCH', async () => {
            const clusterDir = path.join(tempDir, 'restart_monotonic');
            const mgr1 = new DatabaseManager(clusterDir);
            await mgr1.open();

            const db1 = mgr1.getDatabase(DEFAULT_DATABASE);
            await db1.catalog.createTable('public', 'kv', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'val', dataType: 'TEXT' }
            ]);

            const key1 = buildRowKey('kv', encodePrimaryKey(1, 'INTEGER'), 'public');
            const ts1 = await db1.txManager.allocateCommitTs();
            await db1.unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: encodeVersionedKey(key1, ts1), value: toStorageRow([1, 'v1']) }]]
            ]));
            db1.txManager.publishCommitTs(ts1);

            const ts2 = await db1.txManager.allocateCommitTs();
            await db1.unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: encodeVersionedKey(key1, ts2), value: toStorageRow([1, 'v2']) }]]
            ]));
            db1.txManager.publishCommitTs(ts2);

            expect(ts2).toBeGreaterThan(ts1);
            expect(fs.existsSync(path.join(clusterDir, TX_EPOCH_FILENAME))).toBe(true);

            await mgr1.closeAll();

            // Reopen DatabaseManager on same directory
            const mgr2 = new DatabaseManager(clusterDir);
            await mgr2.open();
            try {
                const db2 = mgr2.getDatabase(DEFAULT_DATABASE);
                expect(db2.txManager.lastCommittedTs).toBeGreaterThanOrEqual(ts2);

                const ts3 = await db2.txManager.allocateCommitTs();
                expect(ts3).toBeGreaterThan(ts2);

                await db2.unifiedWal.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: encodeVersionedKey(key1, ts3), value: toStorageRow([1, 'v3']) }]]
                ]));
                db2.txManager.publishCommitTs(ts3);

                expect(await db2.lsm.getVersioned(key1, ts2)).toEqual([1, 'v2']);
                expect(await db2.lsm.getVersioned(key1, ts3)).toEqual([1, 'v3']);
            } finally {
                await mgr2.closeAll();
            }
        });

        test('Recovery advances lastCommittedTs from replayed WAL and SSTables even when TX_EPOCH is absent', async () => {
            const clusterDir = path.join(tempDir, 'restart_no_epoch');
            const mgr1 = new DatabaseManager(clusterDir);
            await mgr1.open();

            const db1 = mgr1.getDatabase(DEFAULT_DATABASE);
            const key1 = buildRowKey('items', encodePrimaryKey(1, 'INTEGER'), 'public');
            const key2 = buildRowKey('items', encodePrimaryKey(2, 'INTEGER'), 'public');

            // Flush ts=50 to SSTable
            db1.txManager.observeReplayedTs(49);
            const ts50 = await db1.txManager.allocateCommitTs();
            expect(ts50).toBe(50);
            await db1.unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: encodeVersionedKey(key1, ts50), value: [1, 'flushed'] }]]
            ]));
            db1.txManager.publishCommitTs(ts50);
            await db1.lsm.checkpoint();

            // Leave ts=75 unflushed in unified.log and simulate crash without graceful close
            db1.txManager.observeReplayedTs(74);
            const ts75 = await db1.txManager.allocateCommitTs();
            expect(ts75).toBe(75);
            await db1.unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: encodeVersionedKey(key2, ts75), value: [2, 'wal_only'] }]]
            ]));
            db1.txManager.publishCommitTs(ts75);

            // Close underlying handles without flushing unified.log, then delete TX_EPOCH
            await db1.unifiedWal.wal.close();
            await db1.indexManager.close();
            await db1.lsm.close();
            await db1.catalog.close();
            db1.txManager.close();
            await mgr1._manifestHandle.close();
            mgr1._manifestHandle = null;
            await mgr1._dirLock.release();

            fs.unlinkSync(path.join(clusterDir, TX_EPOCH_FILENAME));

            // Reopen: recovery must scan replayed WAL (ts=75) and SSTables (ts=50) and persist TX_EPOCH
            const mgr2 = new DatabaseManager(clusterDir);
            await mgr2.open();
            try {
                const db2 = mgr2.getDatabase(DEFAULT_DATABASE);
                expect(db2.txManager.lastCommittedTs).toBeGreaterThanOrEqual(75);
                expect(fs.existsSync(path.join(clusterDir, TX_EPOCH_FILENAME))).toBe(true);

                const nextTs = await db2.txManager.allocateCommitTs();
                expect(nextTs).toBeGreaterThan(75);

                expect(await db2.lsm.getVersioned(key1, db2.txManager.lastCommittedTs)).toEqual([1, 'flushed']);
                expect(await db2.lsm.getVersioned(key2, db2.txManager.lastCommittedTs)).toEqual([2, 'wal_only']);
            } finally {
                await mgr2.closeAll();
            }
        });
    });
});
