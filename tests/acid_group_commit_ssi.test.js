import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { buildRowKey } from '../storage/lsm/keyUtils.js';
import { encodePrimaryKey } from '../execution-engine/ValueUtils.js';

let executeSql = null;
let runWithDatabaseManager = null;
let shutdownEngine = null;

/**
 * Create a fresh session object bound to the default database.
 * @returns {Object}
 */
function newSession() {
    return {
        transaction: null,
        searchPath: ['public'],
        currentDatabase: DEFAULT_DATABASE,
        trackFailedTransaction: true
    };
}

/**
 * Execute a SQL statement in-process against an isolated `DatabaseManager`.
 * @param {DatabaseManager} dbMgr
 * @param {string} sql
 * @param {Object} [session]
 * @returns {Promise<Object>}
 */
async function runSqlOn(dbMgr, sql, session = newSession()) {
    const raw = await runWithDatabaseManager(dbMgr, () => executeSql(parseSql(sql), session));
    const trimmed = typeof raw === 'string' && raw.endsWith('\0') ? raw.slice(0, -1) : raw;
    return typeof trimmed === 'string' ? JSON.parse(trimmed) : trimmed;
}

/**
 * Create a deferred promise with externally invokable `resolve` and `reject`.
 * @returns {{ promise: Promise<void>, resolve: Function, reject: Function }}
 */
function createDeferred() {
    let resolve;
    let reject;
    const promise = new Promise((res, rej) => {
        resolve = res;
        reject = rej;
    });
    return { promise, resolve, reject };
}

describe('Issue #265: Group-Commit Phantom Commits & SSI Read-Only Pruning Anomaly', () => {
    let engineTempDir;
    let prevDataDir;

    beforeAll(async () => {
        prevDataDir = process.env.DATA_DIR;
        engineTempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-265-engine-'));
        process.env.DATA_DIR = engineTempDir;
        const execMod = await import('../execution-engine/index.js');
        executeSql = execMod.default;
        runWithDatabaseManager = execMod.runWithDatabaseManager;
        shutdownEngine = execMod.shutdown;
    });

    afterAll(async () => {
        if (shutdownEngine) {
            await shutdownEngine().catch(() => {});
        }
        if (prevDataDir === undefined) {
            delete process.env.DATA_DIR;
        } else {
            process.env.DATA_DIR = prevDataDir;
        }
        if (engineTempDir) {
            await fs.rm(engineTempDir, { recursive: true, force: true }).catch(() => {});
        }
    });

    describe('1. Group-Commit Durability Failure Never Produces Phantom Commits', () => {
        test('WAL fsync failure in autocommit INSERT/UPDATE/DELETE and explicit COMMIT never becomes visible when lastCommittedTs advances', async () => {
            const dbDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-265-wal-fail-'));
            const mgr = new DatabaseManager(dbDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                walGroupCommit: { delayMs: 2, maxBatchSize: 64 }
            });
            await mgr.open();

            try {
                await runSqlOn(mgr, 'CREATE TABLE items (id INT PRIMARY KEY, tag TEXT)');
                await runSqlOn(mgr, 'CREATE INDEX idx_items_tag ON items (tag)');
                await runSqlOn(mgr, "INSERT INTO items VALUES (10, 'seed')");

                const db = mgr.getDatabase(DEFAULT_DATABASE);
                const walFd = db.unifiedWal.wal.fd;
                const origSync = walFd.sync.bind(walFd);

                // 1a. Autocommit INSERT fails on WAL fsync
                let failNextSync = true;
                walFd.sync = async () => {
                    if (failNextSync) {
                        failNextSync = false;
                        throw new Error('EIO: simulated WAL fsync failure on INSERT');
                    }
                    return origSync();
                };

                await expect(
                    runSqlOn(mgr, "INSERT INTO items VALUES (1, 'phantom_ins')")
                ).rejects.toThrow(/simulated WAL fsync failure on INSERT/);

                // Advance lastCommittedTs past failed commitTs with a healthy write
                await runSqlOn(mgr, "INSERT INTO items VALUES (2, 'durable_ins')");

                expect((await runSqlOn(mgr, 'SELECT id, tag FROM items ORDER BY id')).rows).toEqual([
                    [2, 'durable_ins'],
                    [10, 'seed']
                ]);
                expect((await runSqlOn(mgr, "SELECT id FROM items WHERE tag = 'phantom_ins'")).rows).toEqual([]);

                // Reusing PK 1 must succeed cleanly rather than hitting a phantom 23505
                await runSqlOn(mgr, "INSERT INTO items VALUES (1, 'real_1')");
                expect((await runSqlOn(mgr, 'SELECT id, tag FROM items WHERE id = 1')).rows).toEqual([[1, 'real_1']]);

                // 1b. Autocommit UPDATE fails on WAL fsync
                failNextSync = true;
                await expect(
                    runSqlOn(mgr, "UPDATE items SET tag = 'phantom_upd' WHERE id = 10")
                ).rejects.toThrow(/simulated WAL fsync failure/);
                await runSqlOn(mgr, "INSERT INTO items VALUES (3, 'advance_after_upd')");
                expect((await runSqlOn(mgr, 'SELECT tag FROM items WHERE id = 10')).rows).toEqual([['seed']]);
                expect((await runSqlOn(mgr, "SELECT id FROM items WHERE tag = 'phantom_upd'")).rows).toEqual([]);

                // 1c. Autocommit DELETE fails on WAL fsync
                failNextSync = true;
                await expect(
                    runSqlOn(mgr, 'DELETE FROM items WHERE id = 10')
                ).rejects.toThrow(/simulated WAL fsync failure/);
                await runSqlOn(mgr, "INSERT INTO items VALUES (4, 'advance_after_del')");
                expect((await runSqlOn(mgr, 'SELECT id, tag FROM items WHERE id = 10')).rows).toEqual([[10, 'seed']]);

                // 1d. Explicit BEGIN ... DML ... COMMIT fails on WAL fsync
                const txSess = newSession();
                await runSqlOn(mgr, 'BEGIN', txSess);
                await runSqlOn(mgr, "INSERT INTO items VALUES (20, 'phantom_tx')", txSess);
                await runSqlOn(mgr, "UPDATE items SET tag = 'phantom_tx_upd' WHERE id = 10", txSess);
                failNextSync = true;
                await expect(runSqlOn(mgr, 'COMMIT', txSess)).rejects.toThrow(/simulated WAL fsync failure/);

                await runSqlOn(mgr, "INSERT INTO items VALUES (5, 'advance_after_tx')");
                expect((await runSqlOn(mgr, 'SELECT id, tag FROM items ORDER BY id')).rows).toEqual([
                    [1, 'real_1'],
                    [2, 'durable_ins'],
                    [3, 'advance_after_upd'],
                    [4, 'advance_after_del'],
                    [5, 'advance_after_tx'],
                    [10, 'seed']
                ]);
            } finally {
                await mgr.closeAll();
                await fs.rm(dbDir, { recursive: true, force: true }).catch(() => {});
            }
        });

        test('In-flight commit stays invisible to readTs=Infinity and stays invisible after memtable flush + compaction when durability fails', async () => {
            const dbDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-265-flush-fail-'));
            const mgr = new DatabaseManager(dbDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0
            });
            await mgr.open();

            try {
                await runSqlOn(mgr, 'CREATE TABLE flush_items (id INT PRIMARY KEY, val TEXT)');
                await runSqlOn(mgr, 'CREATE INDEX idx_flush_val ON flush_items (val)');
                const db = mgr.getDatabase(DEFAULT_DATABASE);

                const waitGate = createDeferred();
                db.unifiedWal.onStageBatch = () => ({ lsn: 1n, flushPromise: Promise.resolve() });
                db.unifiedWal.onWaitSync = () => waitGate.promise;

                // Start INSERT that blocks on onWaitSync after staging into activeMemtable
                const insertPromise = runSqlOn(mgr, "INSERT INTO flush_items VALUES (50, 'flushed_phantom')");

                // Wait until staged entry is in activeMemtable and pending in txManager
                for (let i = 0; i < 50 && db.txManager.pendingIncompleteTs.size === 0; i++) {
                    await new Promise((r) => setTimeout(r, 5));
                }
                expect(db.txManager.pendingIncompleteTs.size).toBe(1);

                // Even internal readTs=Infinity lookups must NOT see an in-flight uncommitted version
                const row50Key = buildRowKey('flush_items', encodePrimaryKey([50]), 'public');
                expect(await db.lsm.getVersionedWithMeta(row50Key, Infinity)).toBeNull();

                // Force a memtable flush WHILE durabilityPromise is still pending so entry lands in L0 SSTable
                await db.lsm.flushLocal();
                for (const idx of db.indexManager.getAllIndexes()) {
                    await idx.lsm.flushLocal();
                }
                expect(db.lsm.sstables.length).toBeGreaterThanOrEqual(1);

                // Reject onWaitSync -> staged entry is already in SSTable (unreclaimed)
                waitGate.reject(new Error('Simulated sync replication timeout after flush'));
                await expect(insertPromise).rejects.toThrow(/Simulated sync replication timeout after flush/);

                // Clear failure hook and advance lastCommittedTs past the failed commitTs
                db.unifiedWal.onStageBatch = null;
                db.unifiedWal.onWaitSync = null;
                await runSqlOn(mgr, "INSERT INTO flush_items VALUES (51, 'real_51')");

                expect((await runSqlOn(mgr, 'SELECT id, val FROM flush_items ORDER BY id')).rows).toEqual([
                    [51, 'real_51']
                ]);
                expect((await runSqlOn(mgr, "SELECT id FROM flush_items WHERE val = 'flushed_phantom'")).rows).toEqual([]);
                expect(await db.lsm.getVersionedWithMeta(row50Key, Infinity)).toBeNull();

                // Even after checkpoint and full major compaction, aborted entry stays invisible and is purged
                await db.unifiedWal.checkpointAll();
                await db.lsm.compact({ forceTombstoneGc: true });
                for (const idx of db.indexManager.getAllIndexes()) {
                    await idx.lsm.compact({ forceTombstoneGc: true });
                }

                expect((await runSqlOn(mgr, 'SELECT id, val FROM flush_items ORDER BY id')).rows).toEqual([
                    [51, 'real_51']
                ]);
                expect(await db.lsm.getVersionedWithMeta(row50Key, Infinity)).toBeNull();
            } finally {
                await mgr.closeAll();
                await fs.rm(dbDir, { recursive: true, force: true }).catch(() => {});
            }
        });

        test('Fsync-ed local WAL record whose sync-replication wait timed out remains invisible across crash recovery', async () => {
            const dbDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-265-crash-repl-'));
            const crashDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-265-crash-copy-'));
            const mgr = new DatabaseManager(dbDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                replication: {
                    role: 'primary',
                    synchronousCommit: 'on',
                    synchronousStandbyNames: [],
                    syncTimeoutMs: 40
                }
            });
            await mgr.open();

            try {
                await runSqlOn(mgr, 'CREATE TABLE repl_items (id INT PRIMARY KEY, val TEXT)');
                await runSqlOn(mgr, 'CREATE INDEX idx_repl_val ON repl_items (val)');
                await runSqlOn(mgr, "INSERT INTO repl_items VALUES (1, 'baseline')");

                // Enable synchronous standby requirement with no standby connected -> local WAL fsyncs,
                // then waitForSyncReplication times out with SQLSTATE 57P01.
                await runSqlOn(mgr, "SET synchronous_standby_names = '*'");
                await expect(
                    runSqlOn(mgr, "INSERT INTO repl_items VALUES (77, 'timed_out_phantom')")
                ).rejects.toMatchObject({ sqlState: '57P01' });

                const txSess = newSession();
                await runSqlOn(mgr, 'BEGIN', txSess);
                await runSqlOn(mgr, "UPDATE repl_items SET val = 'phantom_update' WHERE id = 1", txSess);
                await expect(runSqlOn(mgr, 'COMMIT', txSess)).rejects.toMatchObject({ sqlState: '57P01' });

                // Invisible immediately before crash
                expect((await runSqlOn(mgr, 'SELECT id, val FROM repl_items ORDER BY id')).rows).toEqual([
                    [1, 'baseline']
                ]);

                // Copy data directory BEFORE clean close to simulate uncheckpointed crash where unified.log
                // still holds the fsynced WAL records for the timed-out commits.
                const db = mgr.getDatabase(DEFAULT_DATABASE);
                await db.unifiedWal.wal.flushPending();
                await fs.cp(dbDir, crashDir, { recursive: true });
                await fs.rm(path.join(crashDir, 'postmaster.pid'), { force: true });

                const recMgr = new DatabaseManager(crashDir, {
                    walCheckpointBytes: 0,
                    walCheckpointIntervalMs: 0
                });
                await recMgr.open();
                try {
                    expect((await runSqlOn(recMgr, 'SELECT id, val FROM repl_items ORDER BY id')).rows).toEqual([
                        [1, 'baseline']
                    ]);
                    expect((await runSqlOn(recMgr, "SELECT id FROM repl_items WHERE val = 'timed_out_phantom'")).rows).toEqual([]);
                    expect((await runSqlOn(recMgr, "SELECT id FROM repl_items WHERE val = 'phantom_update'")).rows).toEqual([]);

                    // Post-crash writes advance commitTs and still never resurrect failed entries
                    await runSqlOn(recMgr, "INSERT INTO repl_items VALUES (78, 'post_crash_ok')");
                    expect((await runSqlOn(recMgr, 'SELECT id, val FROM repl_items ORDER BY id')).rows).toEqual([
                        [1, 'baseline'],
                        [78, 'post_crash_ok']
                    ]);

                    // Checkpoint truncates WAL and reclaims WAL-only aborted markers cleanly
                    const recDb = recMgr.getDatabase(DEFAULT_DATABASE);
                    await recDb.unifiedWal.checkpointAll();
                    expect((await runSqlOn(recMgr, 'SELECT id, val FROM repl_items ORDER BY id')).rows).toEqual([
                        [1, 'baseline'],
                        [78, 'post_crash_ok']
                    ]);
                } finally {
                    await recMgr.closeAll();
                }
            } finally {
                await mgr.closeAll();
                await fs.rm(dbDir, { recursive: true, force: true }).catch(() => {});
                await fs.rm(crashDir, { recursive: true, force: true }).catch(() => {});
            }
        });
    });

    describe('2. SSI Finalization & Read-Only Pruning Anomaly', () => {
        test('Failed deferred COMMIT never leaks into ssiManager.committedSxacts and concurrent COMMITTING prevents write-skew', async () => {
            const dbDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-265-ssi-leak-'));
            const mgr = new DatabaseManager(dbDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0
            });
            await mgr.open();

            try {
                await runSqlOn(mgr, 'CREATE TABLE ssi_leak (id INT PRIMARY KEY, bal INT)');
                await runSqlOn(mgr, 'INSERT INTO ssi_leak VALUES (1, 100), (2, 100)');
                const db = mgr.getDatabase(DEFAULT_DATABASE);

                // Keep a concurrent SERIALIZABLE transaction active so _pruneCommitted() cannot hide leaks
                const keeper = newSession();
                await runSqlOn(mgr, 'BEGIN', keeper);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', keeper);
                await runSqlOn(mgr, 'SELECT bal FROM ssi_leak WHERE id = 2', keeper);

                // T1 fails durability during COMMIT
                const t1 = newSession();
                await runSqlOn(mgr, 'BEGIN', t1);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', t1);
                await runSqlOn(mgr, 'SELECT bal FROM ssi_leak WHERE id = 1', t1);
                await runSqlOn(mgr, 'UPDATE ssi_leak SET bal = 50 WHERE id = 1', t1);
                const t1TxId = t1.transaction.txId;

                const walFd = db.unifiedWal.wal.fd;
                const origSync = walFd.sync.bind(walFd);
                let failOnce = true;
                walFd.sync = async () => {
                    if (failOnce) {
                        failOnce = false;
                        throw new Error('EIO: simulated WAL fsync failure on SSI COMMIT');
                    }
                    return origSync();
                };

                await expect(runSqlOn(mgr, 'COMMIT', t1)).rejects.toThrow(/simulated WAL fsync failure on SSI COMMIT/);
                walFd.sync = origSync;

                // Failed T1 must NOT remain in committedSxacts or activeSxacts
                expect(db.ssiManager.committedSxacts.has(t1TxId)).toBe(false);
                expect(db.ssiManager.activeSxacts.has(t1TxId)).toBe(false);
                expect(db.ssiManager.getCommittedCount()).toBe(0);
                expect(db.ssiManager.getActiveCount()).toBe(1);

                await runSqlOn(mgr, 'COMMIT', keeper);
                expect(db.ssiManager.getActiveCount()).toBe(0);
                expect(db.ssiManager.getCommittedCount()).toBe(0);

                // Concurrent SERIALIZABLE write-skew while T_a is in-flight (COMMITTING) awaiting durability:
                // T_b must still detect the conflict and abort with 40001 rather than both committing.
                const ta = newSession();
                const tb = newSession();
                await runSqlOn(mgr, 'BEGIN', ta);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', ta);
                await runSqlOn(mgr, 'BEGIN', tb);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', tb);

                await runSqlOn(mgr, 'SELECT SUM(bal) FROM ssi_leak', ta);
                await runSqlOn(mgr, 'SELECT SUM(bal) FROM ssi_leak', tb);
                await runSqlOn(mgr, 'UPDATE ssi_leak SET bal = 0 WHERE id = 1', ta);
                await runSqlOn(mgr, 'UPDATE ssi_leak SET bal = 0 WHERE id = 2', tb);

                const gate = createDeferred();
                db.unifiedWal.onStageBatch = () => ({ lsn: 1n, flushPromise: Promise.resolve() });
                db.unifiedWal.onWaitSync = () => gate.promise;

                const taCommit = runSqlOn(mgr, 'COMMIT', ta);
                for (let i = 0; i < 50 && db.txManager.pendingIncompleteTs.size === 0; i++) {
                    await new Promise((r) => setTimeout(r, 5));
                }

                // While T_a is COMMITTING (awaiting durability), T_b commits and MUST fail with 40001
                await expect(runSqlOn(mgr, 'COMMIT', tb)).rejects.toMatchObject({ sqlState: '40001' });

                gate.resolve();
                await taCommit;
                db.unifiedWal.onStageBatch = null;
                db.unifiedWal.onWaitSync = null;

                const sumRes = await runSqlOn(mgr, 'SELECT SUM(bal) FROM ssi_leak');
                expect(Number(sumRes.rows[0][0])).toBe(100);
                expect(db.ssiManager.getActiveCount()).toBe(0);
                expect(db.ssiManager.getCommittedCount()).toBe(0);
            } finally {
                await mgr.closeAll();
                await fs.rm(dbDir, { recursive: true, force: true }).catch(() => {});
            }
        });

        test('Detects read-only transaction anomaly after T1 is pruned by _pruneCommitted() (SQLSTATE 40001)', async () => {
            const dbDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-265-ssi-ro-'));
            const mgr = new DatabaseManager(dbDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0
            });
            await mgr.open();

            try {
                await runSqlOn(mgr, 'CREATE TABLE ssi_ro (id INT PRIMARY KEY, val INT)');
                // id=1 is X, id=2 is Y, id=3 is Z
                await runSqlOn(mgr, 'INSERT INTO ssi_ro VALUES (1, 0), (2, 0), (3, 0)');
                const db = mgr.getDatabase(DEFAULT_DATABASE);

                // Trace:
                // 1. T2 starts, reads Y (id=2 -> 0)
                const t2 = newSession();
                await runSqlOn(mgr, 'BEGIN', t2);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', t2);
                expect((await runSqlOn(mgr, 'SELECT val FROM ssi_ro WHERE id = 2', t2)).rows).toEqual([[0]]);

                // 2. T1 starts, writes Y (id=2 -> 1), commits
                const t1 = newSession();
                await runSqlOn(mgr, 'BEGIN', t1);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', t1);
                await runSqlOn(mgr, 'UPDATE ssi_ro SET val = 1 WHERE id = 2', t1);
                const t1TxId = t1.transaction.txId;
                await runSqlOn(mgr, 'COMMIT', t1);

                // 3. T_ro starts AFTER T1 committed, reads Y (sees T1's write: 1)
                const tRo = newSession();
                await runSqlOn(mgr, 'BEGIN', tRo);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', tRo);
                expect((await runSqlOn(mgr, 'SELECT val FROM ssi_ro WHERE id = 2', tRo)).rows).toEqual([[1]]);

                // 4. T2 writes X (id=1 -> 1), commits -> T1 is pruned by _pruneCommitted() because minActiveReadTs === T_ro.readTs >= T1.commitTs!
                await runSqlOn(mgr, 'UPDATE ssi_ro SET val = 1 WHERE id = 1', t2);
                const t2TxId = t2.transaction.txId;
                await runSqlOn(mgr, 'COMMIT', t2);

                expect(db.ssiManager.committedSxacts.has(t1TxId)).toBe(false);
                const t2Committed = db.ssiManager.committedSxacts.get(t2TxId);
                expect(t2Committed).toBeDefined();
                expect(t2Committed.hasCommittedOutConflict).toBe(true);

                // 5. T_ro reads X (sees pre-T2 value: 0) and commits -> MUST fail with 40001!
                expect((await runSqlOn(mgr, 'SELECT val FROM ssi_ro WHERE id = 1', tRo)).rows).toEqual([[0]]);
                await expect(runSqlOn(mgr, 'COMMIT', tRo)).rejects.toMatchObject({
                    sqlState: '40001',
                    message: expect.stringMatching(/could not serialize access/i)
                });

                expect(db.ssiManager.getActiveCount()).toBe(0);
                expect(db.ssiManager.getCommittedCount()).toBe(0);

                // Non-cyclic control: T_ro reads Z (id=3) instead of X -> commits cleanly with no false positive!
                const t2Ok = newSession();
                await runSqlOn(mgr, 'BEGIN', t2Ok);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', t2Ok);
                await runSqlOn(mgr, 'SELECT val FROM ssi_ro WHERE id = 2', t2Ok);

                const t1Ok = newSession();
                await runSqlOn(mgr, 'BEGIN', t1Ok);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', t1Ok);
                await runSqlOn(mgr, 'UPDATE ssi_ro SET val = 2 WHERE id = 2', t1Ok);
                await runSqlOn(mgr, 'COMMIT', t1Ok);

                const tRoOk = newSession();
                await runSqlOn(mgr, 'BEGIN', tRoOk);
                await runSqlOn(mgr, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', tRoOk);
                expect((await runSqlOn(mgr, 'SELECT val FROM ssi_ro WHERE id = 2', tRoOk)).rows).toEqual([[2]]);

                await runSqlOn(mgr, 'UPDATE ssi_ro SET val = 2 WHERE id = 1', t2Ok);
                await runSqlOn(mgr, 'COMMIT', t2Ok);

                expect((await runSqlOn(mgr, 'SELECT val FROM ssi_ro WHERE id = 3', tRoOk)).rows).toEqual([[0]]);
                await runSqlOn(mgr, 'COMMIT', tRoOk);

                expect(db.ssiManager.getActiveCount()).toBe(0);
                expect(db.ssiManager.getCommittedCount()).toBe(0);
            } finally {
                await mgr.closeAll();
                await fs.rm(dbDir, { recursive: true, force: true }).catch(() => {});
            }
        });
    });
});
