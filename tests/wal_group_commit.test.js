import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import { Wal } from '../storage/lsm/Wal.js';
import { TransactionManager } from '../execution-engine/TransactionManager.js';
import { DEFAULT_WAL_GROUP_COMMIT_DELAY_MS, DEFAULT_WAL_GROUP_COMMIT_MAX_BATCH, parseWalGroupCommitConfig } from '../utils/config.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';

describe('WAL Leader/Follower Group Commit (#228)', () => {
    test('parseWalGroupCommitConfig validates delay and batch size settings', () => {
        expect(parseWalGroupCommitConfig({})).toEqual({
            delayMs: DEFAULT_WAL_GROUP_COMMIT_DELAY_MS,
            maxBatchSize: DEFAULT_WAL_GROUP_COMMIT_MAX_BATCH
        });
        expect(parseWalGroupCommitConfig({
            WAL_GROUP_COMMIT_DELAY_MS: '5',
            WAL_GROUP_COMMIT_MAX_BATCH: '128'
        })).toEqual({
            delayMs: 5,
            maxBatchSize: 128
        });

        expect(() => parseWalGroupCommitConfig({ WAL_GROUP_COMMIT_MAX_BATCH: '0' })).toThrow(/WAL_GROUP_COMMIT_MAX_BATCH/);
        expect(() => parseWalGroupCommitConfig({ WAL_GROUP_COMMIT_DELAY_MS: '-1' })).toThrow(/WAL_GROUP_COMMIT_DELAY_MS/);
        expect(() => parseWalGroupCommitConfig({ WAL_GROUP_COMMIT_DELAY_MS: '1001' })).toThrow(/WAL_GROUP_COMMIT_DELAY_MS/);
        expect(() => parseWalGroupCommitConfig({ WAL_GROUP_COMMIT_MAX_BATCH: '5000' })).toThrow(/WAL_GROUP_COMMIT_MAX_BATCH/);
    });

    test('Direct Wal group commit batches concurrent fsync calls, replays cleanly, and flushes on truncate/close', async () => {
        const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-wal-gc-direct-'));
        try {
            const wal = new Wal(tmpDir, 'memtable.log', { groupCommitDelayMs: 5, groupCommitMaxBatchSize: 64 });
            await wal.open();

            // Fire 20 concurrent appendBatch requests
            await Promise.all(
                Array.from({ length: 20 }, (_, i) =>
                    wal.appendBatch([{ type: 'put', key: `row:public.t:${i}`, value: [i, `v_${i}`] }])
                )
            );

            const stats = wal.getStats();
            expect(stats.totalWrites).toBe(20);
            expect(stats.syncCount).toBeLessThan(10);
            expect(stats.batchedSyncCount).toBeGreaterThanOrEqual(1);

            await wal.close();

            // Reopen and verify all 20 batches replay intact
            const replayWal = new Wal(tmpDir, 'memtable.log');
            const replayed = [];
            await replayWal.replay((entry) => {
                replayed.push(entry);
            });
            expect(replayed).toHaveLength(20);
            expect(replayed.map((e) => e.key)).toEqual(
                Array.from({ length: 20 }, (_, i) => `row:public.t:${i}`)
            );

            // Verify flushPending + truncate leaves WAL empty without errors
            await replayWal.open();
            const pendingWrite = replayWal.appendBatch([{ type: 'put', key: 'row:public.t:99', value: [99] }]);
            await Promise.all([pendingWrite, replayWal.truncate()]);
            const afterTruncate = [];
            await replayWal.replay((e) => afterTruncate.push(e));
            expect(afterTruncate).toHaveLength(0);
            await replayWal.close();
        } finally {
            await fs.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
        }
    });

    test('TransactionManager ordered commit watermark prevents visibility holes across out-of-order durability', async () => {
        const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-txm-watermark-'));
        try {
            const txManager = new TransactionManager(tmpDir);
            await txManager.open();

            const ts1 = await txManager.allocateCommitTs();
            const ts2 = await txManager.allocateCommitTs();
            const ts3 = await txManager.allocateCommitTs();
            txManager.registerPendingCommit(ts1);
            txManager.registerPendingCommit(ts2);
            txManager.registerPendingCommit(ts3);

            // Follower ts2 & ts3 finish before leader ts1: lastCommittedTs must NOT advance yet
            txManager.publishCommitTs(ts2);
            txManager.publishCommitTs(ts3);
            expect(txManager.lastCommittedTs).toBe(0);

            // Once ts1 finishes, watermark jumps contiguously through ts3
            txManager.publishCommitTs(ts1);
            expect(txManager.lastCommittedTs).toBe(ts3);

            // Verify abortPendingCommit unblocks followers cleanly
            const ts4 = await txManager.allocateCommitTs();
            const ts5 = await txManager.allocateCommitTs();
            txManager.registerPendingCommit(ts4);
            txManager.registerPendingCommit(ts5);
            txManager.publishCommitTs(ts5);
            expect(txManager.lastCommittedTs).toBe(ts3);
            txManager.abortPendingCommit(ts4);
            expect(txManager.lastCommittedTs).toBe(ts5);

            txManager.close();
        } finally {
            await fs.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
        }
    });

    test('End-to-end concurrent SQL commits coalesce WAL fsyncs, detect conflicts, and recover across restart', async () => {
        const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-wal-gc-e2e-'));
        const prevDataDir = process.env.DATA_DIR;
        process.env.DATA_DIR = tmpDir;

        try {
            const engineMod = await import('../execution-engine/index.js');
            const executeSql = engineMod.default;
            const shutdown = engineMod.shutdown;
            const dbManager = engineMod.getDatabaseManager();

            const runSql = async (sql, session) => {
                const raw = await executeSql(parseSql(sql), session);
                return typeof raw === 'string' && raw.endsWith('\0') ? JSON.parse(raw.slice(0, -1)) : raw;
            };

            const setupSession = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
            await runSql('CREATE TABLE gc_items (id INT PRIMARY KEY, val VARCHAR)', setupSession);

            const db = dbManager.getDatabase('relational');
            const statsBefore = db.unifiedWal.wal.getStats();

            // 20 concurrent autocommit INSERTs
            await Promise.all(
                Array.from({ length: 20 }, (_, i) => {
                    const s = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
                    return runSql(`INSERT INTO gc_items VALUES (${i + 1}, 'auto_${i + 1}')`, s);
                })
            );

            // 10 concurrent explicit BEGIN ... INSERT ... COMMIT transactions
            await Promise.all(
                Array.from({ length: 10 }, async (_, i) => {
                    const id = 100 + i + 1;
                    const s = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
                    await runSql('BEGIN', s);
                    await runSql(`INSERT INTO gc_items VALUES (${id}, 'tx_${id}')`, s);
                    await runSql('COMMIT', s);
                })
            );

            const statsAfter = db.unifiedWal.wal.getStats();
            const deltaSyncs = statsAfter.syncCount - statsBefore.syncCount;
            const deltaWrites = statsAfter.totalWrites - statsBefore.totalWrites;
            expect(deltaWrites).toBe(30);
            expect(deltaSyncs).toBeLessThan(30);
            expect(statsAfter.batchedSyncCount - statsBefore.batchedSyncCount).toBeGreaterThanOrEqual(1);

            // Concurrent conflicting PK insert must still fail cleanly with 23505
            const conflictOutcomes = await Promise.allSettled([
                runSql("INSERT INTO gc_items VALUES (500, 'winner')", { transaction: null, searchPath: ['public'], currentDatabase: 'relational' }),
                runSql("INSERT INTO gc_items VALUES (500, 'loser')", { transaction: null, searchPath: ['public'], currentDatabase: 'relational' })
            ]);
            const fulfilled = conflictOutcomes.filter((r) => r.status === 'fulfilled');
            const rejected = conflictOutcomes.filter((r) => r.status === 'rejected');
            expect(fulfilled).toHaveLength(1);
            expect(rejected).toHaveLength(1);
            expect(rejected[0].reason.sqlState || rejected[0].reason.message).toMatch(/23505|Duplicate key/);

            // Verify all 31 rows are durable by copying data dir before shutdown (simulating uncheckpointed crash)
            await db.unifiedWal.wal.flushPending();
            const crashCopyDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-wal-gc-crash-'));
            try {
                await fs.cp(tmpDir, crashCopyDir, { recursive: true });
                // Remove live postmaster.pid lockfile in the copied directory before recovery open
                await fs.rm(path.join(crashCopyDir, 'postmaster.pid'), { force: true });

                const recoveredManager = new DatabaseManager(crashCopyDir);
                await recoveredManager.open();
                try {
                    const recDb = recoveredManager.getDatabase('relational');
                    const snap = recDb.txManager.acquireSnapshot();
                    const recoveredRows = [];
                    for await (const entry of recDb.lsm.scanVersioned('row:public.gc_items:', 'row:public.gc_items;', snap.readTs)) {
                        recoveredRows.push(entry);
                    }
                    recDb.txManager.releaseSnapshot(snap);
                    expect(recoveredRows).toHaveLength(31);
                } finally {
                    await recoveredManager.closeAll();
                }
            } finally {
                await fs.rm(crashCopyDir, { recursive: true, force: true }).catch(() => {});
            }

            await shutdown();
        } finally {
            if (prevDataDir !== undefined) process.env.DATA_DIR = prevDataDir;
            else delete process.env.DATA_DIR;
            await fs.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
        }
    });
});
