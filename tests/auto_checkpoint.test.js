import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { UNIFIED_WAL_FILENAME } from '../storage/lsm/UnifiedWal.js';
import { buildRowKey } from '../storage/lsm/keyUtils.js';
import { encodePrimaryKey, toStorageRow } from '../execution-engine/ValueUtils.js';
import { encodeVersionedKey } from '../storage/lsm/mvccUtils.js';
import {
    DEFAULT_WAL_CHECKPOINT_BYTES,
    DEFAULT_WAL_CHECKPOINT_INTERVAL_MS,
    parseWalCheckpointBytes,
    parseWalCheckpointIntervalMs
} from '../utils/config.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

describe('Automatic Background WAL Checkpointing (#217)', () => {
    let tempDirs = [];

    async function makeTempDir() {
        const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-auto-ckpt-'));
        tempDirs.push(dir);
        return dir;
    }

    afterEach(async () => {
        for (const dir of tempDirs) {
            await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
        }
        tempDirs = [];
    });

    test('parses WAL_CHECKPOINT_BYTES and WAL_CHECKPOINT_INTERVAL_MS with validation', () => {
        expect(parseWalCheckpointBytes(undefined)).toBe(DEFAULT_WAL_CHECKPOINT_BYTES);
        expect(parseWalCheckpointBytes('')).toBe(DEFAULT_WAL_CHECKPOINT_BYTES);
        expect(parseWalCheckpointBytes('0')).toBe(0);
        expect(parseWalCheckpointBytes('4096')).toBe(4096);
        expect(parseWalCheckpointBytes(8192)).toBe(8192);
        expect(() => parseWalCheckpointBytes('-1')).toThrow(/WAL_CHECKPOINT_BYTES/);
        expect(() => parseWalCheckpointBytes('16MB')).toThrow(/WAL_CHECKPOINT_BYTES/);
        expect(() => parseWalCheckpointBytes(1.5)).toThrow(/WAL_CHECKPOINT_BYTES/);

        expect(parseWalCheckpointIntervalMs(undefined)).toBe(DEFAULT_WAL_CHECKPOINT_INTERVAL_MS);
        expect(parseWalCheckpointIntervalMs('')).toBe(DEFAULT_WAL_CHECKPOINT_INTERVAL_MS);
        expect(parseWalCheckpointIntervalMs('0')).toBe(0);
        expect(parseWalCheckpointIntervalMs('5000')).toBe(5000);
        expect(parseWalCheckpointIntervalMs(1500)).toBe(1500);
        expect(() => parseWalCheckpointIntervalMs('-10')).toThrow(/WAL_CHECKPOINT_INTERVAL_MS/);
        expect(() => parseWalCheckpointIntervalMs('2147483648')).toThrow(/WAL_CHECKPOINT_INTERVAL_MS/);
        expect(() => parseWalCheckpointIntervalMs('abc')).toThrow(/WAL_CHECKPOINT_INTERVAL_MS/);
    });

    test('size-based auto-checkpoint truncates unified.log and persists SSTables across restart', async () => {
        const dir = await makeTempDir();
        const mgr1 = new DatabaseManager(dir, {
            walCheckpointBytes: 2048,
            walCheckpointIntervalMs: 0
        });
        await mgr1.open();

        const insertedKeys = [];
        try {
            const db = mgr1.getDatabase(DEFAULT_DATABASE);
            await db.catalog.createTable('public', 'items', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'payload', dataType: 'TEXT' }
            ]);

            const payload = 'x'.repeat(256);
            for (let i = 1; i <= 25; i++) {
                const ts = await db.txManager.allocateCommitTs();
                const key = buildRowKey('items', encodePrimaryKey(i, 'INTEGER'), 'public');
                insertedKeys.push({ i, key, ts });
                await db.unifiedWal.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: encodeVersionedKey(key, ts), value: toStorageRow([i, payload]) }]]
                ]));
                db.txManager.publishCommitTs(ts);
            }

            // Allow the setImmediate size-threshold trigger to start and finish checkpointing
            await new Promise((resolve) => setImmediate(resolve));
            await db.unifiedWal.waitForBackgroundCheckpoint();

            expect(db.unifiedWal.checkpointCount).toBeGreaterThanOrEqual(1);
            expect(db.unifiedWal.lastCheckpointAt).not.toBeNull();
            expect(db.unifiedWal.wal.sizeBytes).toBeLessThan(2048);

            const walStat = await fs.stat(path.join(dir, UNIFIED_WAL_FILENAME));
            expect(walStat.size).toBeLessThan(2048);

            const dirEntries = await fs.readdir(dir);
            expect(dirEntries.some((f) => f.endsWith('.sst'))).toBe(true);
        } finally {
            await mgr1.closeAll();
        }

        // Verify full durability across reopen
        const mgr2 = new DatabaseManager(dir, {
            walCheckpointBytes: 2048,
            walCheckpointIntervalMs: 0
        });
        await mgr2.open();
        try {
            const db2 = mgr2.getDatabase(DEFAULT_DATABASE);
            for (const { i, key } of insertedKeys) {
                const row = await db2.lsm.getVersioned(key, Infinity);
                expect(row).toEqual([i, 'x'.repeat(256)]);
            }
        } finally {
            await mgr2.closeAll();
        }
    });

    test('interval-based auto-checkpoint truncates WAL on active writes and skips idle cycles', async () => {
        const dir = await makeTempDir();
        const mgr = new DatabaseManager(dir, {
            walCheckpointBytes: 0,
            walCheckpointIntervalMs: 80
        });
        await mgr.open();

        try {
            const db = mgr.getDatabase(DEFAULT_DATABASE);
            const ts = await db.txManager.allocateCommitTs();
            const key = buildRowKey('events', encodePrimaryKey(1, 'INTEGER'), 'public');
            await db.unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: encodeVersionedKey(key, ts), value: toStorageRow([1, 'hello']) }]]
            ]));
            db.txManager.publishCommitTs(ts);

            expect(db.unifiedWal.wal.sizeBytes).toBeGreaterThan(0);

            // Wait for at least one interval tick + checkpoint completion
            const deadline = Date.now() + 3000;
            while (db.unifiedWal.checkpointCount < 1 && Date.now() < deadline) {
                await sleep(25);
            }
            await db.unifiedWal.waitForBackgroundCheckpoint();

            expect(db.unifiedWal.checkpointCount).toBeGreaterThanOrEqual(1);
            expect(db.unifiedWal.wal.sizeBytes).toBe(0);

            const countAfterFlush = db.unifiedWal.checkpointCount;
            // Remain idle across multiple intervals; zero-work cycles must not increment checkpointCount
            await sleep(260);
            expect(db.unifiedWal.checkpointCount).toBe(countAfterFlush);
        } finally {
            await mgr.closeAll();
        }
    });

    test('handles concurrent writes during overlapping background checkpoints without data loss', async () => {
        const dir = await makeTempDir();
        const mgr1 = new DatabaseManager(dir, {
            walCheckpointBytes: 1024,
            walCheckpointIntervalMs: 40
        });
        await mgr1.open();

        const totalRows = 60;
        const payload = 'y'.repeat(180);
        try {
            const db = mgr1.getDatabase(DEFAULT_DATABASE);
            await db.catalog.createTable('public', 'concurrent_ckpt', [
                { name: 'id', dataType: 'INTEGER', primaryKey: true },
                { name: 'val', dataType: 'TEXT' }
            ]);

            // Fire concurrent batch writes while size and interval checkpoints run in the background
            await Promise.all(
                Array.from({ length: totalRows }, async (_, idx) => {
                    const id = idx + 1;
                    const ts = await db.commitMutex.runExclusive(() => db.txManager.allocateCommitTs());
                    const key = buildRowKey('concurrent_ckpt', encodePrimaryKey(id, 'INTEGER'), 'public');
                    await db.unifiedWal.multiLSMBatch(new Map([
                        ['primary', [{ type: 'put', key: encodeVersionedKey(key, ts), value: toStorageRow([id, payload]) }]]
                    ]));
                    db.txManager.publishCommitTs(ts);
                })
            );

            await new Promise((resolve) => setImmediate(resolve));
            await db.unifiedWal.waitForBackgroundCheckpoint();
            expect(db.unifiedWal.checkpointCount).toBeGreaterThanOrEqual(1);
        } finally {
            await mgr1.closeAll();
        }

        const mgr2 = new DatabaseManager(dir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
        await mgr2.open();
        try {
            const db2 = mgr2.getDatabase(DEFAULT_DATABASE);
            for (let id = 1; id <= totalRows; id++) {
                const key = buildRowKey('concurrent_ckpt', encodePrimaryKey(id, 'INTEGER'), 'public');
                const row = await db2.lsm.getVersioned(key, Infinity);
                expect(row).toEqual([id, payload]);
            }
        } finally {
            await mgr2.closeAll();
        }
    });

    test('closeAll() waits cleanly for in-flight background checkpoint and clears interval timer', async () => {
        const dir = await makeTempDir();
        const mgr = new DatabaseManager(dir, {
            walCheckpointBytes: 512,
            walCheckpointIntervalMs: 100
        });
        await mgr.open();

        const db = mgr.getDatabase(DEFAULT_DATABASE);
        expect(db.unifiedWal._checkpointTimer).not.toBeNull();

        for (let id = 1; id <= 10; id++) {
            const ts = await db.txManager.allocateCommitTs();
            const key = buildRowKey('close_race', encodePrimaryKey(id, 'INTEGER'), 'public');
            await db.unifiedWal.multiLSMBatch(new Map([
                ['primary', [{ type: 'put', key: encodeVersionedKey(key, ts), value: toStorageRow([id, 'z'.repeat(120)]) }]]
            ]));
            db.txManager.publishCommitTs(ts);
        }

        // Immediately trigger background checkpoint and call closeAll() without awaiting completion first
        db.unifiedWal.triggerBackgroundCheckpoint();
        await expect(mgr.closeAll()).resolves.toBeUndefined();
        expect(db.unifiedWal._checkpointTimer).toBeNull();
        expect(db.unifiedWal.state).toBe('CLOSED');
    });
});
