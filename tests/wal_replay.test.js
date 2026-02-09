import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { UnifiedWal } from '../storage/lsm/UnifiedWal.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const TEST_DIR = path.join(__dirname, '../data_wal_replay_test');
const UNIFIED_WAL_DIR = path.join(__dirname, '../data_unified_wal_test');

/**
 * WAL Replay Regression Tests
 * 
 * These tests verify that WAL replay correctly recovers both put and delete
 * operations after a crash. This is critical for ACID durability guarantees.
 */
describe('WAL Replay Crash Recovery', () => {
    describe('LSMTree WAL Replay', () => {
        let lsm;

        beforeEach(async () => {
            if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
        });

        afterEach(async () => {
            if (lsm) await lsm.close();
            if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
        });

        test('Delete operations survive crash recovery', async () => {
            // Phase 1: Put and delete
            lsm = new LSMTree(TEST_DIR);
            await lsm.open();

            await lsm.put('key1', { value: 'should be deleted' });
            await lsm.put('key2', { value: 'should survive' });
            await lsm.delete('key1');

            // Verify in-memory state
            expect(await lsm.get('key1')).toBeNull();
            expect(await lsm.get('key2')).toEqual({ value: 'should survive' });

            // Simulate crash (close without flush)
            await lsm.close();
            lsm = null;

            // Phase 2: Recovery
            lsm = new LSMTree(TEST_DIR);
            await lsm.open();

            // The delete must be recovered from WAL replay
            expect(await lsm.get('key1')).toBeNull();
            expect(await lsm.get('key2')).toEqual({ value: 'should survive' });
        });

        test('Multiple deletes in sequence are recovered', async () => {
            lsm = new LSMTree(TEST_DIR);
            await lsm.open();

            // Create and delete multiple keys
            for (let i = 0; i < 5; i++) {
                await lsm.put(`key${i}`, { index: i });
            }
            // Delete odd keys
            await lsm.delete('key1');
            await lsm.delete('key3');

            await lsm.close();
            lsm = null;

            // Recovery
            lsm = new LSMTree(TEST_DIR);
            await lsm.open();

            // Even keys should exist, odd should be deleted
            expect(await lsm.get('key0')).toEqual({ index: 0 });
            expect(await lsm.get('key1')).toBeNull();
            expect(await lsm.get('key2')).toEqual({ index: 2 });
            expect(await lsm.get('key3')).toBeNull();
            expect(await lsm.get('key4')).toEqual({ index: 4 });
        });

        test('Put-delete-put sequence is recovered correctly', async () => {
            lsm = new LSMTree(TEST_DIR);
            await lsm.open();

            await lsm.put('key', { version: 1 });
            await lsm.delete('key');
            await lsm.put('key', { version: 2 });

            await lsm.close();
            lsm = null;

            // Recovery
            lsm = new LSMTree(TEST_DIR);
            await lsm.open();

            // Should have version 2 (last put wins)
            expect(await lsm.get('key')).toEqual({ version: 2 });
        });
    });

    describe('UnifiedWal Multi-LSM Replay', () => {
        let unifiedWal;
        let primaryLsm;
        let indexLsm;

        beforeEach(async () => {
            if (fs.existsSync(UNIFIED_WAL_DIR)) {
                fs.rmSync(UNIFIED_WAL_DIR, { recursive: true, force: true });
            }
            fs.mkdirSync(UNIFIED_WAL_DIR, { recursive: true });
        });

        afterEach(async () => {
            // Cleanup - ignore errors from already-closed resources
            if (unifiedWal) {
                try { await unifiedWal.close(); } catch { /* ignore */ }
            }
            if (primaryLsm) {
                try { await primaryLsm.close(); } catch { /* ignore */ }
            }
            if (indexLsm) {
                try { await indexLsm.close(); } catch { /* ignore */ }
            }
            if (fs.existsSync(UNIFIED_WAL_DIR)) {
                fs.rmSync(UNIFIED_WAL_DIR, { recursive: true, force: true });
            }
        });

        test('Multi-LSM batch with deletes recovers correctly', async () => {
            const primaryDir = path.join(UNIFIED_WAL_DIR, 'primary');
            const indexDir = path.join(UNIFIED_WAL_DIR, 'index');

            // Phase 1: Write multi-LSM batch with puts and deletes
            primaryLsm = new LSMTree(primaryDir);
            indexLsm = new LSMTree(indexDir);

            // Open LSMs without their internal WAL replay (we use unified WAL)
            await primaryLsm.open();
            await indexLsm.open();

            unifiedWal = new UnifiedWal(UNIFIED_WAL_DIR);
            unifiedWal.register('primary', primaryLsm);
            unifiedWal.register('idx:test', indexLsm);
            await unifiedWal.open();

            // Write a batch with both puts and deletes
            const batch = new Map([
                ['primary', [
                    { type: 'put', key: 'user:1', value: { name: 'Alice' } },
                    { type: 'put', key: 'user:2', value: { name: 'Bob' } },
                    { type: 'del', key: 'user:2' } // Delete Bob
                ]],
                ['idx:test', [
                    { type: 'put', key: 'email:alice@test.com', value: 'user:1' },
                    { type: 'put', key: 'email:bob@test.com', value: 'user:2' },
                    { type: 'del', key: 'email:bob@test.com' } // Delete Bob's index
                ]]
            ]);

            await unifiedWal.multiLSMBatch(batch);

            // Verify in-memory state
            expect(await primaryLsm.get('user:1')).toEqual({ name: 'Alice' });
            expect(await primaryLsm.get('user:2')).toBeNull();
            expect(await indexLsm.get('email:alice@test.com')).toBe('user:1');
            expect(await indexLsm.get('email:bob@test.com')).toBeNull();

            // Simulate crash
            await unifiedWal.close();
            unifiedWal = null;
            await primaryLsm.close();
            primaryLsm = null;
            await indexLsm.close();
            indexLsm = null;

            // Phase 2: Recovery
            primaryLsm = new LSMTree(primaryDir);
            indexLsm = new LSMTree(indexDir);

            // Clear individual LSM WALs to ensure we're testing unified WAL replay
            const primaryWalPath = path.join(primaryDir, 'memtable.log');
            const indexWalPath = path.join(indexDir, 'memtable.log');
            if (fs.existsSync(primaryWalPath)) fs.truncateSync(primaryWalPath, 0);
            if (fs.existsSync(indexWalPath)) fs.truncateSync(indexWalPath, 0);

            await primaryLsm.open();
            await indexLsm.open();

            unifiedWal = new UnifiedWal(UNIFIED_WAL_DIR);
            unifiedWal.register('primary', primaryLsm);
            unifiedWal.register('idx:test', indexLsm);
            await unifiedWal.open();

            // Verify recovery - deletes must have been replayed
            expect(await primaryLsm.get('user:1')).toEqual({ name: 'Alice' });
            expect(await primaryLsm.get('user:2')).toBeNull(); // Critical: delete was recovered
            expect(await indexLsm.get('email:alice@test.com')).toBe('user:1');
            expect(await indexLsm.get('email:bob@test.com')).toBeNull(); // Critical: delete was recovered
        });

        test('Legacy WAL entries (Type 0/1) replay to primary LSM', async () => {
            const primaryDir = path.join(UNIFIED_WAL_DIR, 'primary');

            primaryLsm = new LSMTree(primaryDir);
            await primaryLsm.open();

            // Write directly to primary's memtable (simulates legacy format)
            await primaryLsm.put('legacy:1', { old: 'data' });
            await primaryLsm.delete('legacy:1');
            await primaryLsm.put('legacy:2', { still: 'here' });

            await primaryLsm.close();
            primaryLsm = null;

            // Reopen with unified WAL
            primaryLsm = new LSMTree(primaryDir);
            await primaryLsm.open();

            unifiedWal = new UnifiedWal(UNIFIED_WAL_DIR);
            unifiedWal.register('primary', primaryLsm);
            await unifiedWal.open();

            // Legacy entries should have been recovered
            expect(await primaryLsm.get('legacy:1')).toBeNull();
            expect(await primaryLsm.get('legacy:2')).toEqual({ still: 'here' });
        });
    });
});
