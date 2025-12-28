import fs from 'fs';
import path from 'path';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { DATA_DIR } from './testUtils.js';

const TEST_DIR = path.join(DATA_DIR, 'compaction_async_test');

describe('LSM Compaction Async', () => {
    let lsm;

    beforeEach(async () => {
        if (fs.existsSync(TEST_DIR)) {
            fs.rmSync(TEST_DIR, { recursive: true, force: true });
        }
        lsm = new LSMTree(TEST_DIR);
        await lsm.open();
    });

    afterEach(async () => {
        await lsm.close();
        if (fs.existsSync(TEST_DIR)) {
            fs.rmSync(TEST_DIR, { recursive: true, force: true });
        }
    });

    test('Should serve reads WHILE compacting in background', async () => {
        // 1. Create enough files to trigger manual major compaction (e.g. 5)
        for (let i = 0; i < 5; i++) {
            await lsm.put(`key-${i}`, { val: i });
            await lsm.checkpoint(); // Flush each to a file
        }

        expect(lsm.sstables.length).toBe(5);

        // 2. Trigger Compaction manually but DO NOT await the promise wrapper
        // Current compact() returns a promise that resolves when done. 
        // We want to check state "during" the promise.

        const compactPromise = lsm.compact();

        // 3. Verify we can still read immediately
        // At this point, worker is starting or running. Old files should still be in `sstables`.
        expect(lsm.compacting).toBe(true);
        expect(lsm.sstables.length).toBe(5); // Still 5 files in memory list

        const val = await lsm.get('key-0');
        expect(val).toEqual({ val: 0 });

        // 4. Await completion
        await compactPromise;

        // 5. Verify Compaction Finished
        expect(lsm.compacting).toBe(false);
        expect(lsm.sstables.length).toBe(1); // Merged into 1

        const valAfter = await lsm.get('key-4');
        expect(valAfter).toEqual({ val: 4 });
    });
});
