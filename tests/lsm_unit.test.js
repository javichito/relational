import fs from 'fs';
import path from 'path';
import { LSMTree } from '../storage/lsm/LSMTree.js';
import { fileURLToPath } from 'url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const TEST_DIR = path.join(__dirname, '../data_lsm_test');

describe('LSM Tree Unit Tests', () => {
    let lsm;

    beforeEach(async () => {
        if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
        lsm = new LSMTree(TEST_DIR);
        await lsm.open();
    });

    afterEach(async () => {
        await lsm.close();
        if (fs.existsSync(TEST_DIR)) fs.rmSync(TEST_DIR, { recursive: true, force: true });
    });

    test('Put and Get (MemTable)', async () => {
        await lsm.put('key1', { val: 1 });
        const res = await lsm.get('key1');
        expect(res).toEqual({ val: 1 });
    });

    test('Delete', async () => {
        await lsm.put('key1', { val: 1 });
        await lsm.delete('key1');
        const res = await lsm.get('key1');
        expect(res).toBeNull();
    });

    test('Persistence (WAL)', async () => {
        await lsm.put('persist', { val: 'preserved' });
        await lsm.close();

        // Reopen
        lsm = new LSMTree(TEST_DIR);
        await lsm.open();

        const res = await lsm.get('persist');
        expect(res).toEqual({ val: 'preserved' });
    });

    test('Flush to SSTable', async () => {
        // Force flush by inserting large data or calling checkpoint
        for (let i = 0; i < 100; i++) {
            await lsm.put(`k${i}`, { v: i });
        }
        await lsm.checkpoint(); // Flushes MemTable to SSTable

        // Check if .sst file exists
        const files = fs.readdirSync(TEST_DIR);
        expect(files.some(f => f.endsWith('.sst'))).toBe(true);

        // Verify data remains accessible
        for (let i = 0; i < 100; i++) {
            const res = await lsm.get(`k${i}`);
            expect(res).toEqual({ v: i });
        }
    });

    test('Scan with Merge', async () => {
        // Write some to SSTable
        await lsm.put('a', 1);
        await lsm.put('b', 1);
        await lsm.checkpoint();

        // Write some to MemTable
        await lsm.put('b', 2); // Update
        await lsm.put('c', 3);

        // Scan all
        const results = [];
        for await (const entry of lsm.scan('a', 'z')) {
            results.push(entry);
        }

        expect(results.length).toBe(3);
        expect(results[0]).toEqual({ key: 'a', value: 1 });
        expect(results[1]).toEqual({ key: 'b', value: 2 }); // Should see updated value
        expect(results[2]).toEqual({ key: 'c', value: 3 });
    });

    test('Falsy values (0, false, "")', async () => {
        const falsyValues = [
            { key: 'zero', value: 0 },
            { key: 'false', value: false },
            { key: 'emptyString', value: "" }
        ];

        // MemTable retrieval
        for (const { key, value } of falsyValues) {
            await lsm.put(key, value);
            const res = await lsm.get(key);
            expect(res).toBe(value);
        }

        // SSTable retrieval
        await lsm.checkpoint();
        for (const { key, value } of falsyValues) {
            const res = await lsm.get(key);
            expect(res).toBe(value);
        }
    });

    test('Concurrent Writes during Flush (Race Condition Fix)', async () => {
        // Import SSTableBuilder to mock it
        const { SSTableBuilder } = await import('../storage/lsm/SSTableBuilder.js');
        const originalBuild = SSTableBuilder.build;

        try {
            // Mock build to take time
            SSTableBuilder.build = async (iter, path) => {
                await new Promise(resolve => setTimeout(resolve, 100)); // 100ms delay
                return originalBuild.call(SSTableBuilder, iter, path);
            };

            // 1. Put some data
            await lsm.put('k1', 'v1');

            // 2. Trigger flush explicitly (mocking MemTable size threshold logic or just calling checkFlush via checkpoint)
            // We use checkpoint which forces flush, but we want to simulate the "async background flush" logic.
            // We can trick checkFlush by setting memtable size.
            lsm.memtable.size = 10 * 1024 * 1024; // Force threshold check to pass

            // Start flush - this will hang for 100ms due to mock
            const flushPromise = lsm.checkFlush();

            // 3. Immediately write new data while flush is pending
            const writePromise = lsm.put('concurrentKey', 'concurrentValue');

            // 4. Wait for both
            await Promise.all([flushPromise, writePromise]);

            // 5. Verify data
            // If race condition exists: 'concurrentKey' might be lost if memtable.clear() wiped it
            const val = await lsm.get('concurrentKey');
            expect(val).toBe('concurrentValue');

        } finally {
            // Restore mock
            SSTableBuilder.build = originalBuild;
        }
    });


    test('Concurrent Writes during Checkpoint (Race Condition Fix)', async () => {
        const { SSTableBuilder } = await import('../storage/lsm/SSTableBuilder.js');
        const originalBuild = SSTableBuilder.build;

        try {
            // Mock build to take time
            SSTableBuilder.build = async (iter, path) => {
                await new Promise(resolve => setTimeout(resolve, 100));
                return originalBuild.call(SSTableBuilder, iter, path);
            };

            await lsm.put('k1', 'v1');

            // Start checkpoint
            const checkpointPromise = lsm.checkpoint();

            // Concurrent write - without fix this might write to memtable appearing "post-flush" to us,
            // but "pre-clear" to the checkpoint logic if checkpoint didn't serialize.
            // With fix, this should block until checkpoint finishes.
            await lsm.put('concurrentKey', 'concurrentValue');

            await checkpointPromise;

            const val = await lsm.get('concurrentKey');
            expect(val).toBe('concurrentValue');

        } finally {
            SSTableBuilder.build = originalBuild;
        }
    });


    test('Explicit Null Value', async () => {
        await lsm.put('nullKey', null);

        // MemTable check
        expect(await lsm.get('nullKey')).toBeNull();

        // SSTable check
        await lsm.checkpoint();
        expect(await lsm.get('nullKey')).toBeNull();
    });

    test('Merger Shadowing Logic', async () => {
        // L2: key=v1
        await lsm.put('key', 'v1');
        await lsm.checkpoint();

        // L1: key=v2
        await lsm.put('key', 'v2');
        await lsm.checkpoint();

        // L0: key=v3
        await lsm.put('key', 'v3');
        expect(await lsm.get('key')).toBe('v3');

        // MemTable Delete
        await lsm.delete('key');
        expect(await lsm.get('key')).toBeNull();

        // Flush delete to L0
        await lsm.checkpoint();
        expect(await lsm.get('key')).toBeNull();
    });

    test('SSTable Corruption Handling', async () => {
        // Write a valid SSTable
        await lsm.put('valid', 'data');
        await lsm.checkpoint();
        await lsm.close();

        // Corrupt the file by writing an invalid type tag
        const files = fs.readdirSync(TEST_DIR).filter(f => f.endsWith('.sst'));
        const sstPath = path.join(TEST_DIR, files[0]);
        const content = fs.readFileSync(sstPath);

        // Find the value payload area (after the key) and corrupt the type tag
        // The SSTable has: [count:4][keyLen:4][valLen:4][key][val]...
        // We need to find where the value starts and corrupt the first byte (type tag)
        // For a single entry with key "valid" (5 bytes), after header bytes the value starts at:
        // 4 (count) + 4 (keyLen) + 4 (valLen) + 5 (key) = offset 17
        const valueOffset = 4 + 4 + 4 + 5; // 17
        if (content.length > valueOffset) {
            content.writeUInt8(0xFF, valueOffset); // Invalid type tag
        }
        fs.writeFileSync(sstPath, content);

        // Reopen and attempt read
        lsm = new LSMTree(TEST_DIR);
        await lsm.open();

        // Should throw on read due to CRC32 corruption detection (or invalid binary format on legacy files)
        await expect(lsm.get('valid')).rejects.toThrow(/SSTable corruption detected|Failed to decode value|Unknown type tag/);
    });
});
