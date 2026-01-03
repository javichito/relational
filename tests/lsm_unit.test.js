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
});
