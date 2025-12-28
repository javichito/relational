import fs from 'fs';
import path from 'path';
import { startServer, stopServer, runQuery, sleep, DATA_DIR } from './testUtils.js';

describe('Checkpoint', () => {
    let server;

    beforeEach(async () => {
        // We do manual cleanup/startup in tests
    });

    afterEach(() => {
        stopServer(server);
    });

    test('Checkpoint should truncate WAL and create SSTable', async () => {
        // 1. Setup
        server = await startServer(true);

        // 2. Generate Log
        await runQuery("CREATE TABLE checkpoint_test(id INTEGER);");
        for (let i = 0; i < 10; i++) {
            await runQuery(`INSERT INTO checkpoint_test VALUES (${i});`);
        }

        const walPath = path.join(DATA_DIR, 'memtable.log');
        // Ensure WAL exists and has size
        expect(fs.existsSync(walPath)).toBe(true);
        const walSizeBefore = fs.statSync(walPath).size;
        expect(walSizeBefore).toBeGreaterThan(0);

        // 3. Trigger Checkpoint
        const response = await runQuery("CHECKPOINT;");
        expect(JSON.parse(response).status).toBe('ok');

        // 4. Verify Files
        const walSizeAfter = fs.statSync(walPath).size;
        // WAL should be truncated (smaller)
        expect(walSizeAfter).toBeLessThan(walSizeBefore);

        // SSTable should allow recovery
        // Check for .sst files
        const files = fs.readdirSync(DATA_DIR);
        const sstFiles = files.filter(f => f.endsWith('.sst'));
        expect(sstFiles.length).toBeGreaterThan(0);

        // 5. Restart and Verify Recovery
        stopServer(server);
        server = null;
        await sleep(500);

        server = await startServer(false);

        const allRowsStr = await runQuery("SELECT * FROM checkpoint_test;");
        const allRows = JSON.parse(allRowsStr);
        expect(allRows.rows.length).toBe(10); // 10 rows

    }, 20000);
});
