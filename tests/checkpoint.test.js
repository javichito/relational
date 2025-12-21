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

    test('Checkpoint should truncate WAL and create Snapshot', async () => {
        // 1. Setup
        server = await startServer(true);

        // 2. Generate Log
        await runQuery("CREATE TABLE checkpoint_test(id INTEGER);");
        for (let i = 0; i < 10; i++) {
            await runQuery(`INSERT INTO checkpoint_test VALUES (${i});`);
        }

        const walPath = path.join(DATA_DIR, 'relational.wal');
        // Ensure WAL exists and has size
        expect(fs.existsSync(walPath)).toBe(true);
        const walSizeBefore = fs.statSync(walPath).size;
        expect(walSizeBefore).toBeGreaterThan(0);

        // 3. Trigger Checkpoint
        const response = await runQuery("CHECKPOINT;");
        expect(JSON.parse(response).status).toBe('ok');

        // 4. Verify Files
        const walSizeAfter = fs.statSync(walPath).size;
        // WAL should be smaller (ideally 0 or just header)
        // Original manual check: walSizeAfter < walSizeBefore
        expect(walSizeAfter).toBeLessThan(walSizeBefore);

        const snapshotPath = path.join(DATA_DIR, 'snapshot.wal');
        expect(fs.existsSync(snapshotPath)).toBe(true);

        // 5. Restart and Verify Recovery
        stopServer(server);
        server = null;
        await sleep(500); // Wait for process exit

        server = await startServer(false);

        const allRowsStr = await runQuery("SELECT * FROM checkpoint_test;");
        const allRows = JSON.parse(allRowsStr);
        expect(allRows.rows.length).toBe(10);

    }, 20000);
});
