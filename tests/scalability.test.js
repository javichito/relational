import fs from 'fs';

import { startServer, stopServer, runQuery, sleep, DATA_DIR } from './testUtils.js';

describe('Scalability', () => {
    let server;

    afterEach(() => {
        stopServer(server);
    });

    // High timeout for bulk insert
    test('Should handle 5000 rows and persist correctly', async () => {
        // 1. Setup
        server = await startServer(true);

        // 2. Insert Data
        await runQuery("CREATE TABLE scale_test(id INTEGER, data STRING);");

        const batchSize = 100;
        const totalRows = 5000;

        for (let i = 0; i < totalRows; i += batchSize) {
            const promises = [];
            for (let j = 0; j < batchSize; j++) {
                const id = i + j;
                if (id >= totalRows) break;
                promises.push(runQuery(`INSERT INTO scale_test VALUES (${id}, 'data_${id}');`));
            }
            await Promise.all(promises);
        }

        // 3. Trigger Checkpoint
        const cpResStr = await runQuery("CHECKPOINT;");
        const cpRes = JSON.parse(cpResStr);
        expect(cpRes.status).toBe('ok');

        // Check for .sst files instead of snapshot.wal
        const files = fs.readdirSync(DATA_DIR);
        const sstFiles = files.filter(f => f.endsWith('.sst'));
        expect(sstFiles.length).toBeGreaterThan(0);

        // 4. Restart and Verify
        stopServer(server);
        server = null;
        await sleep(500);

        server = await startServer(false);

        // Check first and last
        const firstResStr = await runQuery("SELECT id FROM scale_test WHERE id = 0;");
        const lastResStr = await runQuery("SELECT id FROM scale_test WHERE id = 4999;");

        const firstRes = JSON.parse(firstResStr);
        const lastRes = JSON.parse(lastResStr);

        expect(firstRes.rows[0][0]).toBe(0);
        expect(lastRes.rows[0][0]).toBe(4999);

    }, 120000); // 2 minutes timeout
});
