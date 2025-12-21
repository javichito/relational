import { startServer, stopServer, runQuery } from './testUtils.js';

describe('Concurrency', () => {
    let server;

    beforeAll(async () => {
        server = await startServer(true);
    }, 20000);

    afterAll(() => {
        stopServer(server);
    });

    // Increase timeout for seeding
    test('Checkpoint should not block other queries', async () => {
        await runQuery("CREATE TABLE t1(id INTEGER, data STRING);");

        for (let i = 0; i < 1000; i++) {
            const blob = 'x'.repeat(100);
            await runQuery(`INSERT INTO t1 VALUES (${i}, '${blob}');`);
        }

        // Trigger Checkpoint (Async)
        // Trigger Checkpoint (Async)
        const startCp = Date.now();
        const checkpointPromise = runQuery("CHECKPOINT;").then(() => ({ time: Date.now() - startCp }));

        // Probe Query
        const startProbe = Date.now();
        await runQuery("SELECT 1;");
        const probeTime = Date.now() - startProbe;

        const cpResult = await checkpointPromise;

        console.log(`Probe: ${probeTime}ms, Checkpoint: ${cpResult.time}ms`);

        // Checkpoint should take longer than probe (logic: probe executes while checkpoint writes to disk)
        // Note: this assumes checkpoint takes > probe.time.
        // If checkpoint is too fast, this test is inconclusive.
        // But with 1000 rows/flushing, it should be slower than "SELECT 1".
        expect(probeTime).toBeLessThan(cpResult.time);
    }, 30000); // 30s timeout
});
