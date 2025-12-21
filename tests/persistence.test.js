import { startServer, stopServer, runQuery, sleep } from './testUtils.js';

describe('Persistence', () => {
    let server;

    afterEach(() => {
        stopServer(server);
    });

    test('Data should persist across restarts', async () => {
        // 1. Setup
        server = await startServer(true);

        // 2. Insert Data
        await runQuery("CREATE TABLE persistence_test(id INTEGER, name STRING);");
        await runQuery("INSERT INTO persistence_test VALUES (1, 'Alice');");
        await runQuery("INSERT INTO persistence_test VALUES (2, 'Bob');");
        await runQuery("INSERT INTO persistence_test VALUES (3, 'Javier');");

        // 3. Restart Server
        stopServer(server);
        server = null;
        await sleep(500); // Wait for exit

        server = await startServer(false);

        // 4. Verify Data
        const resStr = await runQuery("SELECT id, name FROM persistence_test;");
        const res = JSON.parse(resStr);

        expect(res.status).toBe('ok');
        const names = res.rows.map(r => r[1]);
        expect(names).toContain('Alice');
        expect(names).toContain('Bob');
        expect(names).toContain('Javier');
        expect(res.rows.length).toBe(3);

    }, 20000);
});
