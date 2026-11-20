import { startServer, stopServer, Client } from './testUtils.js';

describe('Transactions', () => {
    let server;

    beforeAll(async () => {
        server = await startServer(true); // true = clean data dir

        // Initial setup
        const client = new Client();
        await client.connect();
        await client.query("CREATE TABLE users (id INTEGER, name TEXT, age INTEGER);");
        await client.query("INSERT INTO users VALUES (1, 'Alice', 30);");
        await client.query("INSERT INTO users VALUES (2, 'Bob', 25);");
        client.close();
    }, 10000);

    afterAll(() => {
        stopServer(server);
    });

    test('Rollback should revert changes', async () => {
        const client = new Client();
        await client.connect();

        await client.query("BEGIN TRANSACTION;");
        await client.query("INSERT INTO users VALUES (3, 'Charlie', 20);");
        await client.query("UPDATE users SET age = 31 WHERE id = 1;");

        let res = await client.query("SELECT * FROM users;");
        // Read-your-own-writes: active transaction sees its own buffered insert and update
        expect(res.rows.length).toBe(3);
        expect(res.rows.find(r => r[0] === 1)[2]).toBe(31);
        expect(res.rows.find(r => r[0] === 3)[1]).toBe('Charlie');

        // Isolation check: another session must not see uncommitted writes
        const otherClient = new Client();
        await otherClient.connect();
        const otherRes = await otherClient.query("SELECT * FROM users;");
        expect(otherRes.rows.length).toBe(2);
        expect(otherRes.rows.find(r => r[0] === 1)[2]).toBe(30);
        otherClient.close();

        await client.query("ROLLBACK TRANSACTION;");
        res = await client.query("SELECT * FROM users;");

        expect(res.rows.length).toBe(2);
        expect(res.rows.find(r => r[0] === 1)[2]).toBe(30); // Alice age 30

        client.close();
    });

    test('Commit should persist changes', async () => {
        const client = new Client();
        await client.connect();

        await client.query("BEGIN;");
        await client.query("UPDATE users SET age = 35 WHERE id = 1;");
        await client.query("COMMIT;");

        const res = await client.query("SELECT * FROM users WHERE id = 1;");
        expect(res.rows[0][2]).toBe(35);

        client.close();
    });

    test('Concurrent update conflict under REPEATABLE READ should be detected', async () => {
        const client1 = new Client();
        await client1.connect();

        // Reset state
        await client1.query("UPDATE users SET age = 30 WHERE id = 1;");

        await client1.query("BEGIN;");
        await client1.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;");
        await client1.query("SELECT age FROM users WHERE id = 1;");

        // Client 2 commits a concurrent update after client 1 pinned its snapshot
        const client2 = new Client();
        await client2.connect();
        await client2.query("UPDATE users SET age = 50 WHERE id = 1;");
        client2.close();

        // Client 1 attempts to update the stale row -> first-updater-wins 40001 error
        const res = await client1.query("UPDATE users SET age = 40 WHERE id = 1;");
        expect(res.status).toBe('error');
        expect(res.message).toMatch(/concurrent update/i);

        // Verify state is 50
        const verify = await client1.query("SELECT age FROM users WHERE id = 1;");
        expect(verify.rows[0][0]).toBe(50);

        client1.close();
    });
});
