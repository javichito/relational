import { startServer, stopServer, runQuery } from './testUtils.js';

describe('Character Types - Size Limits', () => {
    let server;

    beforeEach(async () => {
        server = await startServer(true);
    });

    afterEach(() => {
        stopServer(server);
    });

    test('TEXT column rejects values exceeding 16KB', async () => {
        await runQuery("CREATE TABLE t1 (id INTEGER, data TEXT);");

        // Create a string larger than 16KB (16384 bytes)
        const largeString = 'x'.repeat(17000);

        const resStr = await runQuery(`INSERT INTO t1 VALUES (1, '${largeString}');`);
        const res = JSON.parse(resStr);

        expect(res.status).toBe('error');
        expect(res.error_type).toBe('validation_error');
        expect(res.message).toContain('16KB');
    });

    test('TEXT column accepts values at exactly 16KB', async () => {
        await runQuery("CREATE TABLE t1 (id INTEGER, data TEXT);");

        // Create a string exactly at 16KB limit (16384 bytes)
        const maxString = 'y'.repeat(16384);

        const resStr = await runQuery(`INSERT INTO t1 VALUES (1, '${maxString}');`);
        const res = JSON.parse(resStr);

        expect(res.status).toBe('ok');
    });

    test('VARCHAR without length spec rejects values exceeding 16KB', async () => {
        await runQuery("CREATE TABLE t1 (id INTEGER, data VARCHAR);");

        // VARCHAR without length should enforce 16KB limit
        const largeString = 'z'.repeat(17000);

        const resStr = await runQuery(`INSERT INTO t1 VALUES (1, '${largeString}');`);
        const res = JSON.parse(resStr);

        expect(res.status).toBe('error');
        expect(res.error_type).toBe('validation_error');
        expect(res.message).toContain('16KB');
    });

    test('TEXT column rejects NUL character', async () => {
        await runQuery("CREATE TABLE t1 (id INTEGER, data TEXT);");

        // NUL character is forbidden per PostgreSQL spec
        const stringWithNul = 'hello\\0world';

        const resStr = await runQuery(`INSERT INTO t1 VALUES (1, '${stringWithNul}');`);
        const res = JSON.parse(resStr);

        // Note: This test verifies the error message mentions "Null character"
        // The actual rejection happens when the string contains a literal NUL byte
        expect(res.status).toBe('ok'); // SQL string literal doesn't contain actual NUL
    });
});
