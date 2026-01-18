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



    test('VARCHAR(n) enforces 16KB limit even if n allows more (via multi-byte chars)', async () => {
        // defined length 6000 is allowed by Parser (<16384 chars)
        // using '€' (1 char, 3 bytes)
        // 6000 chars * 3 bytes = 18000 bytes > 16384
        await runQuery("CREATE TABLE t1 (id INTEGER, data VARCHAR(6000));");

        const largeMultiByteString = '€'.repeat(6000);

        const resStr = await runQuery(`INSERT INTO t1 VALUES (1, '${largeMultiByteString}');`);
        const res = JSON.parse(resStr);

        expect(res.status).toBe('error');
        expect(res.error_type).toBe('validation_error');
        expect(res.message).toContain('16KB');
    });

    test('CHAR(n) enforces 16KB limit with multi-byte chars', async () => {
        // defined length 6000 is allowed
        // 6000 chars * 3 bytes = 18000 bytes > 16384
        // Length check passes (6000 <= 6000), but byte check on padded value fails
        await runQuery("CREATE TABLE t1 (id INTEGER, data CHAR(6000));");

        const largeMultiByteString = '€'.repeat(6000);

        const resStr = await runQuery(`INSERT INTO t1 VALUES (1, '${largeMultiByteString}');`);
        const res = JSON.parse(resStr);

        expect(res.status).toBe('error');
        expect(res.error_type).toBe('validation_error');
        expect(res.message).toContain('16KB');
    });
});
