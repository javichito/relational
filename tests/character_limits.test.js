import { startServer, stopServer, runQuery } from './testUtils.js';

describe('Character Types - Size Limits (WiscKey/TOAST)', () => {
    let server;

    beforeEach(async () => {
        server = await startServer(true);
    });

    afterEach(() => {
        stopServer(server);
    });

    test('TEXT column accepts values exceeding 16KB and round-trips across CHECKPOINT', async () => {
        await runQuery('CREATE TABLE t1 (id INTEGER, data TEXT);');

        // 100KB value exceeds the legacy 16KB cap and exercises out-of-line blob separation
        const largeString = 'WiscKey_'.repeat(12500); // 100,000 bytes
        const insertRes = JSON.parse(await runQuery(`INSERT INTO t1 VALUES (1, '${largeString}');`));
        expect(insertRes.status).toBe('ok');

        const chkRes = JSON.parse(await runQuery('CHECKPOINT;'));
        expect(chkRes.status).toBe('ok');

        const selectRes = JSON.parse(await runQuery('SELECT data FROM t1 WHERE id = 1;'));
        expect(selectRes.status).toBe('ok');
        expect(selectRes.rows.length).toBe(1);
        expect(selectRes.rows[0][0]).toBe(largeString);
    });

    test('TEXT column rejects values exceeding 16MB', async () => {
        await runQuery('CREATE TABLE t1 (id INTEGER, data TEXT);');

        // 16MB + 1 byte (16,777,217 bytes) via REPEAT stays compact on the TCP wire
        const res = JSON.parse(await runQuery("INSERT INTO t1 VALUES (1, REPEAT('x', 16777217));"));

        expect(res.status).toBe('error');
        expect(res.error_type).toBe('validation_error');
        expect(res.message).toContain('16MB');
    });

    test('VARCHAR without length spec accepts values exceeding 16KB', async () => {
        await runQuery('CREATE TABLE t1 (id INTEGER, data VARCHAR);');

        const largeString = 'z'.repeat(50000);
        const insertRes = JSON.parse(await runQuery(`INSERT INTO t1 VALUES (1, '${largeString}');`));
        expect(insertRes.status).toBe('ok');

        await runQuery('CHECKPOINT;');

        const selectRes = JSON.parse(await runQuery('SELECT LENGTH(data) AS len FROM t1 WHERE id = 1;'));
        expect(selectRes.status).toBe('ok');
        expect(selectRes.rows[0][0]).toBe(50000);
    });

    test('VARCHAR(n) accepts multi-byte strings over 16KB when within character limit n', async () => {
        // 6000 chars * 3 UTF-8 bytes/char = 18000 bytes (>16KB, well within 16MB)
        await runQuery('CREATE TABLE t1 (id INTEGER, data VARCHAR(6000));');

        const largeMultiByteString = '€'.repeat(6000);
        const insertRes = JSON.parse(await runQuery(`INSERT INTO t1 VALUES (1, '${largeMultiByteString}');`));
        expect(insertRes.status).toBe('ok');

        await runQuery('CHECKPOINT;');

        const selectRes = JSON.parse(await runQuery('SELECT data FROM t1 WHERE id = 1;'));
        expect(selectRes.status).toBe('ok');
        expect(selectRes.rows[0][0]).toBe(largeMultiByteString);
    });

    test('CHAR(n) pads and accepts multi-byte strings over 16KB while rejecting oversized strings', async () => {
        await runQuery('CREATE TABLE t1 (id INTEGER, data CHAR(6000));');

        const exactMultiByteString = '€'.repeat(6000);
        const insertRes = JSON.parse(await runQuery(`INSERT INTO t1 VALUES (1, '${exactMultiByteString}');`));
        expect(insertRes.status).toBe('ok');

        const tooLongRes = JSON.parse(await runQuery("INSERT INTO t1 VALUES (2, REPEAT('€', 6001));"));
        expect(tooLongRes.status).toBe('error');
        expect(tooLongRes.error_type).toBe('validation_error');
        expect(tooLongRes.message).toContain('Value too long for type CHAR(6000)');

        await runQuery('CHECKPOINT;');

        const selectRes = JSON.parse(await runQuery('SELECT data FROM t1 WHERE id = 1;'));
        expect(selectRes.status).toBe('ok');
        expect(selectRes.rows[0][0]).toBe(exactMultiByteString);
    });
});
