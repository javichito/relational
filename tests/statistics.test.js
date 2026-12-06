import { startServer, stopServer, runQuery, sleep } from './testUtils.js';

describe('Table Statistics', () => {
    let server;

    afterEach(() => {
        stopServer(server);
    });

    test('Row count persists across server restarts via CHECKPOINT', async () => {
        server = await startServer(true);

        await runQuery('CREATE TABLE stats_restart (id INT PRIMARY KEY, val INT);');
        await runQuery('INSERT INTO stats_restart VALUES (1, 10);');
        await runQuery('INSERT INTO stats_restart VALUES (2, 20);');
        await runQuery('INSERT INTO stats_restart VALUES (3, 30);');
        await runQuery('DELETE FROM stats_restart WHERE id = 2;');

        const before = JSON.parse(await runQuery('SHOW TABLE STATS stats_restart;'));
        expect(before.rows[0][0]).toBe(2);

        // Stats flush to manifest on CHECKPOINT
        await runQuery('CHECKPOINT;');

        stopServer(server);
        server = null;
        await sleep(500);

        server = await startServer(false);

        const after = JSON.parse(await runQuery('SHOW TABLE STATS stats_restart;'));
        expect(after.rows[0][0]).toBe(2);
    }, 20000);

    test('Row count is reset to 0 after DROP TABLE and re-CREATE', async () => {
        server = await startServer(true);

        await runQuery('CREATE TABLE stats_drop (id INT PRIMARY KEY);');
        await runQuery('INSERT INTO stats_drop VALUES (1);');
        await runQuery('INSERT INTO stats_drop VALUES (2);');

        await runQuery('DROP TABLE stats_drop;');
        await runQuery('CREATE TABLE stats_drop (id INT PRIMARY KEY);');

        const res = JSON.parse(await runQuery('SHOW TABLE STATS stats_drop;'));
        expect(res.rows[0][0]).toBe(0);
    }, 20000);

    test('Column histogram stats persist across server restarts via CHECKPOINT', async () => {
        server = await startServer(true);

        await runQuery('CREATE TABLE stats_col (id INT PRIMARY KEY, val INT);');
        await runQuery('CREATE INDEX idx_stats_col ON stats_col (val);');
        await runQuery('INSERT INTO stats_col VALUES (1, 10);');
        await runQuery('INSERT INTO stats_col VALUES (2, 20);');
        await runQuery('INSERT INTO stats_col VALUES (3, 30);');
        await runQuery('ANALYZE stats_col;');

        const before = JSON.parse(await runQuery('SHOW COLUMN STATS stats_col;'));
        expect(before.rows.length).toBe(2);
        expect(before.rows[0][0]).toBe('id');
        expect(before.rows[1][0]).toBe('val');
        expect(before.rows[1][1]).toBe(0);
        expect(before.rows[1][2]).toBe(3);

        await runQuery('CHECKPOINT;');

        stopServer(server);
        server = null;
        await sleep(500);

        server = await startServer(false);

        const after = JSON.parse(await runQuery('SHOW COLUMN STATS stats_col;'));
        expect(after.rows.length).toBe(2);
        expect(after.rows[0][0]).toBe('id');
        expect(after.rows[1][0]).toBe('val');
        expect(after.rows[1][1]).toBe(0);
        expect(after.rows[1][2]).toBe(3);
    }, 20000);
});

describe('Histogram Algorithms', () => {
    test('reservoirSample caps at k items for large streams', async () => {
        const { reservoirSample } = await import('../catalog/Statistics.js');

        const STREAM_SIZE = 50_000;
        const SAMPLE_LIMIT = 100;

        async function* generateStream() {
            for (let i = 0; i < STREAM_SIZE; i++) {
                yield { value: [i] };
            }
        }

        const { sample, totalCount } = await reservoirSample(generateStream(), SAMPLE_LIMIT);

        expect(totalCount).toBe(STREAM_SIZE);
        expect(sample.length).toBe(SAMPLE_LIMIT);
        // Every sampled item should be a valid entry from the stream
        for (const entry of sample) {
            expect(entry.value[0]).toBeGreaterThanOrEqual(0);
            expect(entry.value[0]).toBeLessThan(STREAM_SIZE);
        }
    });

    test('reservoirSample skips tombstones (null values)', async () => {
        const { reservoirSample } = await import('../catalog/Statistics.js');

        async function* generateStream() {
            yield { value: [1] };
            yield { value: null };
            yield { value: [3] };
            yield { value: null };
            yield { value: [5] };
        }

        const { sample, totalCount } = await reservoirSample(generateStream(), 100);

        expect(totalCount).toBe(3);
        expect(sample.length).toBe(3);
    });

    test('buildEquiDepthHistogram deduplicates consecutive boundaries', async () => {
        const { buildEquiDepthHistogram } = await import('../catalog/Statistics.js');

        // 8 copies of 1, then 100, 200 — boundaries should be deduplicated
        const sorted = [1, 1, 1, 1, 1, 1, 1, 1, 100, 200];
        const boundaries = buildEquiDepthHistogram(sorted, 10);

        expect(boundaries[0]).toBe(1);
        expect(boundaries[boundaries.length - 1]).toBe(200);
        // No consecutive duplicates
        for (let i = 1; i < boundaries.length; i++) {
            expect(boundaries[i]).not.toBe(boundaries[i - 1]);
        }
    });
});
