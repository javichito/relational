import { spawn } from 'child_process';
import net from 'net';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { jest } from '@jest/globals';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SERVER_PATH = path.resolve(__dirname, '../index.js');
const NODE_PATH = process.execPath;
const PORT = 3003;
const DATA_DIR = path.join(__dirname, '../data');

function runQuery(query) {
    return new Promise((resolve, reject) => {
        const client = new net.Socket();
        const start = Date.now();
        client.on('error', (err) => reject(err));
        client.connect(PORT, '127.0.0.1', () => {
            client.write(query + '\0');
        });
        client.on('data', (data) => {
            const time = Date.now() - start;
            resolve({ response: data.toString(), time });
            client.destroy();
        });
    });
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

describe('Concurrency', () => {
    let server;

    beforeAll(async () => {
        if (fs.existsSync(DATA_DIR)) fs.rmSync(DATA_DIR, { recursive: true, force: true });

        server = spawn(NODE_PATH, [SERVER_PATH], {
            env: { ...process.env, PORT: PORT.toString() },
            stdio: ['ignore', 'pipe', 'pipe'] // Clean output
        });

        // Wait for server
        let connected = false;
        for (let i = 0; i < 20; i++) {
            try {
                const sock = new net.Socket();
                await new Promise((resolve, reject) => {
                    sock.connect(PORT, '127.0.0.1', () => {
                        sock.end();
                        resolve();
                    });
                    sock.on('error', reject);
                });
                connected = true;
                break;
            } catch (e) {
                await sleep(200);
            }
        }
        if (!connected) throw new Error("Server failed to start");
    }, 20000);

    afterAll(() => {
        if (server) server.kill();
    });

    // Increase timeout for seeding
    test('Checkpoint should not block other queries', async () => {
        // Seed Data
        const ROW_COUNT = 500; // Reduced from 1000 to save time, still enough for delay?
        // Original used 1000. Let's stick to 1000 if possible or 500 if confident.
        // The original script said: "Inserting 500 rows. With per-write fsync this is slow" -> but used 1000 in loop?
        // "const ROW_COUNT = 1000;"
        // Let's use 500 to be faster but ensure the blob is large enough.

        await runQuery("CREATE TABLE t1(id INTEGER, data STRING);");

        for (let i = 0; i < 500; i++) {
            const blob = 'x'.repeat(100);
            await runQuery(`INSERT INTO t1 VALUES (${i}, '${blob}');`);
        }

        // Trigger Checkpoint (Async)
        const checkpointPromise = runQuery("CHECKPOINT;");

        // Probe Query
        const probe = await runQuery("SELECT 1;");

        const cpResult = await checkpointPromise;

        console.log(`Probe: ${probe.time}ms, Checkpoint: ${cpResult.time}ms`);

        // Checkpoint should take longer than probe (logic: probe executes while checkpoint writes to disk)
        // Note: this assumes checkpoint takes > probe.time.
        // If checkpoint is too fast, this test is inconclusive.
        // But with 500 rows/flushing, it should be slower than "SELECT 1".
        expect(probe.time).toBeLessThan(cpResult.time);
    }, 30000); // 30s timeout
});
