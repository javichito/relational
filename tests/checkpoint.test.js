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
        let buffer = '';
        client.on('error', (err) => reject(err));
        client.connect(PORT, '127.0.0.1', () => {
            client.write(query + '\0');
        });
        client.on('data', (data) => {
            buffer += data.toString();
            if (buffer.endsWith('\0')) {
                resolve(buffer.slice(0, -1));
                client.destroy();
            }
        });
    });
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

async function waitForServer() {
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
            return;
        } catch (e) {
            await sleep(200);
        }
    }
    throw new Error("Server failed to start");
}

describe('Checkpoint', () => {
    let server;

    beforeEach(async () => {
        // We do manual cleanup/startup in tests because we might need restating?
        // Actually, the test involves restarting the server.
        // So we can have helper to start/stop.
    });

    afterEach(() => {
        if (server) server.kill();
    });

    test('Checkpoint should truncate WAL and create Snapshot', async () => {
        // 1. Setup
        if (fs.existsSync(DATA_DIR)) fs.rmSync(DATA_DIR, { recursive: true, force: true });

        server = spawn(NODE_PATH, [SERVER_PATH], {
            env: { ...process.env, PORT: PORT.toString() },
            stdio: ['ignore', 'pipe', 'pipe']
        });
        await waitForServer();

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
        server.kill();
        server = null;
        await sleep(500); // Wait for process exit

        server = spawn(NODE_PATH, [SERVER_PATH], {
            env: { ...process.env, PORT: PORT.toString() },
            stdio: ['ignore', 'pipe', 'pipe']
        });
        await waitForServer();

        const resultStr = await runQuery("SELECT COUNT(*) FROM checkpoint_test;");
        const result = JSON.parse(resultStr);
        // Expect 10 rows. Result format: {"status":"ok","rows":[[10]],"column_names":["..."]}
        // Aggregates return something like [[10]]
        // or just check if it contains "10"

        // Check content
        // "SELECT COUNT(*)" might return a row with count.
        // Let's assume the engine supports COUNT(*) correctly or we select * and count length.
        // Manual test checked: if (result.includes('[11]')) (it added one more row).
        // Here we have 10 rows.
        // Let's debug by selecting all.
        const allRowsStr = await runQuery("SELECT * FROM checkpoint_test;");
        const allRows = JSON.parse(allRowsStr);
        expect(allRows.rows.length).toBe(10);

    }, 20000);
});
