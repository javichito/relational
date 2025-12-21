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

describe('Scalability', () => {
    let server;

    afterEach(() => {
        if (server) server.kill();
    });

    // High timeout for bulk insert
    test('Should handle 5000 rows and persist correctly', async () => {
        // 1. Setup
        if (fs.existsSync(DATA_DIR)) fs.rmSync(DATA_DIR, { recursive: true, force: true });

        server = spawn(NODE_PATH, [SERVER_PATH], {
            env: { ...process.env, PORT: PORT.toString() },
            stdio: ['ignore', 'pipe', 'pipe']
        });
        await waitForServer();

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

        const snapshotPath = path.join(DATA_DIR, 'snapshot.wal');
        expect(fs.existsSync(snapshotPath)).toBe(true);

        // 4. Restart and Verify
        server.kill();
        server = null;
        await sleep(500);

        server = spawn(NODE_PATH, [SERVER_PATH], {
            env: { ...process.env, PORT: PORT.toString() },
            stdio: ['ignore', 'pipe', 'pipe']
        });
        await waitForServer();

        // Check first and last
        const firstResStr = await runQuery("SELECT id FROM scale_test WHERE id = 0;");
        const lastResStr = await runQuery("SELECT id FROM scale_test WHERE id = 4999;");

        const firstRes = JSON.parse(firstResStr);
        const lastRes = JSON.parse(lastResStr);

        expect(firstRes.rows[0][0]).toBe(0);
        expect(lastRes.rows[0][0]).toBe(4999);

    }, 120000); // 2 minutes timeout
});
