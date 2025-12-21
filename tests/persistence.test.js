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

describe('Persistence', () => {
    let server;

    afterEach(() => {
        if (server) server.kill();
    });

    test('Data should persist across restarts', async () => {
        // 1. Setup
        if (fs.existsSync(DATA_DIR)) fs.rmSync(DATA_DIR, { recursive: true, force: true });

        server = spawn(NODE_PATH, [SERVER_PATH], {
            env: { ...process.env, PORT: PORT.toString() },
            stdio: ['ignore', 'pipe', 'pipe']
        });
        await waitForServer();

        // 2. Insert Data
        await runQuery("CREATE TABLE persistence_test(id INTEGER, name STRING);");
        await runQuery("INSERT INTO persistence_test VALUES (1, 'Alice');");
        await runQuery("INSERT INTO persistence_test VALUES (2, 'Bob');");
        await runQuery("INSERT INTO persistence_test VALUES (3, 'Javier');");

        // 3. Restart Server
        server.kill();
        server = null;
        await sleep(500); // Wait for exit

        server = spawn(NODE_PATH, [SERVER_PATH], {
            env: { ...process.env, PORT: PORT.toString() },
            stdio: ['ignore', 'pipe', 'pipe']
        });
        await waitForServer();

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
