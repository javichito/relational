import { spawn } from 'child_process';
import net from 'net';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const SERVER_PATH = path.resolve(__dirname, '../index.js');
export const NODE_PATH = process.execPath;
export const PORT = 3003;
export const DATA_DIR = path.join(__dirname, '../data');

export function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

export class Client {
    constructor() {
        this.socket = new net.Socket();
        this.buffer = '';
    }

    connect() {
        return new Promise((resolve, reject) => {
            this.socket.connect(PORT, '127.0.0.1', () => resolve());
            this.socket.on('error', (err) => {
                reject(err);
            });
            this.socket.on('data', (data) => {
                this.buffer += data.toString();
                if (this.buffer.endsWith('\0')) {
                    const response = this.buffer.slice(0, -1);
                    this.buffer = '';
                    if (this.resolve) {
                        const res = this.resolve;
                        this.resolve = null;
                        res(JSON.parse(response));
                    }
                }
            });
        });
    }

    query(sql) {
        return new Promise((resolve, reject) => {
            this.resolve = resolve;
            this.socket.write(sql + '\0', (err) => {
                if (err) reject(err);
            });
        });
    }

    close() {
        this.socket.destroy();
    }
}

export async function waitForServer() {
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
        } catch {
            await sleep(200);
        }
    }
    throw new Error("Server failed to start");
}

export async function startServer(clean = false) {
    if (clean && fs.existsSync(DATA_DIR)) {
        for (let i = 0; i < 5; i++) {
            try {
                fs.rmSync(DATA_DIR, { recursive: true, force: true });
                break;
            } catch (err) {
                if (err.code === 'ENOTEMPTY' || err.code === 'EBUSY') {
                    if (i === 4) throw err;
                    await sleep(100);
                } else {
                    throw err;
                }
            }
        }
    }

    const server = spawn(NODE_PATH, [SERVER_PATH], {
        env: {
            ...process.env,
            ENABLE_LEGACY_TCP: 'true',
            PORT: PORT.toString(),
            PG_WIRE_PORT: process.env.PG_WIRE_PORT || '0'
        },
        stdio: ['ignore', 'pipe']
    });

    server.stdout.on('data', _d => { }); // consume stdout

    await waitForServer();
    return server;
}

export function stopServer(server) {
    if (server) server.kill();
}

// Single-shot query helper
export function runQuery(query) {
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
