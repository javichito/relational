import net from 'node:net';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { DEFAULT_SHUTDOWN_GRACE_MS, parseShutdownGraceMs } from '../utils/config.js';
import { ProtocolHandler } from '../networking/pgwire/ProtocolHandler.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function buildStartupMessage(params = { user: 'postgres', database: 'relational' }) {
    const parts = [];
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from([0]));
    const body = Buffer.concat(parts);
    const header = Buffer.alloc(8);
    header.writeUInt32BE(8 + body.length, 0);
    header.writeUInt32BE(196608, 4);
    return Buffer.concat([header, body]);
}

function buildSimpleQuery(sql) {
    const strBuf = Buffer.from(`${sql}\0`, 'utf8');
    const frame = Buffer.alloc(5 + strBuf.length);
    frame.write('Q', 0, 1, 'ascii');
    frame.writeUInt32BE(4 + strBuf.length, 1);
    strBuf.copy(frame, 5);
    return frame;
}

function parseMessages(buf) {
    const msgs = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        if (offset + 1 + length > buf.length) break;
        const payload = buf.subarray(offset + 5, offset + 1 + length);
        offset += 1 + length;

        if (type === 'E') {
            const fields = {};
            let p = 0;
            while (p < payload.length && payload[p] !== 0) {
                const key = String.fromCharCode(payload[p++]);
                const end = payload.indexOf(0, p);
                if (end === -1) break;
                fields[key] = payload.toString('utf8', p, end);
                p = end + 1;
            }
            msgs.push({ type, fields });
        } else if (type === 'C') {
            const end = payload.indexOf(0);
            msgs.push({ type, tag: payload.toString('utf8', 0, end === -1 ? payload.length : end) });
        } else if (type === 'Z') {
            msgs.push({ type, txStatus: String.fromCharCode(payload[0]) });
        } else {
            msgs.push({ type });
        }
    }
    return msgs;
}

function connectClient(port) {
    return new Promise((resolve, reject) => {
        const sock = net.createConnection({ port, host: '127.0.0.1' });
        const chunks = [];
        let readyResolved = false;

        const state = {
            sock,
            getMessages: () => parseMessages(Buffer.concat(chunks)),
            waitForMessage: (predicate, timeoutMs = 5000) => {
                return new Promise((res, rej) => {
                    const check = () => {
                        const match = state.getMessages().find(predicate);
                        if (match) {
                            cleanup();
                            res(match);
                        }
                    };
                    const onData = () => check();
                    const onClose = () => {
                        const match = state.getMessages().find(predicate);
                        cleanup();
                        if (match) res(match);
                        else rej(new Error('Socket closed before matching message arrived'));
                    };
                    const timer = setTimeout(() => {
                        cleanup();
                        rej(new Error('Timed out waiting for PgWire message'));
                    }, timeoutMs);
                    const cleanup = () => {
                        clearTimeout(timer);
                        sock.off('data', onData);
                        sock.off('close', onClose);
                    };
                    sock.on('data', onData);
                    sock.on('close', onClose);
                    check();
                });
            },
            waitForClose: (timeoutMs = 5000) => {
                return new Promise((res, rej) => {
                    if (sock.closed || sock.destroyed) {
                        res();
                        return;
                    }
                    const timer = setTimeout(() => {
                        rej(new Error('Timed out waiting for socket close'));
                    }, timeoutMs);
                    sock.once('close', () => {
                        clearTimeout(timer);
                        res();
                    });
                });
            }
        };

        sock.on('data', (chunk) => {
            chunks.push(chunk);
            if (!readyResolved && state.getMessages().some((m) => m.type === 'Z')) {
                readyResolved = true;
                resolve(state);
            }
        });
        sock.once('error', (err) => {
            if (!readyResolved) reject(err);
        });
        sock.once('connect', () => {
            sock.write(buildStartupMessage());
        });
    });
}

describe('Graceful Server Shutdown and Connection Draining (#225)', () => {
    let tempDir;
    let shutdown;
    let PgWireServer;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-graceful-shutdown-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        shutdown = engineMod.shutdown;
        const srvMod = await import('../networking/pgwire/PgWireServer.js');
        PgWireServer = srvMod.PgWireServer;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    test('validates SHUTDOWN_GRACE_MS parser boundaries', () => {
        expect(parseShutdownGraceMs(undefined)).toBe(DEFAULT_SHUTDOWN_GRACE_MS);
        expect(parseShutdownGraceMs('')).toBe(DEFAULT_SHUTDOWN_GRACE_MS);
        expect(parseShutdownGraceMs('0')).toBe(0);
        expect(parseShutdownGraceMs('2500')).toBe(2500);
        expect(() => parseShutdownGraceMs('-1')).toThrow(/SHUTDOWN_GRACE_MS/);
        expect(() => parseShutdownGraceMs('abc')).toThrow(/SHUTDOWN_GRACE_MS/);
        expect(() => parseShutdownGraceMs('2147483648')).toThrow(/SHUTDOWN_GRACE_MS/);
    });

    test('drains in-flight query while immediately terminating idle connections and rejecting new ones', async () => {
        const server = new PgWireServer(0, '127.0.0.1', 0);
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;

        const busyClient = await connectClient(port);
        const idleClient = await connectClient(port);

        // Start a 250ms in-flight query on busyClient while idleClient remains idle
        busyClient.sock.write(buildSimpleQuery('SELECT PG_SLEEP(0.25)'));
        await sleep(50);

        const drainPromise = server.drainAndClose(5000);

        // Idle client must receive FATAL 57P01 and close immediately
        const idleErr = await idleClient.waitForMessage((m) => m.type === 'E');
        expect(idleErr.fields.S).toBe('FATAL');
        expect(idleErr.fields.C).toBe('57P01');
        await idleClient.waitForClose();

        // New TCP connection attempts during drain must be rejected
        await expect(
            new Promise((resolve, reject) => {
                const probe = net.createConnection({ port, host: '127.0.0.1' });
                probe.once('connect', () => {
                    probe.destroy();
                    resolve('connected');
                });
                probe.once('error', reject);
            })
        ).rejects.toThrow(/ECONNREFUSED|ECONNRESET/);

        // In-flight query completes and delivers CommandComplete before closing
        const busyDone = await busyClient.waitForMessage((m) => m.type === 'C');
        expect(busyDone.tag).toBe('SELECT 1');

        const drainResult = await drainPromise;
        expect(drainResult.forced).toBe(0);
        await busyClient.waitForClose();
    });

    test('rejects new queries and startups during active shutdown with FATAL 57P01', () => {
        const writes = [];
        let ended = false;
        const fakeSocket = {
            destroyed: false,
            remoteAddress: '127.0.0.1',
            write: (buf) => writes.push(buf),
            end: () => {
                ended = true;
            },
            destroy: () => {
                fakeSocket.destroyed = true;
            },
            on: () => {}
        };
        const handler = new ProtocolHandler(
            fakeSocket,
            () => {
                throw new Error('onQueryHandler must not run after shutdown begins');
            },
            { transaction: null, searchPath: ['public'], currentDatabase: 'relational' }
        );
        handler.beginShutdown();

        // New Simple Query rejected with 57P01
        handler.handleMessage('Q', Buffer.from('SELECT 1\0', 'utf8'));
        const msgs = parseMessages(Buffer.concat(writes));
        expect(msgs[0].type).toBe('E');
        expect(msgs[0].fields.S).toBe('FATAL');
        expect(msgs[0].fields.C).toBe('57P01');
        expect(ended).toBe(true);

        // Concurrent startup completion rejected with 57P01
        writes.length = 0;
        handler.startupParams = { user: 'postgres' };
        expect(handler.completeStartup()).toBe(false);
        const startupMsgs = parseMessages(Buffer.concat(writes));
        expect(startupMsgs[0].type).toBe('E');
        expect(startupMsgs[0].fields.C).toBe('57P01');
    });

    test('forcefully terminates connections still busy after grace timeout expires', async () => {
        const server = new PgWireServer(0, '127.0.0.1', 0);
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;

        const slowClient = await connectClient(port);
        slowClient.sock.on('error', () => {});
        slowClient.sock.write(buildSimpleQuery('SELECT PG_SLEEP(0.6)'));
        await sleep(50);

        const startedAt = Date.now();
        const drainResult = await server.drainAndClose(150);
        const elapsedMs = Date.now() - startedAt;

        expect(drainResult.forced).toBe(1);
        expect(elapsedMs).toBeLessThan(500);

        const errMsg = await slowClient.waitForMessage((m) => m.type === 'E');
        expect(errMsg.fields.S).toBe('FATAL');
        expect(errMsg.fields.C).toBe('57P01');
        await slowClient.waitForClose();

        // Allow in-flight PG_SLEEP timer to finish before test suite tears down
        await sleep(550);
    });
});
