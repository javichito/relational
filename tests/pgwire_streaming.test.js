import { EventEmitter } from 'node:events';
import net from 'node:net';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { jest } from '@jest/globals';
import { writeWithBackpressure } from '../networking/pgwire/ProtocolHandler.js';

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

function buildParse(stmtName, sql, paramOids = []) {
    const nameBuf = Buffer.from(`${stmtName}\0`, 'utf8');
    const sqlBuf = Buffer.from(`${sql}\0`, 'utf8');
    const countBuf = Buffer.alloc(2 + paramOids.length * 4);
    countBuf.writeUInt16BE(paramOids.length, 0);
    paramOids.forEach((oid, idx) => countBuf.writeUInt32BE(oid, 2 + idx * 4));
    const payload = Buffer.concat([nameBuf, sqlBuf, countBuf]);
    const header = Buffer.alloc(5);
    header.write('P', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildBind(portalName, stmtName) {
    const parts = [
        Buffer.from(`${portalName}\0`, 'utf8'),
        Buffer.from(`${stmtName}\0`, 'utf8'),
        Buffer.alloc(6) // 0 param format codes, 0 param values, 0 result format codes
    ];
    const payload = Buffer.concat(parts);
    const header = Buffer.alloc(5);
    header.write('B', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildDescribe(typeChar, name) {
    const payload = Buffer.concat([Buffer.from(typeChar, 'ascii'), Buffer.from(`${name}\0`, 'utf8')]);
    const header = Buffer.alloc(5);
    header.write('D', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildExecute(portalName, maxRows = 0) {
    const nameBuf = Buffer.from(`${portalName}\0`, 'utf8');
    const maxBuf = Buffer.alloc(4);
    maxBuf.writeInt32BE(maxRows, 0);
    const payload = Buffer.concat([nameBuf, maxBuf]);
    const header = Buffer.alloc(5);
    header.write('E', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildSync() {
    const header = Buffer.alloc(5);
    header.write('S', 0, 1, 'ascii');
    header.writeUInt32BE(4, 1);
    return header;
}

class WireStreamParser {
    constructor() {
        this.buf = Buffer.alloc(0);
        this.messages = [];
    }

    push(chunk) {
        this.buf = Buffer.concat([this.buf, chunk]);
        while (this.buf.length >= 5) {
            const type = String.fromCharCode(this.buf[0]);
            const length = this.buf.readUInt32BE(1);
            if (this.buf.length < 1 + length) break;
            const payload = this.buf.subarray(5, 1 + length);
            this.buf = this.buf.subarray(1 + length);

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
                this.messages.push({ type, fields });
            } else if (type === 'D') {
                const colCount = payload.readInt16BE(0);
                const values = [];
                let p = 2;
                for (let i = 0; i < colCount; i++) {
                    const len = payload.readInt32BE(p);
                    p += 4;
                    values.push(len === -1 ? null : payload.toString('utf8', p, p + len));
                    if (len !== -1) p += len;
                }
                this.messages.push({ type, values });
            } else if (type === 'C') {
                const end = payload.indexOf(0);
                this.messages.push({ type, tag: payload.toString('utf8', 0, end === -1 ? payload.length : end) });
            } else if (type === 'Z') {
                this.messages.push({ type, txStatus: String.fromCharCode(payload[0]) });
            } else {
                this.messages.push({ type });
            }
        }
    }
}

function connectClient(port, sockOpts = {}) {
    return new Promise((resolve, reject) => {
        const sock = net.createConnection({ port, host: '127.0.0.1', ...sockOpts });
        const parser = new WireStreamParser();
        let ready = false;

        const client = {
            sock,
            getMessages: () => parser.messages,
            sendAndWaitReady: (frameBuf, timeoutMs = 15000) => {
                const startIdx = parser.messages.length;
                return new Promise((res, rej) => {
                    const check = () => {
                        const recent = parser.messages.slice(startIdx);
                        if (recent.some((m) => m.type === 'Z')) {
                            cleanup();
                            res(recent);
                        }
                    };
                    const onClose = () => {
                        cleanup();
                        res(parser.messages.slice(startIdx));
                    };
                    const timer = setTimeout(() => {
                        cleanup();
                        rej(new Error('Timed out waiting for ReadyForQuery'));
                    }, timeoutMs);
                    const cleanup = () => {
                        clearTimeout(timer);
                        sock.off('data', check);
                        sock.off('close', onClose);
                    };
                    sock.on('data', check);
                    sock.on('close', onClose);
                    sock.write(frameBuf);
                });
            },
            close: () => {
                if (!sock.destroyed) sock.end();
            }
        };

        sock.on('data', (chunk) => {
            parser.push(chunk);
            if (!ready && parser.messages.some((m) => m.type === 'Z')) {
                ready = true;
                resolve(client);
            }
        });
        sock.once('error', (err) => {
            if (!ready) reject(err);
        });
        sock.once('connect', () => {
            sock.write(buildStartupMessage());
        });
    });
}

describe('Streaming PgWire Delivery and Backpressure (#223)', () => {
    let tempDir;
    let shutdown;
    let dbManager;
    let PgWireServer;
    let server;
    let port;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-pgwire-stream-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        shutdown = engineMod.shutdown;
        dbManager = engineMod.getDatabaseManager();
        const srvMod = await import('../networking/pgwire/PgWireServer.js');
        PgWireServer = srvMod.PgWireServer;

        server = new PgWireServer(0, '127.0.0.1', 0);
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        port = server.server.address().port;

        const setup = await connectClient(port);
        await setup.sendAndWaitReady(
            buildSimpleQuery('CREATE TABLE stream_big (id INT PRIMARY KEY, big_num BIGINT, price NUMERIC, pad VARCHAR)')
        );

        const padStr = 'x'.repeat(550);
        for (let batch = 0; batch < 10; batch++) {
            const values = [];
            for (let k = 0; k < 250; k++) {
                const id = batch * 250 + k + 1;
                const big = 9007199254740000n + BigInt(id);
                const price = id % 10 === 0 ? 'NULL' : `${(id % 100) + 0.25}`;
                values.push(`(${id}, ${big}, ${price}, '${padStr}_${id}')`);
            }
            await setup.sendAndWaitReady(
                buildSimpleQuery(`INSERT INTO stream_big VALUES ${values.join(', ')}`)
            );
        }
        setup.close();
    });

    afterAll(async () => {
        if (server) {
            await server.drainAndClose(1000);
        }
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    test('writeWithBackpressure waits on drain, honors AbortSignal, rejects on close, and cleans up listeners', async () => {
        const mockSock = new EventEmitter();
        mockSock.destroyed = false;
        mockSock.write = jest.fn(() => false);

        const writePromise = writeWithBackpressure(mockSock, Buffer.from('abc'));
        expect(mockSock.listenerCount('drain')).toBe(1);
        expect(mockSock.listenerCount('close')).toBe(1);
        expect(mockSock.listenerCount('error')).toBe(1);

        let settled = false;
        writePromise.then(() => { settled = true; });
        await sleep(20);
        expect(settled).toBe(false);

        mockSock.emit('drain');
        await expect(writePromise).resolves.toBeUndefined();
        expect(mockSock.listenerCount('drain')).toBe(0);
        expect(mockSock.listenerCount('close')).toBe(0);
        expect(mockSock.listenerCount('error')).toBe(0);

        // AbortSignal interruption
        const ac = new AbortController();
        const abortedWrite = writeWithBackpressure(mockSock, Buffer.from('xyz'), ac.signal);
        ac.abort(new Error('canceled by query timeout'));
        await expect(abortedWrite).rejects.toThrow(/canceled by query timeout/);
        expect(mockSock.listenerCount('drain')).toBe(0);

        // Socket close rejection
        const closedWrite = writeWithBackpressure(mockSock, Buffer.from('zzz'));
        mockSock.emit('close');
        await expect(closedWrite).rejects.toThrow(/socket closed/);
        expect(mockSock.listenerCount('drain')).toBe(0);
    });

    test('streams Simple Query and Extended Query (full + PortalSuspended) with zero JSON.parse round-trip', async () => {
        const client = await connectClient(port);
        try {
            const parseSpy = jest.spyOn(JSON, 'parse');

            const simpleMsgs = await client.sendAndWaitReady(
                buildSimpleQuery('SELECT id, big_num, price FROM stream_big ORDER BY id')
            );
            const resultPayloadParses = parseSpy.mock.calls.filter(
                ([arg]) => typeof arg === 'string' && arg.startsWith('{"status":"ok"')
            );
            parseSpy.mockClear();

            expect(resultPayloadParses).toHaveLength(0);
            expect(simpleMsgs.some((m) => m.type === 'T')).toBe(true);
            const simpleRows = simpleMsgs.filter((m) => m.type === 'D');
            expect(simpleRows).toHaveLength(2500);
            expect(simpleRows[0].values).toEqual(['1', '9007199254740001', '1.25']);
            expect(simpleRows[9].values).toEqual(['10', '9007199254740010', null]);
            expect(simpleRows[2498].values).toEqual(['2499', '9007199254742499', '99.25']);
            expect(simpleRows[2499].values).toEqual(['2500', '9007199254742500', null]);
            expect(simpleMsgs.find((m) => m.type === 'C')?.tag).toBe('SELECT 2500');

            // Extended Query (maxRows = 0 streaming)
            const extBuf = Buffer.concat([
                buildParse('st_stream', 'SELECT id, big_num FROM stream_big ORDER BY id'),
                buildBind('p_stream', 'st_stream'),
                buildDescribe('P', 'p_stream'),
                buildExecute('p_stream', 0),
                buildSync()
            ]);
            const extMsgs = await client.sendAndWaitReady(extBuf);
            const extPayloadParses = parseSpy.mock.calls.filter(
                ([arg]) => typeof arg === 'string' && arg.startsWith('{"status":"ok"')
            );
            parseSpy.mockRestore();

            expect(extPayloadParses).toHaveLength(0);
            expect(extMsgs.filter((m) => m.type === 'T')).toHaveLength(1);
            const extRows = extMsgs.filter((m) => m.type === 'D');
            expect(extRows).toHaveLength(2500);
            expect(extRows[0].values).toEqual(['1', '9007199254740001']);
            expect(extMsgs.find((m) => m.type === 'C')?.tag).toBe('SELECT 2500');

            // Extended Query suspended portal (maxRows = 1000 batches)
            const bindMsg = Buffer.concat([
                buildParse('st_page', 'SELECT id FROM stream_big ORDER BY id'),
                buildBind('p_page', 'st_page'),
                buildExecute('p_page', 1000),
                buildSync()
            ]);
            const batch1 = await client.sendAndWaitReady(bindMsg);
            expect(batch1.filter((m) => m.type === 'D')).toHaveLength(1000);
            expect(batch1.some((m) => m.type === 's')).toBe(true); // PortalSuspended

            const batch2 = await client.sendAndWaitReady(Buffer.concat([buildExecute('p_page', 2000), buildSync()]));
            expect(batch2.filter((m) => m.type === 'D')).toHaveLength(1500);
            expect(batch2.find((m) => m.type === 'C')?.tag).toBe('SELECT 2500');
        } finally {
            client.close();
        }
    });

    test('handles TCP socket backpressure on slow readers and releases snapshot on mid-stream disconnect', async () => {
        const db = dbManager.getDatabase('relational');

        // 1. Slow reader pauses socket while receiving ~1.5MB response then resumes cleanly
        const slowClient = await connectClient(port, { highWaterMark: 1024 });
        try {
            const startIdx = slowClient.getMessages().length;
            const donePromise = new Promise((resolve, reject) => {
                const timer = setTimeout(() => reject(new Error('Timed out resuming slow reader')), 20000);
                const onData = () => {
                    const recent = slowClient.getMessages().slice(startIdx);
                    if (recent.some((m) => m.type === 'Z')) {
                        clearTimeout(timer);
                        slowClient.sock.off('data', onData);
                        resolve(recent);
                    }
                };
                slowClient.sock.on('data', onData);
            });

            slowClient.sock.pause();
            slowClient.sock.write(buildSimpleQuery('SELECT id, pad FROM stream_big ORDER BY id'));
            await sleep(80);
            slowClient.sock.resume();

            const msgs = await donePromise;
            const rows = msgs.filter((m) => m.type === 'D');
            expect(rows).toHaveLength(2500);
            expect(rows[0].values[0]).toBe('1');
            expect(rows[2499].values[0]).toBe('2500');
            expect(msgs.find((m) => m.type === 'C')?.tag).toBe('SELECT 2500');
        } finally {
            slowClient.close();
        }

        // 2. Mid-stream disconnect unwinds execution and releases pinned MVCC snapshot
        const abortClient = await connectClient(port, { highWaterMark: 512 });
        abortClient.sock.on('error', () => {});
        abortClient.sock.pause();
        abortClient.sock.write(buildSimpleQuery('SELECT id, pad FROM stream_big ORDER BY id'));
        await sleep(60);
        abortClient.sock.destroy();
        await sleep(100);
        expect(db.txManager.getActiveSnapshotCount()).toBe(0);
    });

    test('handles empty streaming result sets and pre-first-row errors without protocol corruption', async () => {
        const client = await connectClient(port);
        try {
            const emptyMsgs = await client.sendAndWaitReady(
                buildSimpleQuery('SELECT id FROM stream_big WHERE id < 0')
            );
            expect(emptyMsgs.some((m) => m.type === 'T')).toBe(true);
            expect(emptyMsgs.filter((m) => m.type === 'D')).toHaveLength(0);
            expect(emptyMsgs.find((m) => m.type === 'C')?.tag).toBe('SELECT 0');

            // Division by zero on row 1 before any row emits: no RowDescription or DataRow, clean 22012 error
            const errMsgs = await client.sendAndWaitReady(
                buildSimpleQuery('SELECT 1 / 0 FROM stream_big LIMIT 1')
            );
            expect(errMsgs.some((m) => m.type === 'T')).toBe(false);
            expect(errMsgs.some((m) => m.type === 'D')).toBe(false);
            expect(errMsgs.find((m) => m.type === 'E')?.fields.C).toBe('22012');

            // Connection remains clean and usable
            const okMsgs = await client.sendAndWaitReady(buildSimpleQuery('SELECT 99'));
            expect(okMsgs.find((m) => m.type === 'D')?.values).toEqual(['99']);
        } finally {
            client.close();
        }
    });
});
