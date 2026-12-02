import { execFileSync, spawn } from 'node:child_process';
import { EventEmitter } from 'node:events';
import fs from 'node:fs/promises';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import tls from 'node:tls';
import { jest } from '@jest/globals';
import parseSql from '../parser/index.js';
import { AdminServer } from '../networking/http/AdminServer.js';
import { ReplicationHandler } from '../networking/pgwire/ReplicationHandler.js';
import {
    configureLogger,
    getDefaultMinDurationStatementMs,
    getLogger
} from '../utils/Logger.js';
import {
    parseLogConfig,
    parseTlsConfig,
    registerConfigReloader,
    reloadConfig
} from '../utils/config.js';
import {
    createSpillDir,
    sweepStaleSpillDirs
} from '../query-processor/physical-plan/SpillUtils.js';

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

function buildSslRequest() {
    const buf = Buffer.alloc(8);
    buf.writeUInt32BE(8, 0);
    buf.writeUInt32BE(80877103, 4);
    return buf;
}

function buildFrame(type, payload = Buffer.alloc(0)) {
    const header = Buffer.alloc(5);
    header.write(type, 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildSimpleQuery(sql) {
    return buildFrame('Q', Buffer.from(`${sql}\0`, 'utf8'));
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
            msgs.push({ type, values });
        } else if (type === 'C') {
            const end = payload.indexOf(0);
            msgs.push({ type, tag: payload.toString('utf8', 0, end === -1 ? payload.length : end) });
        } else if (type === 'Z') {
            msgs.push({ type, txStatus: String.fromCharCode(payload[0]) });
        } else {
            msgs.push({ type, payload });
        }
    }
    return { msgs, rest: buf.subarray(offset) };
}

function connectPgWire(port, user = 'postgres', database = 'relational') {
    return new Promise((resolve, reject) => {
        const sock = net.createConnection({ host: '127.0.0.1', port });
        let buf = Buffer.alloc(0);
        const msgs = [];
        let waiter = null;
        let ready = false;

        const check = () => {
            if (waiter && waiter.stopFn(msgs)) {
                const { resolve: res, timer } = waiter;
                waiter = null;
                clearTimeout(timer);
                res(msgs.splice(0, msgs.length));
            }
        };

        sock.on('data', (chunk) => {
            buf = Buffer.concat([buf, chunk]);
            const parsed = parseMessages(buf);
            buf = parsed.rest;
            msgs.push(...parsed.msgs);
            if (!ready && msgs.some((m) => m.type === 'Z')) {
                ready = true;
                msgs.length = 0;
                resolve(client);
                return;
            }
            if (!ready && msgs.some((m) => m.type === 'E')) {
                const err = msgs.find((m) => m.type === 'E');
                reject(new Error(`Startup error ${err.fields?.C}: ${err.fields?.M}`));
                return;
            }
            check();
        });

        sock.once('error', (err) => {
            if (!ready) reject(err);
        });

        sock.once('connect', () => {
            sock.write(buildStartupMessage({ user, database }));
        });

        const client = {
            sock,
            waitUntil: (stopFn, timeoutMs = 5000) => {
                if (stopFn(msgs)) {
                    return Promise.resolve(msgs.splice(0, msgs.length));
                }
                return new Promise((res, rej) => {
                    const timer = setTimeout(() => {
                        waiter = null;
                        rej(new Error(`Timeout waiting for PgWire messages (${msgs.map((m) => m.type).join(',')})`));
                    }, timeoutMs);
                    waiter = { stopFn, resolve: res, timer };
                });
            },
            query: (sql, timeoutMs = 5000) => {
                const p = client.waitUntil((m) => m.some((x) => x.type === 'Z'), timeoutMs);
                sock.write(buildSimpleQuery(sql));
                return p;
            },
            close: () => {
                if (waiter) {
                    clearTimeout(waiter.timer);
                    waiter = null;
                }
                if (!sock.destroyed) sock.destroy();
            }
        };
    });
}

function httpGet(port, urlPath, agent) {
    return new Promise((resolve, reject) => {
        const req = http.request({ host: '127.0.0.1', port, path: urlPath, method: 'GET', agent }, (res) => {
            const chunks = [];
            res.on('data', (c) => chunks.push(c));
            res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString('utf8') }));
        });
        req.on('error', reject);
        req.end();
    });
}

function spawnServerProcess(envOverrides = {}, extraArgs = []) {
    const child = spawn(process.execPath, [...extraArgs, path.resolve('index.js')], {
        env: {
            ...process.env,
            ENABLE_LEGACY_TCP: 'false',
            PG_AUTH_METHOD: 'trust',
            ...envOverrides
        },
        stdio: ['ignore', 'pipe', 'pipe']
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => { stdout += d.toString('utf8'); });
    child.stderr.on('data', (d) => { stderr += d.toString('utf8'); });

    const waitForExit = (timeoutMs = 10_000) => new Promise((resolve, reject) => {
        if (child.exitCode !== null || child.signalCode !== null) {
            resolve({ code: child.exitCode, signal: child.signalCode, stdout, stderr });
            return;
        }
        const timer = setTimeout(() => {
            child.kill('SIGKILL');
            reject(new Error(`Timed out waiting for child exit\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`));
        }, timeoutMs);
        child.once('exit', (code, signal) => {
            clearTimeout(timer);
            resolve({ code, signal, stdout, stderr });
        });
    });

    const waitForOutput = (regex, timeoutMs = 10_000) => new Promise((resolve, reject) => {
        const check = () => {
            const combined = `${stdout}\n${stderr}`;
            const match = regex.exec(combined);
            if (match) {
                cleanup();
                resolve(match);
            }
        };
        const timer = setTimeout(() => {
            cleanup();
            reject(new Error(`Timed out waiting for ${regex}\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`));
        }, timeoutMs);
        const onExit = (code) => {
            cleanup();
            reject(new Error(`Child exited (${code}) before matching ${regex}\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`));
        };
        const cleanup = () => {
            clearTimeout(timer);
            child.stdout.off('data', check);
            child.stderr.off('data', check);
            child.off('exit', onExit);
        };
        child.stdout.on('data', check);
        child.stderr.on('data', check);
        child.once('exit', onExit);
        check();
    });

    return {
        child,
        getStdout: () => stdout,
        getStderr: () => stderr,
        waitForExit,
        waitForOutput
    };
}

describe('Operational Hardening (#272)', () => {
    let tempDir;
    let prevDataDir;
    let executeSql;
    let getDatabaseManager;
    let shutdown;
    let PgWireServer;
    let ProtocolHandler;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-ops-hardening-'));
        prevDataDir = process.env.DATA_DIR;
        process.env.DATA_DIR = path.join(tempDir, 'inproc-data');

        const engineMod = await import('../execution-engine/index.js');
        executeSql = engineMod.default;
        getDatabaseManager = engineMod.getDatabaseManager;
        shutdown = engineMod.shutdown;

        const srvMod = await import('../networking/pgwire/PgWireServer.js');
        PgWireServer = srvMod.PgWireServer;
        const protoMod = await import('../networking/pgwire/ProtocolHandler.js');
        ProtocolHandler = protoMod.ProtocolHandler;
    });

    afterAll(async () => {
        registerConfigReloader(null);
        configureLogger({ level: 'info', format: 'text', minDurationStatementMs: -1, sink: null });
        if (shutdown) {
            await shutdown().catch(() => {});
        }
        if (prevDataDir === undefined) {
            delete process.env.DATA_DIR;
        } else {
            process.env.DATA_DIR = prevDataDir;
        }
        if (tempDir) {
            await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
        }
    });

    test('PgWireServer.start() awaits listening vs EADDRINUSE and index.js exits non-zero without marking ready', async () => {
        // 1. In-process PgWireServer.start() rejects on EADDRINUSE
        const blocker = net.createServer();
        await new Promise((resolve) => blocker.listen(0, '127.0.0.1', resolve));
        const occupiedPort = blocker.address().port;

        try {
            const conflictingServer = new PgWireServer(occupiedPort, '127.0.0.1', 0, { method: 'trust' });
            await expect(conflictingServer.start()).rejects.toMatchObject({ code: 'EADDRINUSE' });

            // 2. index.js child process exits non-zero when PG_WIRE_PORT is occupied
            const badDataDir = path.join(tempDir, 'child-eaddrinuse-data');
            const badProc = spawnServerProcess({
                DATA_DIR: badDataDir,
                PG_WIRE_PORT: String(occupiedPort),
                METRICS_PORT: '0',
                LOG_FORMAT: 'json'
            });
            const exitRes = await badProc.waitForExit(10_000);
            expect(exitRes.code).not.toBe(0);
            expect(`${exitRes.stdout}\n${exitRes.stderr}`).toContain('EADDRINUSE');
            // postmaster.pid must be cleaned up cleanly on startup failure
            await expect(fs.access(path.join(badDataDir, 'postmaster.pid'))).rejects.toMatchObject({ code: 'ENOENT' });
        } finally {
            await new Promise((resolve) => blocker.close(resolve));
        }

        // 3. index.js child process only becomes ready after PgWire is listening
        const goodDataDir = path.join(tempDir, 'child-ready-data');
        const goodProc = spawnServerProcess({
            DATA_DIR: goodDataDir,
            PG_WIRE_PORT: '0',
            METRICS_PORT: '0',
            LOG_FORMAT: 'json'
        });
        try {
            const pgMatch = await goodProc.waitForOutput(/"msg":"PgWire server listening".*?"port":(\d+)/);
            const adminMatch = await goodProc.waitForOutput(/"msg":"HTTP observability server listening".*?"port":(\d+)/);
            const pgPort = Number(pgMatch[1]);
            const adminPort = Number(adminMatch[1]);

            const readyRes = await httpGet(adminPort, '/readyz');
            expect(readyRes.status).toBe(200);
            expect(JSON.parse(readyRes.body).status).toBe('ready');

            const client = await connectPgWire(pgPort);
            try {
                const res = await client.query('SELECT 123');
                expect(res.find((m) => m.type === 'D')?.values).toEqual(['123']);
            } finally {
                client.close();
            }

            goodProc.child.kill('SIGTERM');
            const cleanExit = await goodProc.waitForExit(10_000);
            expect(cleanExit.code).toBe(0);
        } finally {
            if (goodProc.child.exitCode === null) {
                goodProc.child.kill('SIGKILL');
                await goodProc.waitForExit(5000).catch(() => {});
            }
        }
    });

    test('index.js uncaughtException handler logs structured error, flushes storage, and exits non-zero', async () => {
        const crashDataDir = path.join(tempDir, 'child-crash-data');
        const preloadPath = path.join(tempDir, 'trigger-crash.mjs');
        await fs.writeFile(preloadPath, `
            process.on('SIGUSR2', () => {
                setTimeout(() => {
                    throw new Error('simulated fatal uncaught error');
                }, 10);
            });
        `, 'utf8');

        const proc = spawnServerProcess(
            {
                DATA_DIR: crashDataDir,
                PG_WIRE_PORT: '0',
                METRICS_PORT: '0',
                LOG_FORMAT: 'json'
            },
            ['--import', preloadPath]
        );
        try {
            await proc.waitForOutput(/"msg":"PgWire server listening"/);
            proc.child.kill('SIGUSR2');
            const exitRes = await proc.waitForExit(10_000);
            expect(exitRes.code).toBe(1);
            expect(exitRes.stderr).toContain('Fatal uncaughtException');
            expect(exitRes.stderr).toContain('simulated fatal uncaught error');
            await expect(fs.access(path.join(crashDataDir, 'postmaster.pid'))).rejects.toMatchObject({ code: 'ENOENT' });
        } finally {
            if (proc.child.exitCode === null) {
                proc.child.kill('SIGKILL');
                await proc.waitForExit(5000).catch(() => {});
            }
        }
    });

    test('AdminServer configures HTTP timeouts and closes keep-alive sockets immediately on close()', async () => {
        const admin = new AdminServer({
            port: 0,
            host: '127.0.0.1',
            databaseManager: getDatabaseManager()
        });
        const { port } = await admin.start();
        const agent = new http.Agent({ keepAlive: true, maxSockets: 4 });
        try {
            expect(admin.server.requestTimeout).toBeGreaterThan(0);
            expect(admin.server.headersTimeout).toBeGreaterThan(0);
            expect(admin.server.keepAliveTimeout).toBeGreaterThan(0);

            const res = await httpGet(port, '/metrics', agent);
            expect(res.status).toBe(200);

            const t0 = Date.now();
            await admin.close();
            expect(Date.now() - t0).toBeLessThan(1000);
        } finally {
            agent.destroy();
            await admin.close().catch(() => {});
        }
    });

    test('PgWireServer.drainAndClose aborts activeQueryController on forced timeout and stops replicationHandler', async () => {
        const server = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' });
        const { port } = await server.start();

        const slowClient = await connectPgWire(port);
        slowClient.sock.on('error', () => {});
        slowClient.sock.write(buildSimpleQuery('SELECT PG_SLEEP(5)'));
        await sleep(60);

        const activeConn = [...server.activeConnections].find((c) => c.handler?.isBusy());
        expect(activeConn).toBeDefined();
        const controller = activeConn.session.activeQueryController;
        expect(controller).toBeDefined();
        expect(controller.signal.aborted).toBe(false);

        const t0 = Date.now();
        const drainRes = await server.drainAndClose(80);
        expect(drainRes.forced).toBe(1);
        expect(Date.now() - t0).toBeLessThan(1000);
        expect(controller.signal.aborted).toBe(true);
        slowClient.close();

        // Also verify terminateForShutdown stops active replicationHandler
        const fakeReplSock = new EventEmitter();
        fakeReplSock.destroyed = false;
        fakeReplSock.writableEnded = false;
        fakeReplSock.write = jest.fn(() => true);
        fakeReplSock.end = jest.fn(() => { fakeReplSock.writableEnded = true; });
        fakeReplSock.destroy = jest.fn(() => { fakeReplSock.destroyed = true; });
        const replSession = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
        const replProto = new ProtocolHandler(fakeReplSock, () => {}, replSession);
        const stopSpy = jest.fn();
        replProto.replicationHandler = { stop: stopSpy, streaming: true };
        replProto.terminateForShutdown(true);
        expect(stopSpy).toHaveBeenCalledTimes(1);
    });

    test('non-streamed ProtocolHandler paths respect writeWithBackpressure and pause/resume socket flow control', async () => {
        const writes = [];
        let allowDrain = false;
        const mockSock = new EventEmitter();
        mockSock.destroyed = false;
        mockSock.writableEnded = false;
        mockSock.pause = jest.fn();
        mockSock.resume = jest.fn();
        mockSock.write = jest.fn((buf) => {
            writes.push(buf);
            return allowDrain;
        });
        mockSock.end = jest.fn();
        mockSock.destroy = jest.fn(() => { mockSock.destroyed = true; });

        const session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
        const handler = new ProtocolHandler(mockSock, (_q, cb) => {
            setTimeout(() => {
                cb(null, {
                    column_names: ['id'],
                    column_types: ['INTEGER'],
                    rows: [[1], [2], [3]],
                    command: 'SELECT 3'
                });
            }, 10);
        }, session);

        // Complete startup while writes return true
        allowDrain = true;
        mockSock.emit('data', buildStartupMessage());
        writes.length = 0;

        // Now force backpressure (socket.write returns false)
        allowDrain = false;
        mockSock.emit('data', buildSimpleQuery('SELECT id FROM t'));
        expect(mockSock.pause).toHaveBeenCalledTimes(1);

        await sleep(30);
        // Only RowDescription has been written so far; waiting for drain before writing DataRow 1
        expect(writes.length).toBe(1);
        expect(String.fromCharCode(writes[0][0])).toBe('T');

        // Emit drain for each frame one-by-one: T -> D1 -> D2 -> D3 -> C -> Z
        for (let step = 0; step < 6; step++) {
            mockSock.emit('drain');
            await sleep(5);
        }
        expect(writes.length).toBe(6);
        expect(String.fromCharCode(writes[1][0])).toBe('D');
        expect(String.fromCharCode(writes[4][0])).toBe('C');
        expect(String.fromCharCode(writes[5][0])).toBe('Z');
        expect(mockSock.resume).toHaveBeenCalledTimes(1);

        // Verify sendExecuteResult & _emitPortalBatch also yield on 'drain'
        writes.length = 0;
        const portal = {
            resultFields: null,
            resultFormatCodes: [],
            pendingRows: null,
            pendingTag: null,
            pendingFields: null,
            completed: false
        };
        const execPromise = handler.sendExecuteResult({
            column_names: ['id'],
            column_types: ['INTEGER'],
            rows: [[10], [20], [30]],
            command: 'SELECT 3'
        }, portal, 2);
        await sleep(10);
        expect(writes.length).toBe(1); // D(10) waiting for drain
        mockSock.emit('drain');
        await sleep(5);
        mockSock.emit('drain');
        await sleep(5);
        mockSock.emit('drain');
        await execPromise;
        expect(writes.map((b) => String.fromCharCode(b[0]))).toEqual(['D', 'D', 's']);

        writes.length = 0;
        const batchPromise = handler._emitPortalBatch(portal, 2);
        await sleep(10);
        expect(writes.length).toBe(1); // D(30) waiting for drain
        mockSock.emit('drain');
        await sleep(5);
        mockSock.emit('drain');
        await batchPromise;
        expect(writes.map((b) => String.fromCharCode(b[0]))).toEqual(['D', 'C']);

        // Test COPY IN high-water pause & low-water resume
        const copySock = new EventEmitter();
        copySock.destroyed = false;
        copySock.writableEnded = false;
        copySock.pause = jest.fn();
        copySock.resume = jest.fn();
        copySock.write = jest.fn(() => true);
        copySock.end = jest.fn();
        copySock.destroy = jest.fn(() => { copySock.destroyed = true; });

        const copyHandler = new ProtocolHandler(
            copySock,
            () => {},
            { transaction: null, searchPath: ['public'], currentDatabase: 'relational' },
            null,
            null,
            { copyInHighWaterFrames: 3, copyInLowWaterFrames: 1 }
        );
        const copyCb = copyHandler._createCopyCallbacks();
        const copyIn = copyCb.beginCopyIn(1);
        await sleep(10);

        copyHandler._handleCopyInFrame('d', Buffer.from('1\n'));
        copyHandler._handleCopyInFrame('d', Buffer.from('2\n'));
        expect(copySock.pause).not.toHaveBeenCalled();
        copyHandler._handleCopyInFrame('d', Buffer.from('3\n'));
        expect(copySock.pause).toHaveBeenCalledTimes(1);

        copyHandler._handleCopyInFrame('c', Buffer.alloc(0));
        const receivedChunks = [];
        for await (const chunk of copyIn.chunks) {
            receivedChunks.push(chunk.toString('utf8'));
        }
        copyIn.finishDrain();
        expect(receivedChunks).toEqual(['1\n', '2\n', '3\n']);
        expect(copySock.resume).toHaveBeenCalled();
    });

    test('COPY FROM STDIN streams incremental batches in transactions and preserves atomicity over spill threshold', async () => {
        const server = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' });
        const { port } = await server.start();
        const client = await connectPgWire(port);

        try {
            await client.query('CREATE TABLE copy_stream_tbl (id INT PRIMARY KEY, val INT CHECK (val >= 0))');

            // 1. Transactional COPY > 500 rows (1100 rows) flushes batches incrementally and commits cleanly
            await client.query('BEGIN');
            client.sock.write(buildSimpleQuery('COPY copy_stream_tbl FROM STDIN'));
            const copyInResp = await client.waitUntil((m) => m.some((x) => x.type === 'G'));
            expect(copyInResp.some((m) => m.type === 'G')).toBe(true);

            let chunk = '';
            for (let i = 1; i <= 1100; i++) {
                chunk += `${i}\t${i * 10}\n`;
                if (i % 250 === 0) {
                    client.sock.write(buildFrame('d', Buffer.from(chunk, 'utf8')));
                    chunk = '';
                }
            }
            if (chunk) {
                client.sock.write(buildFrame('d', Buffer.from(chunk, 'utf8')));
            }
            client.sock.write(buildFrame('c'));
            const copyDone = await client.waitUntil((m) => m.some((x) => x.type === 'Z'));
            expect(copyDone.find((m) => m.type === 'C')?.tag).toBe('COPY 1100');
            await client.query('COMMIT');

            const countRes = await client.query('SELECT COUNT(*) FROM copy_stream_tbl');
            expect(countRes.find((m) => m.type === 'D')?.values).toEqual(['1100']);

            // 2. Autocommit COPY > 2000 rows spills to disk and aborts atomically on CHECK failure at row 2050
            client.sock.write(buildSimpleQuery('COPY copy_stream_tbl FROM STDIN'));
            await client.waitUntil((m) => m.some((x) => x.type === 'G'));

            let badChunk = '';
            for (let i = 2001; i <= 4050; i++) {
                const val = i === 4050 ? -5 : i;
                badChunk += `${i}\t${val}\n`;
                if (i % 500 === 0) {
                    client.sock.write(buildFrame('d', Buffer.from(badChunk, 'utf8')));
                    badChunk = '';
                }
            }
            if (badChunk) {
                client.sock.write(buildFrame('d', Buffer.from(badChunk, 'utf8')));
            }
            client.sock.write(buildFrame('c'));
            const errDone = await client.waitUntil((m) => m.some((x) => x.type === 'Z'));
            expect(errDone.find((m) => m.type === 'E')?.fields?.C).toBe('23514');

            const countAfterFail = await client.query('SELECT COUNT(*) FROM copy_stream_tbl');
            expect(countAfterFail.find((m) => m.type === 'D')?.values).toEqual(['1100']);

            // 3. Autocommit COPY > 2000 valid rows commits all rows atomically via spill path
            client.sock.write(buildSimpleQuery('COPY copy_stream_tbl FROM STDIN'));
            await client.waitUntil((m) => m.some((x) => x.type === 'G'));
            let okChunk = '';
            for (let i = 2001; i <= 4100; i++) {
                okChunk += `${i}\t${i}\n`;
                if (i % 500 === 0) {
                    client.sock.write(buildFrame('d', Buffer.from(okChunk, 'utf8')));
                    okChunk = '';
                }
            }
            if (okChunk) {
                client.sock.write(buildFrame('d', Buffer.from(okChunk, 'utf8')));
            }
            client.sock.write(buildFrame('c'));
            const okDone = await client.waitUntil((m) => m.some((x) => x.type === 'Z'));
            expect(okDone.find((m) => m.type === 'C')?.tag).toBe('COPY 2100');

            const countAfterOk = await client.query('SELECT COUNT(*) FROM copy_stream_tbl');
            expect(countAfterOk.find((m) => m.type === 'D')?.values).toEqual(['3200']);

            await client.query('DROP TABLE copy_stream_tbl');
        } finally {
            client.close();
            await server.drainAndClose(1000);
        }
    });

    test('ReplicationHandler bounds bufferedLive during catch-up and closes slow stream with 53300', async () => {
        const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
        try {
            const writes = [];
            const mockSock = new EventEmitter();
            mockSock.destroyed = false;
            mockSock.write = jest.fn((buf) => {
                writes.push(buf);
                return true;
            });
            mockSock.destroy = jest.fn(() => {
                mockSock.destroyed = true;
            });

            let subscriber = null;
            const fakeReplMgr = {
                registerStandby: jest.fn(),
                unregisterStandby: jest.fn(),
                updateStandbyProgress: jest.fn(),
                getTimeline: () => 1,
                getFlushedLsn: () => 10n,
                replicationLog: {
                    getEarliestAvailableLsn: () => 0n,
                    subscribe: (fn) => {
                        subscriber = fn;
                        return () => { subscriber = null; };
                    },
                    async *readFrom() {
                        // Emit 3 live frames while historical read is still catching up (limit = 2)
                        subscriber?.({ lsn: 11n, rawFrame: Buffer.alloc(64, 1) });
                        subscriber?.({ lsn: 12n, rawFrame: Buffer.alloc(64, 2) });
                        subscriber?.({ lsn: 13n, rawFrame: Buffer.alloc(64, 3) });
                        yield { lsn: 1n, rawFrame: Buffer.alloc(16, 0) };
                    }
                }
            };

            const replHandler = new ReplicationHandler({
                socket: mockSock,
                databaseManager: { replicationManager: fakeReplMgr },
                writeWithBackpressure: async (sock, buf) => {
                    sock.write(buf);
                },
                maxCatchupBufferFrames: 2,
                maxCatchupBufferBytes: 1024
            });

            await replHandler.handleQuery('START_REPLICATION PHYSICAL 0/0');

            expect(replHandler.stopped).toBe(true);
            expect(mockSock.destroy).toHaveBeenCalledTimes(1);
            expect(fakeReplMgr.unregisterStandby).toHaveBeenCalled();

            const allParsed = parseMessages(Buffer.concat(writes)).msgs;
            const errMsg = allParsed.find((m) => m.type === 'E');
            expect(errMsg).toBeDefined();
            expect(errMsg.fields.C).toBe('53300');
            expect(errMsg.fields.M).toMatch(/catch-up buffer exceeded/i);
        } finally {
            errSpy.mockRestore();
        }
    });

    test('reloadConfig / SIGHUP / pg_reload_conf() rotate TLS certs and update log level, slow threshold, and max_connections', async () => {
        const certDir = path.join(tempDir, 'certs-reload');
        await fs.mkdir(certDir, { recursive: true });
        const certA = path.join(certDir, 'serverA.crt');
        const keyA = path.join(certDir, 'serverA.key');
        const certB = path.join(certDir, 'serverB.crt');
        const keyB = path.join(certDir, 'serverB.key');

        execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
            '-keyout', keyA, '-out', certA, '-days', '2', '-subj', '/CN=cert-alpha'], { stdio: 'pipe' });
        execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
            '-keyout', keyB, '-out', certB, '-days', '2', '-subj', '/CN=cert-beta'], { stdio: 'pipe' });

        // 1. In-process TLS rotation + PG_MAX_CONNECTIONS + LOG_LEVEL + pg_reload_conf()
        const activeCert = path.join(certDir, 'active.crt');
        const activeKey = path.join(certDir, 'active.key');
        await fs.copyFile(certA, activeCert);
        await fs.copyFile(keyA, activeKey);

        const tlsEnv = {
            PG_SSL_MODE: 'require',
            PG_SSL_CERT: activeCert,
            PG_SSL_KEY: activeKey,
            LOG_LEVEL: 'info',
            LOG_MIN_DURATION_STATEMENT: '-1',
            PG_MAX_CONNECTIONS: '10'
        };
        const srv = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' }, parseTlsConfig(tlsEnv), {
            maxConnections: 10
        });
        const { port } = await srv.start();

        registerConfigReloader(() => {
            const logCfg = parseLogConfig(tlsEnv);
            srv.reloadTlsConfig(parseTlsConfig(tlsEnv));
            srv.setMaxConnections(tlsEnv.PG_MAX_CONNECTIONS);
            configureLogger({
                level: logCfg.level,
                format: logCfg.format,
                minDurationStatementMs: logCfg.minDurationStatementMs
            });
            return true;
        });

        const getServerCn = async () => {
            const raw = net.connect({ host: '127.0.0.1', port });
            await new Promise((r) => raw.once('connect', r));
            await new Promise((r) => {
                raw.once('data', (b) => {
                    expect(b.toString('ascii', 0, 1)).toBe('S');
                    r();
                });
                raw.write(buildSslRequest());
            });
            const tlsSock = tls.connect({ socket: raw, rejectUnauthorized: false });
            await new Promise((r) => tlsSock.once('secureConnect', r));
            const cn = tlsSock.getPeerCertificate().subject?.CN;
            tlsSock.destroy();
            return cn;
        };

        try {
            expect(await getServerCn()).toBe('cert-alpha');

            // Rotate cert on disk + update env settings, then trigger SELECT pg_reload_conf()
            await fs.copyFile(certB, activeCert);
            await fs.copyFile(keyB, activeKey);
            tlsEnv.LOG_LEVEL = 'debug';
            tlsEnv.LOG_MIN_DURATION_STATEMENT = '25';
            tlsEnv.PG_MAX_CONNECTIONS = '2';

            const superRes = await executeSql(parseSql('SELECT pg_reload_conf()'), {
                user: 'postgres',
                searchPath: ['public'],
                currentDatabase: 'relational'
            });
            expect(JSON.parse(superRes.slice(0, -1)).rows).toEqual([[true]]);
            expect(getLogger().level).toBe('debug');
            expect(getDefaultMinDurationStatementMs()).toBe(25);
            expect(srv.maxConnections).toBe(2);
            expect(await getServerCn()).toBe('cert-beta');

            // Corrupt cert on disk -> pg_reload_conf() catches error, returns false, preserves cert-beta
            const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
            try {
                await fs.writeFile(activeCert, 'not-a-valid-pem', 'utf8');
                const badRes = await executeSql(parseSql('SELECT pg_reload_conf()'), {
                    user: 'postgres',
                    searchPath: ['public'],
                    currentDatabase: 'relational'
                });
                expect(JSON.parse(badRes.slice(0, -1)).rows).toEqual([[false]]);
                expect(await getServerCn()).toBe('cert-beta');
            } finally {
                errSpy.mockRestore();
            }

            // Non-superuser calling pg_reload_conf() fails with SQLSTATE 42501
            await executeSql(parseSql('CREATE ROLE reload_unpriv LOGIN'), {
                user: 'postgres',
                searchPath: ['public'],
                currentDatabase: 'relational'
            });
            await expect(executeSql(parseSql('SELECT pg_reload_conf()'), {
                user: 'reload_unpriv',
                searchPath: ['public'],
                currentDatabase: 'relational'
            })).rejects.toMatchObject({ sqlState: '42501' });
        } finally {
            registerConfigReloader(null);
            configureLogger({ level: 'info', format: 'text', minDurationStatementMs: -1, sink: null });
            await srv.drainAndClose(1000);
        }

        // 2. End-to-end SIGHUP on spawned node index.js process
        const hupDataDir = path.join(tempDir, 'child-sighup-data');
        const hupCert = path.join(certDir, 'hup.crt');
        const hupKey = path.join(certDir, 'hup.key');
        await fs.copyFile(certA, hupCert);
        await fs.copyFile(keyA, hupKey);

        const hupProc = spawnServerProcess({
            DATA_DIR: hupDataDir,
            PG_WIRE_PORT: '0',
            METRICS_PORT: '0',
            LOG_FORMAT: 'json',
            LOG_LEVEL: 'info',
            PG_SSL_MODE: 'prefer',
            PG_SSL_CERT: hupCert,
            PG_SSL_KEY: hupKey
        });
        try {
            await hupProc.waitForOutput(/"msg":"PgWire server listening"/);
            await fs.copyFile(certB, hupCert);
            await fs.copyFile(keyB, hupKey);
            hupProc.child.kill('SIGHUP');
            await hupProc.waitForOutput(/"msg":"Server configuration reloaded"/);
            hupProc.child.kill('SIGTERM');
            const exitRes = await hupProc.waitForExit(10_000);
            expect(exitRes.code).toBe(0);
        } finally {
            if (hupProc.child.exitCode === null) {
                hupProc.child.kill('SIGKILL');
                await hupProc.waitForExit(5000).catch(() => {});
            }
        }
    });

    test('sweepStaleSpillDirs removes dead-PID and aged spill dirs while preserving live process spill dirs', async () => {
        const spillBase = path.join(tempDir, 'spill-sweep-base');
        await fs.mkdir(spillBase, { recursive: true });

        // 1. Live sibling PID dir (with .owner.json) -> preserved
        const liveDir = await createSpillDir('sort', spillBase);
        await fs.writeFile(path.join(liveDir, '.owner.json'), JSON.stringify({ pid: process.pid + 1000, createdAt: Date.now() }));

        // 2. Dead PID dir (with .owner.json) -> swept immediately
        const deadDir = await createSpillDir('hashjoin', spillBase);
        await fs.writeFile(path.join(deadDir, '.owner.json'), JSON.stringify({ pid: 999999, createdAt: Date.now() }));

        // 3. Unmarked recent dir -> preserved
        const freshUnmarked = await fs.mkdtemp(path.join(spillBase, 'relational-agg-'));

        // 4. Unmarked aged dir -> swept
        const oldUnmarked = await fs.mkdtemp(path.join(spillBase, 'relational-mergejoin-'));
        const pastTime = new Date(Date.now() - 2 * 60 * 60 * 1000);
        await fs.utimes(oldUnmarked, pastTime, pastTime);

        // 5. Non-relational temp dir -> untouched
        const unrelatedDir = await fs.mkdtemp(path.join(spillBase, 'other-tool-'));

        const removed = await sweepStaleSpillDirs({
            baseDir: spillBase,
            maxAgeMs: 60 * 60 * 1000,
            isPidAlive: (pid) => pid !== 999999
        });

        expect(removed).toContain(deadDir);
        expect(removed).toContain(oldUnmarked);
        expect(removed).not.toContain(liveDir);
        expect(removed).not.toContain(freshUnmarked);
        expect(removed).not.toContain(unrelatedDir);

        await expect(fs.access(liveDir)).resolves.toBeUndefined();
        await expect(fs.access(freshUnmarked)).resolves.toBeUndefined();
        await expect(fs.access(unrelatedDir)).resolves.toBeUndefined();
        await expect(fs.access(deadDir)).rejects.toMatchObject({ code: 'ENOENT' });
        await expect(fs.access(oldUnmarked)).rejects.toMatchObject({ code: 'ENOENT' });

        // Sanity check reloadConfig helper with explicit env
        expect(reloadConfig({ LOG_LEVEL: 'info', LOG_FORMAT: 'text', LOG_MIN_DURATION_STATEMENT: '-1' })).toBe(true);
    });
});
