import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { jest } from '@jest/globals';
import { AuthRateLimiter } from '../networking/pgwire/AuthRateLimiter.js';
import {
    parseAuthRateLimitConfig,
    parseHandshakeTimeoutMs,
    parseMaxConnections,
    parseMaxRecvBufferBytes
} from '../utils/config.js';
import parseSql from '../parser/index.js';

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

function buildSaslInitialResponse(mechanism, clientFirstMessage) {
    const mechBuf = Buffer.from(`${mechanism}\0`, 'utf8');
    const dataBuf = Buffer.from(clientFirstMessage, 'utf8');
    const lenBuf = Buffer.alloc(4);
    lenBuf.writeInt32BE(dataBuf.length, 0);
    const payload = Buffer.concat([mechBuf, lenBuf, dataBuf]);
    const header = Buffer.alloc(5);
    header.write('p', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildSaslResponse(clientFinalMessage) {
    const dataBuf = Buffer.from(clientFinalMessage, 'utf8');
    const header = Buffer.alloc(5);
    header.write('p', 0, 1, 'ascii');
    header.writeUInt32BE(4 + dataBuf.length, 1);
    return Buffer.concat([header, dataBuf]);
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

        if (type === 'R') {
            const authType = payload.readUInt32BE(0);
            const msg = { type, authType };
            if (authType === 11 || authType === 12) {
                msg.data = payload.subarray(4).toString('utf8');
            }
            msgs.push(msg);
        } else if (type === 'E') {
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
        } else if (type === 'Z') {
            msgs.push({ type, txStatus: String.fromCharCode(payload[0]) });
        } else {
            msgs.push({ type });
        }
    }
    return { msgs, rest: buf.subarray(offset) };
}

function sendAndCollect(socket, data, stopPredicate) {
    return new Promise((resolve, reject) => {
        let acc = Buffer.alloc(0);
        const collected = [];
        const timer = setTimeout(() => {
            cleanup();
            reject(new Error(`Timed out waiting for PgWire response (got ${collected.map(m => m.type).join(',')})`));
        }, 5000);

        const onData = (chunk) => {
            acc = Buffer.concat([acc, chunk]);
            const { msgs, rest } = parseMessages(acc);
            acc = rest;
            collected.push(...msgs);
            if (stopPredicate(collected)) {
                cleanup();
                resolve(collected);
            }
        };
        const onErr = (err) => {
            cleanup();
            if (collected.length > 0) {
                resolve(collected);
            } else {
                reject(err);
            }
        };
        const onClose = () => {
            cleanup();
            resolve(collected);
        };
        const cleanup = () => {
            clearTimeout(timer);
            socket.off('data', onData);
            socket.off('error', onErr);
            socket.off('close', onClose);
        };

        socket.on('data', onData);
        socket.on('error', onErr);
        socket.on('close', onClose);
        if (data) {
            socket.write(data);
        }
    });
}

async function connectSocket(port) {
    const sock = net.createConnection({ host: '127.0.0.1', port });
    await new Promise((resolve, reject) => {
        sock.once('connect', resolve);
        sock.once('error', reject);
    });
    return sock;
}

describe('PgWire DoS Protections (#221)', () => {
    let tempDir;
    let executeSql;
    let shutdown;
    let PgWireServer;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-pgwire-dos-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        executeSql = engineMod.default;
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

    test('validates DoS limit config parsers and AuthRateLimiter sliding window/eviction', () => {
        expect(parseMaxConnections(undefined)).toBe(100);
        expect(parseMaxConnections('0')).toBe(0);
        expect(parseMaxConnections('25')).toBe(25);
        expect(() => parseMaxConnections('-1')).toThrow(/PG_MAX_CONNECTIONS/);

        expect(parseMaxRecvBufferBytes(undefined)).toBe(64 * 1024 * 1024);
        expect(parseMaxRecvBufferBytes('0')).toBe(0);
        expect(parseMaxRecvBufferBytes('4096')).toBe(4096);
        expect(() => parseMaxRecvBufferBytes('512')).toThrow(/at least 1024/);

        expect(parseHandshakeTimeoutMs(undefined)).toBe(30_000);
        expect(parseHandshakeTimeoutMs('0')).toBe(0);
        expect(parseHandshakeTimeoutMs('1500')).toBe(1500);
        expect(() => parseHandshakeTimeoutMs('2147483648')).toThrow(/PG_HANDSHAKE_TIMEOUT_MS/);

        expect(parseAuthRateLimitConfig({})).toEqual({ maxFailures: 10, windowMs: 60_000 });
        expect(parseAuthRateLimitConfig({ PG_AUTH_MAX_FAILURES: '0', PG_AUTH_WINDOW_MS: '0' })).toEqual({
            maxFailures: 0,
            windowMs: 0
        });
        expect(() => parseAuthRateLimitConfig({ PG_AUTH_MAX_FAILURES: '5', PG_AUTH_WINDOW_MS: '0' })).toThrow(
            /PG_AUTH_WINDOW_MS/
        );

        // Unit test AuthRateLimiter sliding window, reset, and bounded map eviction
        const limiter = new AuthRateLimiter({ maxFailures: 2, windowMs: 1000, maxTrackedKeys: 2 });
        limiter.recordFailure('1.1.1.1', 'alice', 1000);
        expect(limiter.isBlocked('1.1.1.1', 'alice', 1100)).toBe(false);
        limiter.recordFailure('1.1.1.1', 'alice', 1200);
        expect(limiter.isBlocked('1.1.1.1', 'alice', 1500)).toBe(true);
        // Window expires at 2200
        expect(limiter.isBlocked('1.1.1.1', 'alice', 2300)).toBe(false);

        limiter.recordFailure('2.2.2.2', 'bob', 3000);
        limiter.recordFailure('2.2.2.2', 'bob', 3100);
        expect(limiter.isBlocked('2.2.2.2', 'bob', 3200)).toBe(true);
        limiter.recordSuccess('2.2.2.2', 'bob');
        expect(limiter.isBlocked('2.2.2.2', 'bob', 3200)).toBe(false);

        // Bounded map size eviction
        limiter.recordFailure('3.3.3.3', 'u1', 4000);
        limiter.recordFailure('4.4.4.4', 'u2', 4001);
        limiter.recordFailure('5.5.5.5', 'u3', 4002);
        expect(limiter.userFailures.size).toBeLessThanOrEqual(2);
        expect(limiter.ipFailures.size).toBeLessThanOrEqual(2);
    });

    test('enforces global max_connections (53300) and releases slots on disconnect', async () => {
        const server = new PgWireServer(0, '127.0.0.1', 0, {}, null, { maxConnections: 2 });
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;

        const c1 = await connectSocket(port);
        const c2 = await connectSocket(port);
        let c3 = null;
        let c4 = null;
        try {
            await sendAndCollect(c1, buildStartupMessage(), (m) => m.some(x => x.type === 'Z'));
            await sendAndCollect(c2, buildStartupMessage(), (m) => m.some(x => x.type === 'Z'));

            c3 = await connectSocket(port);
            const rejMsgs = await sendAndCollect(c3, null, () => false);
            const err = rejMsgs.find(m => m.type === 'E');
            expect(err).toBeDefined();
            expect(err.fields.S).toBe('FATAL');
            expect(err.fields.C).toBe('53300');

            // Closing c1 frees a slot so c4 succeeds
            c1.destroy();
            await sleep(40);
            c4 = await connectSocket(port);
            const okMsgs = await sendAndCollect(c4, buildStartupMessage(), (m) => m.some(x => x.type === 'Z'));
            expect(okMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
        } finally {
            c1.destroy();
            c2.destroy();
            c3?.destroy();
            c4?.destroy();
            await new Promise((resolve) => server.server.close(resolve));
        }
    });

    test('enforces per-role connLimit (53300) while leaving unlimited roles unaffected', async () => {
        const adminSession = { searchPath: ['public'], currentDatabase: 'relational' };
        await executeSql(parseSql('CREATE ROLE limited_user LOGIN CONNECTION LIMIT 1;'), adminSession);

        const server = new PgWireServer(0, '127.0.0.1', 0, {}, null, { maxConnections: 20 });
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;

        const u1 = await connectSocket(port);
        let u2 = null;
        let u3 = null;
        const admin1 = await connectSocket(port);
        const admin2 = await connectSocket(port);
        try {
            const m1 = await sendAndCollect(
                u1,
                buildStartupMessage({ user: 'limited_user', database: 'relational' }),
                (m) => m.some(x => x.type === 'Z')
            );
            expect(m1.find(x => x.type === 'Z')?.txStatus).toBe('I');

            // 2nd connection for limited_user rejected with 53300
            u2 = await connectSocket(port);
            const rejMsgs = await sendAndCollect(
                u2,
                buildStartupMessage({ user: 'limited_user', database: 'relational' }),
                () => false
            );
            expect(rejMsgs.find(x => x.type === 'E')?.fields.C).toBe('53300');

            // Unlimited postgres role can open multiple connections concurrently
            expect((await sendAndCollect(admin1, buildStartupMessage(), (m) => m.some(x => x.type === 'Z'))).find(x => x.type === 'Z')?.txStatus).toBe('I');
            expect((await sendAndCollect(admin2, buildStartupMessage(), (m) => m.some(x => x.type === 'Z'))).find(x => x.type === 'Z')?.txStatus).toBe('I');

            // After u1 disconnects, limited_user can connect again
            u1.destroy();
            await sleep(40);
            u3 = await connectSocket(port);
            const m3 = await sendAndCollect(
                u3,
                buildStartupMessage({ user: 'limited_user', database: 'relational' }),
                (m) => m.some(x => x.type === 'Z')
            );
            expect(m3.find(x => x.type === 'Z')?.txStatus).toBe('I');
        } finally {
            u1.destroy();
            u2?.destroy();
            u3?.destroy();
            admin1.destroy();
            admin2.destroy();
            await new Promise((resolve) => server.server.close(resolve));
        }
    });

    test('terminates connections exceeding maxRecvBufferBytes (08P01) and idle handshake timeout (08006)', async () => {
        const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
        const server = new PgWireServer(0, '127.0.0.1', 0, {}, null, {
            maxRecvBufferBytes: 2048,
            handshakeTimeoutMs: 120
        });
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;

        try {
            // 1. Oversized receive buffer triggers FATAL 08P01 and disconnects
            const floodSock = await connectSocket(port);
            try {
                await sendAndCollect(floodSock, buildStartupMessage(), (m) => m.some(x => x.type === 'Z'));
                const oversizedPayload = buildSimpleQuery(`SELECT '${'a'.repeat(3000)}';`);
                const errMsgs = await sendAndCollect(floodSock, oversizedPayload, () => false);
                const err = errMsgs.find(m => m.type === 'E');
                expect(err).toBeDefined();
                expect(err.fields.S).toBe('FATAL');
                expect(err.fields.C).toBe('08P01');
            } finally {
                floodSock.destroy();
            }

            // 2. Idle pre-startup socket times out after handshakeTimeoutMs with FATAL 08006
            const slowSock = await connectSocket(port);
            try {
                const timeoutMsgs = await sendAndCollect(slowSock, null, () => false);
                const err = timeoutMsgs.find(m => m.type === 'E');
                expect(err).toBeDefined();
                expect(err.fields.S).toBe('FATAL');
                expect(err.fields.C).toBe('08006');
            } finally {
                slowSock.destroy();
            }

            // 3. Authenticated socket stays alive past handshakeTimeoutMs
            const healthySock = await connectSocket(port);
            try {
                await sendAndCollect(healthySock, buildStartupMessage(), (m) => m.some(x => x.type === 'Z'));
                await sleep(180);
                const qMsgs = await sendAndCollect(
                    healthySock,
                    buildSimpleQuery('SELECT 99;'),
                    (m) => m.some(x => x.type === 'Z')
                );
                expect(qMsgs.find(m => m.type === 'D')?.values).toEqual(['99']);
            } finally {
                healthySock.destroy();
            }
        } finally {
            errSpy.mockRestore();
            await new Promise((resolve) => server.server.close(resolve));
        }
    });

    test('rate-limits repeated failed SCRAM authentications with FATAL 28000', async () => {
        const adminSession = { searchPath: ['public'], currentDatabase: 'relational' };
        await executeSql(parseSql("CREATE ROLE rate_user LOGIN PASSWORD 'correct_pw';"), adminSession);

        const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
        const server = new PgWireServer(0, '127.0.0.1', 0, { method: 'scram-sha-256' }, null, {
            authRateLimit: { maxFailures: 2, windowMs: 30_000 }
        });
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;

        const attemptBadScram = async () => {
            const sock = await connectSocket(port);
            try {
                const challenge = await sendAndCollect(
                    sock,
                    buildStartupMessage({ user: 'rate_user', database: 'relational' }),
                    (m) => m.some(x => (x.type === 'R' && x.authType === 10) || x.type === 'E')
                );
                const immediateErr = challenge.find(x => x.type === 'E');
                if (immediateErr) {
                    return immediateErr;
                }
                const nonce = crypto.randomBytes(12).toString('base64');
                const cont = await sendAndCollect(
                    sock,
                    buildSaslInitialResponse('SCRAM-SHA-256', `n,,n=rate_user,r=${nonce}`),
                    (m) => m.some(x => (x.type === 'R' && x.authType === 11) || x.type === 'E')
                );
                const serverFirst = cont.find(x => x.type === 'R' && x.authType === 11).data;
                const rVal = serverFirst.split(',')[0].slice(2);
                const badProof = Buffer.alloc(32, 0).toString('base64');
                const fin = await sendAndCollect(
                    sock,
                    buildSaslResponse(`c=biws,r=${rVal},p=${badProof}`),
                    () => false
                );
                return fin.find(x => x.type === 'E');
            } finally {
                sock.destroy();
            }
        };

        try {
            const err1 = await attemptBadScram();
            expect(err1.fields.C).toBe('28P01');
            const err2 = await attemptBadScram();
            expect(err2.fields.C).toBe('28P01');

            // 3rd attempt is blocked immediately before SASL challenge with FATAL 28000
            const err3 = await attemptBadScram();
            expect(err3.fields.S).toBe('FATAL');
            expect(err3.fields.C).toBe('28000');
            expect(err3.fields.M).toMatch(/too many failed authentication attempts/);
        } finally {
            errSpy.mockRestore();
            await new Promise((resolve) => server.server.close(resolve));
        }
    });
});
