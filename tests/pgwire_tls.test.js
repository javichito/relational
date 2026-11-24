import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import tls from 'node:tls';
import { jest } from '@jest/globals';
import { parseTlsConfig } from '../utils/config.js';

/**
 * Generates an ephemeral test PKI (CA, server cert for 127.0.0.1, valid client cert,
 * and an untrusted self-signed client cert) inside `dir` using openssl.
 * @param {string} dir
 */
function generateTestCerts(dir) {
    const openssl = (args) => execFileSync('openssl', args, { cwd: dir, stdio: 'pipe' });

    // 1. CA key & cert
    openssl(['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '2',
        '-subj', '/CN=RelationalTestCA']);

    // 2. Server key, CSR & SAN-signed cert
    openssl(['req', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', 'server.key', '-out', 'server.csr',
        '-subj', '/CN=127.0.0.1']);
    execFileSync('sh', ['-c', `printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\\n' > server.ext`], { cwd: dir });
    openssl(['x509', '-req', '-in', 'server.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key',
        '-CAcreateserial', '-out', 'server.crt', '-days', '2', '-extfile', 'server.ext']);

    // 3. Trusted client cert signed by CA
    openssl(['req', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', 'client.key', '-out', 'client.csr',
        '-subj', '/CN=postgres']);
    openssl(['x509', '-req', '-in', 'client.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key',
        '-CAcreateserial', '-out', 'client.crt', '-days', '2']);

    // 4. Untrusted self-signed client cert (not signed by CA)
    openssl(['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', 'untrusted.key', '-out', 'untrusted.crt', '-days', '2',
        '-subj', '/CN=mallory']);
}

function buildSslRequest() {
    const buf = Buffer.alloc(8);
    buf.writeUInt32BE(8, 0);
    buf.writeUInt32BE(80877103, 4);
    return buf;
}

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

function buildFrontendMessage(typeChar, payloadBuf) {
    const frame = Buffer.alloc(5 + payloadBuf.length);
    frame[0] = typeChar.charCodeAt(0);
    frame.writeUInt32BE(4 + payloadBuf.length, 1);
    payloadBuf.copy(frame, 5);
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

        if (type === 'R') {
            const authType = payload.readUInt32BE(0);
            const msg = { type, authType };
            if (authType === 5) {
                msg.salt = Buffer.from(payload.subarray(4, 8));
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
                if (len === -1) {
                    values.push(null);
                } else {
                    values.push(payload.toString('utf8', p, p + len));
                    p += len;
                }
            }
            msgs.push({ type, values });
        } else if (type === 'C') {
            msgs.push({ type, tag: payload.toString('utf8', 0, payload.length - 1) });
        } else if (type === 'Z') {
            msgs.push({ type, txStatus: String.fromCharCode(payload[0]) });
        } else {
            msgs.push({ type });
        }
    }
    return { msgs, rest: buf.subarray(offset) };
}

function readOneByte(socket) {
    return new Promise((resolve, reject) => {
        const onData = (chunk) => {
            cleanup();
            resolve(chunk.subarray(0, 1).toString('ascii'));
        };
        const onErr = (err) => {
            cleanup();
            reject(err);
        };
        const cleanup = () => {
            socket.off('data', onData);
            socket.off('error', onErr);
        };
        socket.on('data', onData);
        socket.on('error', onErr);
    });
}

function sendAndCollect(socket, data, stopPredicate = (msgs) => msgs.some(m => m.type === 'Z')) {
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
            reject(err);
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
        socket.write(data);
    });
}

async function startPgWire(PgWireServer, authConfig = {}, tlsConfig = null) {
    const server = new PgWireServer(0, '127.0.0.1', 0, authConfig, tlsConfig);
    await new Promise((resolve) => {
        server.start();
        server.server.once('listening', resolve);
    });
    return { server, port: server.server.address().port };
}

async function upgradeClientToTls(port, tlsOptions) {
    const raw = net.createConnection({ host: '127.0.0.1', port });
    await new Promise((resolve, reject) => {
        raw.once('connect', resolve);
        raw.once('error', reject);
    });
    const bytePromise = readOneByte(raw);
    raw.write(buildSslRequest());
    const reply = await bytePromise;
    expect(reply).toBe('S');

    const tlsSocket = tls.connect({
        socket: raw,
        servername: 'localhost',
        ...tlsOptions
    });
    await new Promise((resolve, reject) => {
        tlsSocket.once('secureConnect', resolve);
        tlsSocket.once('error', reject);
    });
    return tlsSocket;
}

describe('PgWire TLS/SSL Encryption (#218)', () => {
    let tempDir;
    let certDir;
    let PgWireServer;
    let shutdown;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-pgwire-tls-'));
        certDir = path.join(tempDir, 'certs');
        await fs.mkdir(certDir, { recursive: true });
        generateTestCerts(certDir);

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

    test('parseTlsConfig validates modes, cert/key pairing, and CA requirements', () => {
        expect(parseTlsConfig({})).toBeNull();
        expect(parseTlsConfig({ PG_SSL_MODE: 'disable', PG_SSL_CERT: 'a', PG_SSL_KEY: 'b' })).toBeNull();
        expect(() => parseTlsConfig({ PG_SSL_MODE: 'invalid' })).toThrow(/Invalid PG_SSL_MODE/);
        expect(() => parseTlsConfig({ PG_SSL_CERT: path.join(certDir, 'server.crt') })).toThrow(/Both PG_SSL_CERT and PG_SSL_KEY/);
        expect(() => parseTlsConfig({ PG_SSL_MODE: 'require' })).toThrow(/requires PG_SSL_CERT and PG_SSL_KEY/);
        expect(() => parseTlsConfig({
            PG_SSL_MODE: 'verify-ca',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key')
        })).toThrow(/requires PG_SSL_CA/);

        const cfg = parseTlsConfig({
            PG_SSL_MODE: 'verify-full',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key'),
            PG_SSL_CA: path.join(certDir, 'ca.crt')
        });
        expect(cfg.mode).toBe('verify-full');
        expect(cfg.requireTls).toBe(true);
        expect(cfg.requestCert).toBe(true);
        expect(cfg.rejectUnauthorized).toBe(true);
        expect(Buffer.isBuffer(cfg.cert)).toBe(true);
        expect(Buffer.isBuffer(cfg.key)).toBe(true);
        expect(Buffer.isBuffer(cfg.ca)).toBe(true);
    });

    test('prefer mode upgrades SSLRequest to TLS and also allows plaintext connections', async () => {
        const tlsConfig = parseTlsConfig({
            PG_SSL_MODE: 'prefer',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key')
        });
        const ca = await fs.readFile(path.join(certDir, 'ca.crt'));
        const { server, port } = await startPgWire(PgWireServer, {}, tlsConfig);

        try {
            // 1. Upgraded TLS session with Simple Query + Extended Query
            const tlsSocket = await upgradeClientToTls(port, { ca });
            try {
                const startupMsgs = await sendAndCollect(tlsSocket, buildStartupMessage());
                expect(startupMsgs.find(m => m.type === 'R')?.authType).toBe(0);
                expect(startupMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');

                const qMsgs = await sendAndCollect(tlsSocket, buildSimpleQuery('SELECT 40 + 2 AS ans;'));
                expect(qMsgs.find(m => m.type === 'D')?.values).toEqual(['42']);
                expect(qMsgs.find(m => m.type === 'C')?.tag).toBe('SELECT 1');

                const extPayload = Buffer.concat([
                    buildFrontendMessage('P', Buffer.from('\0SELECT $1::int + 1\0\0\0', 'utf8')),
                    buildFrontendMessage('B', Buffer.from('\0\0\0\0\0\x01\0\0\0\x019\0\0', 'binary')),
                    buildFrontendMessage('E', Buffer.from('\0\0\0\0\0', 'binary')),
                    buildFrontendMessage('S', Buffer.alloc(0))
                ]);
                const extMsgs = await sendAndCollect(tlsSocket, extPayload);
                expect(extMsgs.find(m => m.type === 'D')?.values).toEqual(['10']);
            } finally {
                tlsSocket.destroy();
            }

            // 2. Plaintext connection still allowed in 'prefer' mode
            const plain = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => plain.once('connect', resolve));
            try {
                const startupMsgs = await sendAndCollect(plain, buildStartupMessage());
                expect(startupMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
                const qMsgs = await sendAndCollect(plain, buildSimpleQuery('SELECT 7;'));
                expect(qMsgs.find(m => m.type === 'D')?.values).toEqual(['7']);
            } finally {
                plain.destroy();
            }
        } finally {
            await new Promise((resolve) => server.server.close(resolve));
        }
    });

    test('require mode rejects plaintext StartupMessage with FATAL 28000 while permitting TLS', async () => {
        const tlsConfig = parseTlsConfig({
            PG_SSL_MODE: 'require',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key')
        });
        const ca = await fs.readFile(path.join(certDir, 'ca.crt'));
        const { server, port } = await startPgWire(PgWireServer, {}, tlsConfig);

        try {
            // Plaintext StartupMessage must be rejected with FATAL 28000
            const plain = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => plain.once('connect', resolve));
            try {
                const errMsgs = await sendAndCollect(plain, buildStartupMessage(), () => false);
                const err = errMsgs.find(m => m.type === 'E');
                expect(err).toBeDefined();
                expect(err.fields.S).toBe('FATAL');
                expect(err.fields.C).toBe('28000');
            } finally {
                plain.destroy();
            }

            // TLS-upgraded client succeeds
            const tlsSocket = await upgradeClientToTls(port, { ca });
            try {
                const startupMsgs = await sendAndCollect(tlsSocket, buildStartupMessage());
                expect(startupMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                tlsSocket.destroy();
            }
        } finally {
            await new Promise((resolve) => server.server.close(resolve));
        }
    });

    test('verify-ca mTLS accepts trusted client cert and rejects missing or untrusted client certs', async () => {
        const tlsConfig = parseTlsConfig({
            PG_SSL_MODE: 'verify-ca',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key'),
            PG_SSL_CA: path.join(certDir, 'ca.crt')
        });
        const ca = await fs.readFile(path.join(certDir, 'ca.crt'));
        const clientCert = await fs.readFile(path.join(certDir, 'client.crt'));
        const clientKey = await fs.readFile(path.join(certDir, 'client.key'));
        const untrustedCert = await fs.readFile(path.join(certDir, 'untrusted.crt'));
        const untrustedKey = await fs.readFile(path.join(certDir, 'untrusted.key'));

        const { server, port } = await startPgWire(PgWireServer, {}, tlsConfig);
        const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});

        try {
            // 1. Valid client certificate succeeds
            const validTls = await upgradeClientToTls(port, { ca, cert: clientCert, key: clientKey });
            try {
                const startupMsgs = await sendAndCollect(validTls, buildStartupMessage());
                expect(startupMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                validTls.destroy();
            }

            // 2. Missing client certificate fails TLS handshake or closes immediately
            await expect((async () => {
                const sock = await upgradeClientToTls(port, { ca });
                try {
                    const msgs = await sendAndCollect(sock, buildStartupMessage());
                    if (!msgs.some(m => m.type === 'Z')) {
                        throw new Error('Handshake closed without ReadyForQuery');
                    }
                } finally {
                    sock.destroy();
                }
            })()).rejects.toThrow();

            // 3. Untrusted client certificate fails TLS handshake
            await expect((async () => {
                const sock = await upgradeClientToTls(port, { ca, cert: untrustedCert, key: untrustedKey });
                try {
                    const msgs = await sendAndCollect(sock, buildStartupMessage());
                    if (!msgs.some(m => m.type === 'Z')) {
                        throw new Error('Handshake closed without ReadyForQuery');
                    }
                } finally {
                    sock.destroy();
                }
            })()).rejects.toThrow();

            // 4. Server remains healthy after rejected mTLS handshakes
            const afterTls = await upgradeClientToTls(port, { ca, cert: clientCert, key: clientKey });
            try {
                const startupMsgs = await sendAndCollect(afterTls, buildStartupMessage());
                expect(startupMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                afterTls.destroy();
            }
        } finally {
            errSpy.mockRestore();
            await new Promise((resolve) => server.server.close(resolve));
        }
    });

    test('TLS + MD5 authentication works end-to-end and non-TLS server still replies N to SSLRequest', async () => {
        const tlsConfig = parseTlsConfig({
            PG_SSL_MODE: 'require',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key')
        });
        const ca = await fs.readFile(path.join(certDir, 'ca.crt'));
        const { server: tlsSrv, port: tlsPort } = await startPgWire(
            PgWireServer,
            { user: 'postgres', password: 'secret' },
            tlsConfig
        );

        try {
            const tlsSocket = await upgradeClientToTls(tlsPort, { ca });
            try {
                const challenge = await sendAndCollect(
                    tlsSocket,
                    buildStartupMessage({ user: 'postgres', database: 'relational' }),
                    (msgs) => msgs.some(m => m.type === 'R' && m.authType === 5)
                );
                const salt = challenge.find(m => m.type === 'R').salt;
                const inner = crypto.createHash('md5').update('secretpostgres').digest('hex');
                const outer = 'md5' + crypto.createHash('md5').update(Buffer.concat([Buffer.from(inner), salt])).digest('hex');

                const passPayload = Buffer.from(`${outer}\0`, 'utf8');
                const authMsgs = await sendAndCollect(tlsSocket, buildFrontendMessage('p', passPayload));
                expect(authMsgs.find(m => m.type === 'R')?.authType).toBe(0);
                expect(authMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                tlsSocket.destroy();
            }
        } finally {
            await new Promise((resolve) => tlsSrv.server.close(resolve));
        }

        // Plain server without TLS config replies 'N' to SSLRequest and proceeds over plaintext
        const { server: plainSrv, port: plainPort } = await startPgWire(PgWireServer, {}, null);
        try {
            const raw = net.createConnection({ host: '127.0.0.1', port: plainPort });
            await new Promise((resolve) => raw.once('connect', resolve));
            try {
                const replyPromise = readOneByte(raw);
                raw.write(buildSslRequest());
                expect(await replyPromise).toBe('N');

                const startupMsgs = await sendAndCollect(raw, buildStartupMessage());
                expect(startupMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                raw.destroy();
            }
        } finally {
            await new Promise((resolve) => plainSrv.server.close(resolve));
        }
    });
});
