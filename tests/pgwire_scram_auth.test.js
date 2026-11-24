import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import tls from 'node:tls';
import { jest } from '@jest/globals';
import { parseAuthMethod, parseTlsConfig } from '../utils/config.js';
import {
    Authenticator,
    hashPasswordScramSha256,
    parseScramVerifier
} from '../networking/pgwire/Authenticator.js';
import parseSql from '../parser/index.js';

function buildStartupMessage(params) {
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

function buildPasswordMessage(str) {
    const strBuf = Buffer.from(`${str}\0`, 'utf8');
    const header = Buffer.alloc(5);
    header.write('p', 0, 1, 'ascii');
    header.writeUInt32BE(4 + strBuf.length, 1);
    return Buffer.concat([header, strBuf]);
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
            } else if (authType === 10) {
                const mechs = [];
                let p = 4;
                while (p < payload.length) {
                    const end = payload.indexOf(0, p);
                    if (end === -1 || end === p) break;
                    mechs.push(payload.toString('utf8', p, end));
                    p = end + 1;
                }
                msg.mechanisms = mechs;
            } else if (authType === 11 || authType === 12) {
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
        if (data) {
            socket.write(data);
        }
    });
}

/**
 * Performs a full RFC 7677 SCRAM-SHA-256 client authentication exchange on an open socket,
 * verifying the server's final `v=` signature when authentication succeeds.
 * @param {net.Socket|tls.TLSSocket} socket
 * @param {string} user
 * @param {string} password
 * @param {string} [database='relational']
 * @returns {Promise<Array<Object>>}
 */
async function authenticateScram(socket, user, password, database = 'relational') {
    const saslChallenge = await sendAndCollect(
        socket,
        buildStartupMessage({ user, database }),
        (msgs) => msgs.some(m => (m.type === 'R' && m.authType === 10) || m.type === 'E')
    );

    const errStartup = saslChallenge.find(m => m.type === 'E');
    if (errStartup) {
        return saslChallenge;
    }

    const saslInit = saslChallenge.find(m => m.type === 'R' && m.authType === 10);
    expect(saslInit.mechanisms).toContain('SCRAM-SHA-256');

    const clientNonce = crypto.randomBytes(18).toString('base64');
    const gs2Header = 'n,,';
    const clientFirstBare = `n=${user},r=${clientNonce}`;
    const clientFirst = `${gs2Header}${clientFirstBare}`;

    const continueMsgs = await sendAndCollect(
        socket,
        buildSaslInitialResponse('SCRAM-SHA-256', clientFirst),
        (msgs) => msgs.some(m => (m.type === 'R' && m.authType === 11) || m.type === 'E')
    );

    const errContinue = continueMsgs.find(m => m.type === 'E');
    if (errContinue) {
        return continueMsgs;
    }

    const serverFirst = continueMsgs.find(m => m.type === 'R' && m.authType === 11).data;
    const parts = Object.fromEntries(serverFirst.split(',').map((p) => {
        const idx = p.indexOf('=');
        return [p.slice(0, idx), p.slice(idx + 1)];
    }));

    expect(parts.r.startsWith(clientNonce)).toBe(true);
    const salt = Buffer.from(parts.s, 'base64');
    const iterations = Number(parts.i);

    const saltedPassword = crypto.pbkdf2Sync(password, salt, iterations, 32, 'sha256');
    const clientKey = crypto.createHmac('sha256', saltedPassword).update('Client Key').digest();
    const storedKey = crypto.createHash('sha256').update(clientKey).digest();
    const serverKey = crypto.createHmac('sha256', saltedPassword).update('Server Key').digest();

    const channelBinding = Buffer.from(gs2Header, 'utf8').toString('base64');
    const clientFinalWithoutProof = `c=${channelBinding},r=${parts.r}`;
    const authMessage = `${clientFirstBare},${serverFirst},${clientFinalWithoutProof}`;

    const clientSignature = crypto.createHmac('sha256', storedKey).update(authMessage).digest();
    const clientProof = Buffer.alloc(32);
    for (let i = 0; i < 32; i++) {
        clientProof[i] = clientKey[i] ^ clientSignature[i];
    }

    const clientFinal = `${clientFinalWithoutProof},p=${clientProof.toString('base64')}`;
    const finalMsgs = await sendAndCollect(
        socket,
        buildSaslResponse(clientFinal),
        (msgs) => msgs.some(m => m.type === 'Z' || m.type === 'E')
    );

    const saslFinal = finalMsgs.find(m => m.type === 'R' && m.authType === 12);
    if (saslFinal) {
        const expectedServerSig = crypto.createHmac('sha256', serverKey).update(authMessage).digest('base64');
        expect(saslFinal.data).toBe(`v=${expectedServerSig}`);
    }

    return finalMsgs;
}

describe('Role-Backed SCRAM-SHA-256 Authentication (#219)', () => {
    let tempDir;
    let certDir;
    let executeSql;
    let getDatabaseManager;
    let shutdown;
    let PgWireServer;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-pgwire-scram-'));
        certDir = path.join(tempDir, 'certs');
        await fs.mkdir(certDir, { recursive: true });
        execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
            '-keyout', 'server.key', '-out', 'server.crt', '-days', '2',
            '-subj', '/CN=127.0.0.1'], { cwd: certDir, stdio: 'pipe' });

        process.env.DATA_DIR = path.join(tempDir, 'data');
        const engineMod = await import('../execution-engine/index.js');
        executeSql = engineMod.default;
        getDatabaseManager = engineMod.getDatabaseManager;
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

    test('parseAuthMethod defaults to scram-sha-256 in production and validates inputs', () => {
        expect(parseAuthMethod({})).toBe('auto');
        expect(parseAuthMethod({ NODE_ENV: 'production' })).toBe('scram-sha-256');
        expect(parseAuthMethod({ PG_USER: 'postgres', PG_PASSWORD: 'pw' })).toBe('md5');
        expect(parseAuthMethod({ NODE_ENV: 'production', PG_AUTH_METHOD: 'scram-sha-256' })).toBe('scram-sha-256');
        expect(parseAuthMethod({ PG_AUTH_METHOD: 'trust' })).toBe('trust');
        expect(() => parseAuthMethod({ PG_AUTH_METHOD: 'cleartext' })).toThrow(/Invalid PG_AUTH_METHOD/);
    });

    test('hashPasswordScramSha256 and parseScramVerifier round-trip cleanly', () => {
        const hash = hashPasswordScramSha256('hunter2');
        expect(hash).toMatch(/^SCRAM-SHA-256\$4096:/);
        const parsed = parseScramVerifier(hash);
        expect(parsed).not.toBeNull();
        expect(parsed.iterations).toBe(4096);
        expect(parsed.salt.length).toBe(16);
        expect(parsed.storedKey.length).toBe(32);
        expect(parsed.serverKey.length).toBe(32);
        expect(parseScramVerifier('md5deadbeef')).toBeNull();
    });

    test('authenticates SQL-created role via SCRAM-SHA-256 in both auto and scram-sha-256 modes', async () => {
        const adminSession = { searchPath: ['public'], currentDatabase: 'relational' };
        await executeSql(parseSql("CREATE ROLE alice LOGIN PASSWORD 's3cr3t';"), adminSession);

        for (const authConfig of [{}, { method: 'scram-sha-256' }]) {
            const server = new PgWireServer(0, '127.0.0.1', 0, authConfig);
            await new Promise((resolve) => {
                server.start();
                server.server.once('listening', resolve);
            });
            const port = server.server.address().port;

            try {
                const sock = net.createConnection({ host: '127.0.0.1', port });
                await new Promise((resolve) => sock.once('connect', resolve));
                try {
                    const msgs = await authenticateScram(sock, 'alice', 's3cr3t');
                    expect(msgs.find(m => m.type === 'R' && m.authType === 0)).toBeDefined();
                    expect(msgs.find(m => m.type === 'Z')?.txStatus).toBe('I');

                    const whoami = await sendAndCollect(
                        sock,
                        buildSimpleQuery('SELECT CURRENT_USER;'),
                        (m) => m.some(x => x.type === 'Z')
                    );
                    expect(whoami.find(m => m.type === 'D')?.values).toEqual(['alice']);
                } finally {
                    sock.destroy();
                }
            } finally {
                await new Promise((resolve) => server.server.close(resolve));
            }
        }
    });

    test('rejects wrong password and unknown users with FATAL 28P01 without user enumeration', async () => {
        const server = new PgWireServer(0, '127.0.0.1', 0, { method: 'scram-sha-256' });
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;
        const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});

        try {
            // 1. Existing user with wrong password
            const s1 = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => s1.once('connect', resolve));
            try {
                const msgs = await authenticateScram(s1, 'alice', 'wrong-password');
                const err = msgs.find(m => m.type === 'E');
                expect(err).toBeDefined();
                expect(err.fields.S).toBe('FATAL');
                expect(err.fields.C).toBe('28P01');
            } finally {
                s1.destroy();
            }

            // 2. Non-existent user still receives SCRAM challenge and fails at final step with 28P01
            const s2 = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => s2.once('connect', resolve));
            try {
                const msgs = await authenticateScram(s2, 'ghost_user', 'anything');
                const err = msgs.find(m => m.type === 'E');
                expect(err).toBeDefined();
                expect(err.fields.S).toBe('FATAL');
                expect(err.fields.C).toBe('28P01');
            } finally {
                s2.destroy();
            }
        } finally {
            errSpy.mockRestore();
            await new Promise((resolve) => server.server.close(resolve));
        }
    });

    test('rejects NOLOGIN roles with FATAL 28000 and picks up ALTER ROLE password changes', async () => {
        const adminSession = { searchPath: ['public'], currentDatabase: 'relational' };
        await executeSql(parseSql("CREATE ROLE bot_nologin NOLOGIN PASSWORD 'x';"), adminSession);
        await executeSql(parseSql("ALTER ROLE alice WITH PASSWORD 'newpass';"), adminSession);

        const server = new PgWireServer(0, '127.0.0.1', 0, { method: 'auto' });
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;
        const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});

        try {
            // 1. NOLOGIN rejected immediately with 28000
            const sBot = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => sBot.once('connect', resolve));
            try {
                const msgs = await authenticateScram(sBot, 'bot_nologin', 'x');
                const err = msgs.find(m => m.type === 'E');
                expect(err).toBeDefined();
                expect(err.fields.S).toBe('FATAL');
                expect(err.fields.C).toBe('28000');
                expect(err.fields.M).toMatch(/not permitted to log in/);
            } finally {
                sBot.destroy();
            }

            // 2. Old password fails after ALTER ROLE
            const sOld = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => sOld.once('connect', resolve));
            try {
                const msgs = await authenticateScram(sOld, 'alice', 's3cr3t');
                expect(msgs.find(m => m.type === 'E')?.fields.C).toBe('28P01');
            } finally {
                sOld.destroy();
            }

            // 3. New password succeeds
            const sNew = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => sNew.once('connect', resolve));
            try {
                const msgs = await authenticateScram(sNew, 'alice', 'newpass');
                expect(msgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                sNew.destroy();
            }
        } finally {
            errSpy.mockRestore();
            await new Promise((resolve) => server.server.close(resolve));
        }
    });

    test('supports legacy MD5 role hashes and SCRAM-SHA-256 over TLS end-to-end', async () => {
        // Inject a legacy md5<hex> verifier to verify upgrade/compat path
        const dbMgr = getDatabaseManager();
        const legacyInner = crypto.createHash('md5').update('legacy_pwlegacy_user').digest('hex');
        const adminSession = { searchPath: ['public'], currentDatabase: 'relational' };
        await executeSql(parseSql('CREATE ROLE legacy_user LOGIN;'), adminSession);
        dbMgr.getRole('legacy_user').passwordHash = `md5${legacyInner}`;

        const tlsConfig = parseTlsConfig({
            PG_SSL_MODE: 'require',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key')
        });
        const ca = await fs.readFile(path.join(certDir, 'server.crt'));

        const server = new PgWireServer(0, '127.0.0.1', 0, { method: 'auto' }, tlsConfig);
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;

        try {
            // 1. Legacy MD5 role over TLS
            const raw1 = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => raw1.once('connect', resolve));
            await new Promise((resolve) => {
                raw1.once('data', (b) => {
                    expect(b.toString('ascii', 0, 1)).toBe('S');
                    resolve();
                });
                raw1.write(buildSslRequest());
            });
            const tls1 = tls.connect({ socket: raw1, ca, checkServerIdentity: () => undefined });
            await new Promise((resolve) => tls1.once('secureConnect', resolve));
            try {
                const challenge = await sendAndCollect(
                    tls1,
                    buildStartupMessage({ user: 'legacy_user', database: 'relational' }),
                    (msgs) => msgs.some(m => m.type === 'R' && m.authType === 5)
                );
                const salt = challenge.find(m => m.type === 'R').salt;
                const outer = 'md5' + crypto.createHash('md5').update(Buffer.concat([Buffer.from(legacyInner), salt])).digest('hex');
                const okMsgs = await sendAndCollect(
                    tls1,
                    buildPasswordMessage(outer),
                    (msgs) => msgs.some(m => m.type === 'Z')
                );
                expect(okMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                tls1.destroy();
            }

            // 2. SCRAM-SHA-256 role over TLS
            const raw2 = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => raw2.once('connect', resolve));
            await new Promise((resolve) => {
                raw2.once('data', (b) => {
                    expect(b.toString('ascii', 0, 1)).toBe('S');
                    resolve();
                });
                raw2.write(buildSslRequest());
            });
            const tls2 = tls.connect({ socket: raw2, ca, checkServerIdentity: () => undefined });
            await new Promise((resolve) => tls2.once('secureConnect', resolve));
            try {
                const msgs = await authenticateScram(tls2, 'alice', 'newpass');
                expect(msgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                tls2.destroy();
            }
        } finally {
            await new Promise((resolve) => server.server.close(resolve));
        }

        // Direct Authenticator unit check for static bootstrap MD5 vs SCRAM
        const auth = new Authenticator('admin', 'topsecret', { method: 'scram-sha-256' });
        expect(auth.resolveAuthStrategy('admin', null).verifier).not.toBeNull();
        expect(auth.resolveAuthStrategy('other', null).verifier).toBeNull();
    });
});
