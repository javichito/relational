import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import EventEmitter from 'node:events';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import tls from 'node:tls';
import { jest } from '@jest/globals';
import { parseAdminServerConfig, parseAuthMethod, parseTlsConfig } from '../utils/config.js';
import { Logger, logSlowQuery, redactSqlSecrets } from '../utils/Logger.js';
import { Authenticator } from '../networking/pgwire/Authenticator.js';
import { ProtocolHandler } from '../networking/pgwire/ProtocolHandler.js';
import { PgWireServer } from '../networking/pgwire/PgWireServer.js';
import { QueryProxy } from '../networking/pgwire/QueryProxy.js';
import parseSql from '../parser/index.js';
import executeSql, { shutdown } from '../execution-engine/index.js';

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

function buildPasswordMessage(str) {
    const strBuf = Buffer.from(`${str}\0`, 'utf8');
    const header = Buffer.alloc(5);
    header.write('p', 0, 1, 'ascii');
    header.writeUInt32BE(4 + strBuf.length, 1);
    return Buffer.concat([header, strBuf]);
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
        function cleanup() {
            clearTimeout(timer);
            socket.off('data', onData);
            socket.off('error', onErr);
            socket.off('close', onClose);
        }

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

async function startServer(authConfig = {}, tlsConfig = null) {
    const server = new PgWireServer(0, '127.0.0.1', 0, authConfig, tlsConfig);
    await new Promise((resolve) => {
        server.start();
        server.server.once('listening', resolve);
    });
    return { server, port: server.server.address().port };
}

async function authenticateScram(socket, user, password, database = 'relational') {
    const startMsgs = await sendAndCollect(
        socket,
        buildStartupMessage({ user, database }),
        (m) => m.some(x => (x.type === 'R' && (x.authType === 10 || x.authType === 5 || x.authType === 0)) || x.type === 'E')
    );
    const saslInit = startMsgs.find(m => m.type === 'R' && m.authType === 10);
    if (!saslInit) return startMsgs;

    const clientNonce = crypto.randomBytes(18).toString('base64');
    const gs2Header = 'n,,';
    const clientFirstBare = `n=${user},r=${clientNonce}`;
    const clientFirst = `${gs2Header}${clientFirstBare}`;

    const contMsgs = await sendAndCollect(
        socket,
        buildSaslInitialResponse('SCRAM-SHA-256', clientFirst),
        (m) => m.some(x => (x.type === 'R' && x.authType === 11) || x.type === 'E')
    );
    const saslCont = contMsgs.find(m => m.type === 'R' && m.authType === 11);
    if (!saslCont) return contMsgs;

    const serverFirst = saslCont.data;
    const parts = Object.fromEntries(serverFirst.split(',').map((p) => {
        const idx = p.indexOf('=');
        return [p.slice(0, idx), p.slice(idx + 1)];
    }));
    const salt = Buffer.from(parts.s, 'base64');
    const iterations = Number(parts.i);
    const saltedPassword = crypto.pbkdf2Sync(password, salt, iterations, 32, 'sha256');
    const clientKey = crypto.createHmac('sha256', saltedPassword).update('Client Key').digest();
    const storedKey = crypto.createHash('sha256').update(clientKey).digest();

    const channelBinding = Buffer.from(gs2Header, 'utf8').toString('base64');
    const clientFinalWithoutProof = `c=${channelBinding},r=${parts.r}`;
    const authMessage = `${clientFirstBare},${serverFirst},${clientFinalWithoutProof}`;
    const clientSignature = crypto.createHmac('sha256', storedKey).update(authMessage).digest();
    const clientProof = Buffer.alloc(32);
    for (let i = 0; i < 32; i++) {
        clientProof[i] = clientKey[i] ^ clientSignature[i];
    }
    const clientFinal = `${clientFinalWithoutProof},p=${clientProof.toString('base64')}`;

    return await sendAndCollect(
        socket,
        buildSaslResponse(clientFinal),
        (m) => m.some(x => x.type === 'Z' || x.type === 'E')
    );
}

class MockSocket extends EventEmitter {
    constructor() {
        super();
        this.chunks = [];
        this.ended = false;
        this.remoteAddress = '127.0.0.1';
    }
    write(chunk) {
        this.chunks.push(Buffer.from(chunk));
        return true;
    }
    end() {
        this.ended = true;
    }
    destroy() {
        this.ended = true;
    }
    consumeOutput() {
        const out = Buffer.concat(this.chunks);
        this.chunks = [];
        return out;
    }
}

describe('Security & RBAC Hardening (#266)', () => {
    const adminSession = { searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
    let certDir;

    beforeAll(async () => {
        certDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-sec266-certs-'));
        execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
            '-keyout', 'server.key', '-out', 'server.crt', '-days', '2',
            '-subj', '/CN=127.0.0.1'], { cwd: certDir, stdio: 'pipe' });

        await executeSql(parseSql("CREATE ROLE sec266_alice LOGIN PASSWORD 'alice_pw';"), adminSession);
        await executeSql(parseSql("CREATE ROLE sec266_bob LOGIN PASSWORD 'bob_pw';"), adminSession);
        await executeSql(parseSql('CREATE ROLE sec266_nopw LOGIN;'), adminSession);
        await executeSql(parseSql('CREATE DATABASE sec266_db;'), adminSession);
        await executeSql(parseSql('REVOKE CONNECT ON DATABASE sec266_db FROM PUBLIC;'), adminSession);
        await executeSql(parseSql('GRANT CONNECT ON DATABASE sec266_db TO sec266_alice;'), adminSession);
    });

    afterAll(async () => {
        await executeSql(parseSql('DROP TABLE IF EXISTS public.sec266_serial_tbl;'), adminSession).catch(() => {});
        await executeSql(parseSql('DROP DATABASE IF EXISTS sec266_db;'), adminSession).catch(() => {});
        await executeSql(parseSql('DROP ROLE IF EXISTS sec266_nopw;'), adminSession).catch(() => {});
        await executeSql(parseSql('DROP ROLE IF EXISTS sec266_bob;'), adminSession).catch(() => {});
        await executeSql(parseSql('DROP ROLE IF EXISTS sec266_alice;'), adminSession).catch(() => {});
        await fs.rm(certDir, { recursive: true, force: true }).catch(() => {});
        await shutdown();
    });

    test('AdminServer host defaults to METRICS_HOST/HEALTH_HOST/127.0.0.1 and ignores HOST', () => {
        expect(parseAdminServerConfig({ METRICS_PORT: '9100', HOST: '0.0.0.0' })).toEqual({
            enabled: true,
            port: 9100,
            host: '127.0.0.1'
        });
        expect(parseAdminServerConfig({ HEALTH_PORT: '8080', HOST: '0.0.0.0', HEALTH_HOST: '127.0.0.2' })).toEqual({
            enabled: true,
            port: 8080,
            host: '127.0.0.2'
        });
        expect(parseAdminServerConfig({ METRICS_PORT: '9100', HEALTH_HOST: '127.0.0.2', METRICS_HOST: '127.0.0.3' })).toEqual({
            enabled: true,
            port: 9100,
            host: '127.0.0.3'
        });
    });

    test('logSlowQuery redacts PASSWORD string literals including escaped quotes', () => {
        const entries = [];
        const logger = new Logger({ level: 'info', format: 'json', sink: (_line, entry) => entries.push(entry) });

        expect(redactSqlSecrets("CREATE ROLE u1 LOGIN PASSWORD 's3cr3t';")).toBe("CREATE ROLE u1 LOGIN PASSWORD '***';");
        expect(redactSqlSecrets("ALTER ROLE u1 WITH password 'p''w' LOGIN;")).toBe("ALTER ROLE u1 WITH password '***' LOGIN;");

        logSlowQuery(logger, {
            durationMs: 25,
            thresholdMs: 10,
            sql: "CREATE ROLE secret_role LOGIN PASSWORD 'my''secret_pw';"
        });
        expect(entries).toHaveLength(1);
        expect(entries[0].sql).toBe("CREATE ROLE secret_role LOGIN PASSWORD '***';");
        expect(entries[0].sql).not.toContain('secret_pw');
    });

    test('enforces database CONNECT privilege on \\c / \\connect with SQLSTATE 42501', async () => {
        const { server, port } = await startServer({ method: 'scram-sha-256' });
        try {
            // sec266_bob lacks CONNECT on sec266_db -> \c fails with 42501
            const bobSock = await connectSocket(port);
            try {
                const bobAuth = await authenticateScram(bobSock, 'sec266_bob', 'bob_pw', 'relational');
                expect(bobAuth.find(m => m.type === 'Z')?.txStatus).toBe('I');

                const deniedMsgs = await sendAndCollect(
                    bobSock,
                    buildSimpleQuery('\\c sec266_db'),
                    (m) => m.some(x => x.type === 'Z')
                );
                const err = deniedMsgs.find(m => m.type === 'E');
                expect(err?.fields?.C).toBe('42501');

                const dbCheck = await sendAndCollect(
                    bobSock,
                    buildSimpleQuery('SELECT current_database();'),
                    (m) => m.some(x => x.type === 'Z')
                );
                expect(dbCheck.find(m => m.type === 'D')?.values).toEqual(['relational']);
            } finally {
                bobSock.destroy();
            }

            // sec266_alice holds CONNECT on sec266_db -> \connect succeeds
            const aliceSock = await connectSocket(port);
            try {
                const aliceAuth = await authenticateScram(aliceSock, 'sec266_alice', 'alice_pw', 'relational');
                expect(aliceAuth.find(m => m.type === 'Z')?.txStatus).toBe('I');

                const okMsgs = await sendAndCollect(
                    aliceSock,
                    buildSimpleQuery('\\connect sec266_db'),
                    (m) => m.some(x => x.type === 'Z')
                );
                expect(okMsgs.some(m => m.type === 'E')).toBe(false);
                expect(okMsgs.find(m => m.type === 'D')?.values).toEqual(['sec266_db']);
            } finally {
                aliceSock.destroy();
            }
        } finally {
            await server.drainAndClose(1000);
        }
    });

    test('rejects unknown roles in non-trust modes (28P01), supports SCRAM roles alongside PG_USER/PG_PASSWORD, and keeps auto trust for postgres', async () => {
        const errSpy = jest.spyOn(console, 'error').mockImplementation(() => {});

        // 1. Auto mode: unknown role rejected with 28P01, postgres still trusts
        const autoSrv = await startServer({});
        try {
            const ghostSock = await connectSocket(autoSrv.port);
            try {
                const ghostMsgs = await authenticateScram(ghostSock, 'ghost_unknown_role', 'anything', 'relational');
                const err = ghostMsgs.find(m => m.type === 'E');
                expect(err?.fields?.S).toBe('FATAL');
                expect(err?.fields?.C).toBe('28P01');
            } finally {
                ghostSock.destroy();
            }

            const pgSock = await connectSocket(autoSrv.port);
            try {
                const pgMsgs = await sendAndCollect(
                    pgSock,
                    buildStartupMessage({ user: 'postgres', database: 'relational' }),
                    (m) => m.some(x => x.type === 'Z' || x.type === 'E')
                );
                expect(pgMsgs.find(m => m.type === 'R')?.authType).toBe(0);
                expect(pgMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                pgSock.destroy();
            }
        } finally {
            await autoSrv.server.drainAndClose(1000);
        }

        // 2. Static PG_USER/PG_PASSWORD without PG_AUTH_METHOD (defaults to md5)
        const staticMethod = parseAuthMethod({ PG_USER: 'postgres', PG_PASSWORD: 'admin_secret' });
        expect(staticMethod).toBe('md5');
        const staticSrv = await startServer({ user: 'postgres', password: 'admin_secret', method: staticMethod });
        try {
            // Static postgres authenticates via MD5
            const pgSock = await connectSocket(staticSrv.port);
            try {
                const challenge = await sendAndCollect(
                    pgSock,
                    buildStartupMessage({ user: 'postgres', database: 'relational' }),
                    (m) => m.some(x => (x.type === 'R' && x.authType === 5) || x.type === 'E')
                );
                const salt = challenge.find(m => m.type === 'R')?.salt;
                expect(salt).toBeDefined();
                const inner = crypto.createHash('md5').update('admin_secretpostgres').digest('hex');
                const outer = 'md5' + crypto.createHash('md5').update(Buffer.concat([Buffer.from(inner), salt])).digest('hex');
                const ok = await sendAndCollect(
                    pgSock,
                    buildPasswordMessage(outer),
                    (m) => m.some(x => x.type === 'Z' || x.type === 'E')
                );
                expect(ok.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                pgSock.destroy();
            }

            // SQL role with SCRAM verifier still authenticates via SCRAM
            const aliceSock = await connectSocket(staticSrv.port);
            try {
                const aliceMsgs = await authenticateScram(aliceSock, 'sec266_alice', 'alice_pw', 'relational');
                expect(aliceMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
            } finally {
                aliceSock.destroy();
            }

            // Unknown role and passwordless SQL role are rejected with 28P01
            for (const badUser of ['ghost_unknown', 'sec266_nopw']) {
                const badSock = await connectSocket(staticSrv.port);
                try {
                    const challenge = await sendAndCollect(
                        badSock,
                        buildStartupMessage({ user: badUser, database: 'relational' }),
                        (m) => m.some(x => (x.type === 'R' && x.authType === 5) || x.type === 'E')
                    );
                    const salt = challenge.find(m => m.type === 'R')?.salt;
                    expect(salt).toBeDefined();
                    const fakeResp = 'md5' + '0'.repeat(32);
                    const fail = await sendAndCollect(
                        badSock,
                        buildPasswordMessage(fakeResp),
                        (m) => m.some(x => x.type === 'E')
                    );
                    expect(fail.find(m => m.type === 'E')?.fields?.C).toBe('28P01');
                } finally {
                    badSock.destroy();
                }
            }
        } finally {
            errSpy.mockRestore();
            await staticSrv.server.drainAndClose(1000);
        }

        // 3. Defense-in-depth in ProtocolHandler.completeStartup() for unknown roles in non-trust modes
        const mockSock = new MockSocket();
        const mockSess = { transaction: null };
        const handler = new ProtocolHandler(
            mockSock,
            (q, cb) => QueryProxy.execute(q, mockSess, cb),
            mockSess,
            new Authenticator(null, null, { method: 'auto' })
        );
        handler.startupParams = { user: 'vanished_role', database: 'relational' };
        expect(handler.completeStartup()).toBe(false);
        const { msgs } = parseMessages(mockSock.consumeOutput());
        expect(msgs[0]?.type).toBe('E');
        expect(msgs[0]?.fields?.C).toBe('28P01');
        expect(mockSock.ended).toBe(true);
    });

    test('pg_stat_activity redacts other users query and client_addr/client_port for non-superusers', async () => {
        const { server, port } = await startServer({ method: 'auto' });
        let pgSock;
        let aliceSock;
        try {
            pgSock = await connectSocket(port);
            await sendAndCollect(
                pgSock,
                buildStartupMessage({ user: 'postgres', database: 'relational' }),
                (m) => m.some(x => x.type === 'Z')
            );
            await sendAndCollect(
                pgSock,
                buildSimpleQuery("SELECT 'super_secret_admin_token';"),
                (m) => m.some(x => x.type === 'Z')
            );

            aliceSock = await connectSocket(port);
            const aliceAuth = await authenticateScram(aliceSock, 'sec266_alice', 'alice_pw', 'relational');
            expect(aliceAuth.find(m => m.type === 'Z')?.txStatus).toBe('I');

            // Non-superuser sees own query/client_addr/client_port, but postgres row is redacted
            const aliceAct = await sendAndCollect(
                aliceSock,
                buildSimpleQuery('SELECT usename, client_addr, client_port, query FROM pg_catalog.pg_stat_activity ORDER BY pid;'),
                (m) => m.some(x => x.type === 'Z')
            );
            const aliceRows = aliceAct.filter(m => m.type === 'D').map(m => m.values);
            const pgRowForAlice = aliceRows.find(r => r[0] === 'postgres');
            const ownRowForAlice = aliceRows.find(r => r[0] === 'sec266_alice');
            expect(pgRowForAlice).toBeDefined();
            expect(pgRowForAlice[1]).toBeNull();
            expect(pgRowForAlice[2]).toBeNull();
            expect(pgRowForAlice[3]).toBe('<insufficient privilege>');
            expect(ownRowForAlice).toBeDefined();
            expect(ownRowForAlice[1]).not.toBeNull();
            expect(ownRowForAlice[2]).not.toBeNull();
            expect(ownRowForAlice[3]).toContain('pg_stat_activity');

            // Superuser sees full details for all sessions
            const pgAct = await sendAndCollect(
                pgSock,
                buildSimpleQuery('SELECT usename, client_addr, client_port, query FROM pg_catalog.pg_stat_activity ORDER BY pid;'),
                (m) => m.some(x => x.type === 'Z')
            );
            const pgRows = pgAct.filter(m => m.type === 'D').map(m => m.values);
            const aliceRowForPg = pgRows.find(r => r[0] === 'sec266_alice');
            expect(aliceRowForPg[1]).not.toBeNull();
            expect(aliceRowForPg[2]).not.toBeNull();
            expect(aliceRowForPg[3]).toContain('pg_stat_activity');
        } finally {
            pgSock?.destroy();
            aliceSock?.destroy();
            await server.drainAndClose(1000);
        }
    });

    test('TLS upgrade uses shared SecureContext, removes raw data listener, and runs TLS data inside DatabaseManager context', async () => {
        const tlsConfig = parseTlsConfig({
            PG_SSL_MODE: 'require',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key')
        });
        const ca = await fs.readFile(path.join(certDir, 'server.crt'));
        const { server, port } = await startServer({ method: 'auto' }, tlsConfig);
        expect(server.tlsConfig.secureContext).toBeDefined();

        const createServerSpy = jest.spyOn(tls, 'createServer');
        try {
            const raw = await connectSocket(port);
            await new Promise((resolve, reject) => {
                raw.once('data', (b) => {
                    if (b.toString('ascii', 0, 1) === 'S') resolve();
                    else reject(new Error('Expected S for SSLRequest'));
                });
                raw.write(buildSslRequest());
            });

            const tlsSock = tls.connect({ socket: raw, ca, checkServerIdentity: () => undefined });
            await new Promise((resolve, reject) => {
                tlsSock.once('secureConnect', resolve);
                tlsSock.once('error', reject);
            });

            try {
                expect(createServerSpy).not.toHaveBeenCalled();

                const authMsgs = await authenticateScram(tlsSock, 'sec266_alice', 'alice_pw', 'relational');
                expect(authMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');

                // Raw ProtocolHandler listener was detached on upgrade and replaced on TLSSocket
                const connEntry = [...server.activeConnections][0];
                expect(raw.listeners('data')).not.toContain(connEntry.handler._onSocketData);
                expect(connEntry.handler.socket.listeners('data')).toContain(connEntry.handler._onSocketData);

                const qMsgs = await sendAndCollect(
                    tlsSock,
                    buildSimpleQuery('SELECT CURRENT_USER, current_database();'),
                    (m) => m.some(x => x.type === 'Z')
                );
                expect(qMsgs.find(m => m.type === 'D')?.values).toEqual(['sec266_alice', 'relational']);
            } finally {
                tlsSock.destroy();
            }
        } finally {
            createServerSpy.mockRestore();
            await server.drainAndClose(1000);
        }
    });

    test('PgWire returns SQLSTATE 42501 for denied sequence, SHOW/DESCRIBE, and log_min_duration_statement operations', async () => {
        await executeSql(parseSql('CREATE TABLE public.sec266_serial_tbl (id SERIAL PRIMARY KEY, v TEXT);'), adminSession);
        const { server, port } = await startServer({ method: 'scram-sha-256' });
        try {
            const sock = await connectSocket(port);
            try {
                await authenticateScram(sock, 'sec266_alice', 'alice_pw', 'relational');
                for (const sql of [
                    "SELECT nextval('public.sec266_serial_tbl_id_seq');",
                    "SELECT currval('public.sec266_serial_tbl_id_seq');",
                    "SELECT setval('public.sec266_serial_tbl_id_seq', 10);",
                    'DESCRIBE public.sec266_serial_tbl;',
                    'SHOW COLUMNS FROM public.sec266_serial_tbl;',
                    'SHOW TABLE STATS public.sec266_serial_tbl;',
                    'SHOW COLUMN STATS public.sec266_serial_tbl;',
                    'SET log_min_duration_statement = 0;'
                ]) {
                    const msgs = await sendAndCollect(sock, buildSimpleQuery(sql), (m) => m.some(x => x.type === 'Z'));
                    expect(msgs.find(m => m.type === 'E')?.fields?.C).toBe('42501');
                }
            } finally {
                sock.destroy();
            }
        } finally {
            await server.drainAndClose(1000);
        }
    });
});
