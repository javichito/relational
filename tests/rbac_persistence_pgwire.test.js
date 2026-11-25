import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { DatabaseManager, DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import {
    hasDatabasePrivilege,
    hasSchemaPrivilege,
    hasRelationPrivilege,
    hasGrantOption
} from '../execution-engine/AccessControl.js';
import parseSql from '../parser/index.js';
import executeSql, { shutdown, getDatabaseManager } from '../execution-engine/index.js';
import { PgWireServer } from '../networking/pgwire/PgWireServer.js';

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

function buildSimpleQuery(sql) {
    const strBuf = Buffer.from(`${sql}\0`, 'utf8');
    const frame = Buffer.alloc(5 + strBuf.length);
    frame.write('Q', 0, 1, 'ascii');
    frame.writeUInt32BE(4 + strBuf.length, 1);
    strBuf.copy(frame, 5);
    return frame;
}

function buildParse(name, query, paramOids = []) {
    const nameBuf = Buffer.from(`${name}\0`, 'utf8');
    const queryBuf = Buffer.from(`${query}\0`, 'utf8');
    const counts = Buffer.alloc(2 + paramOids.length * 4);
    counts.writeInt16BE(paramOids.length, 0);
    paramOids.forEach((oid, idx) => counts.writeInt32BE(oid, 2 + idx * 4));
    const payload = Buffer.concat([nameBuf, queryBuf, counts]);
    const header = Buffer.alloc(5);
    header.write('P', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildBind(portal, stmt) {
    const payload = Buffer.concat([
        Buffer.from(`${portal}\0`, 'utf8'),
        Buffer.from(`${stmt}\0`, 'utf8'),
        Buffer.from([0, 0, 0, 0, 0, 0])
    ]);
    const header = Buffer.alloc(5);
    header.write('B', 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildExecute(portal, maxRows = 0) {
    const pBuf = Buffer.from(`${portal}\0`, 'utf8');
    const tail = Buffer.alloc(4);
    tail.writeInt32BE(maxRows, 0);
    const header = Buffer.alloc(5);
    header.write('E', 0, 1, 'ascii');
    header.writeUInt32BE(4 + pBuf.length + 4, 1);
    return Buffer.concat([header, pBuf, tail]);
}

function buildSync() {
    const buf = Buffer.alloc(5);
    buf.write('S', 0, 1, 'ascii');
    buf.writeUInt32BE(4, 1);
    return buf;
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
        } else if (type === 'S') {
            const nameEnd = payload.indexOf(0, 0);
            const valEnd = payload.indexOf(0, nameEnd + 1);
            msgs.push({
                type,
                name: payload.toString('utf8', 0, nameEnd),
                value: payload.toString('utf8', nameEnd + 1, valEnd)
            });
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

async function authenticateScram(socket, user, password, database = 'relational') {
    const startMsgs = await sendAndCollect(
        socket,
        buildStartupMessage({ user, database }),
        (m) => m.some(x => (x.type === 'R' && (x.authType === 10 || x.authType === 0)) || x.type === 'E')
    );
    const saslInit = startMsgs.find(m => m.type === 'R' && m.authType === 10);
    if (!saslInit) return startMsgs;

    const clientNonce = crypto.randomBytes(18).toString('base64');
    const gs2Header = 'n,,';
    const clientFirstBare = `n=${user},r=${clientNonce}`;
    const clientFirstMessage = `${gs2Header}${clientFirstBare}`;

    const contMsgs = await sendAndCollect(
        socket,
        buildSaslInitialResponse('SCRAM-SHA-256', clientFirstMessage),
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
    const clientFinalMessage = `${clientFinalWithoutProof},p=${clientProof.toString('base64')}`;

    return await sendAndCollect(
        socket,
        buildSaslResponse(clientFinalMessage),
        (m) => m.some(x => x.type === 'Z' || x.type === 'E')
    );
}

describe('RBAC Persistence and PgWire Enforcement (#220)', () => {
    afterAll(async () => {
        const admin = { searchPath: ['public'], currentDatabase: DEFAULT_DATABASE, user: 'postgres' };
        await executeSql(parseSql('GRANT CONNECT ON DATABASE relational TO PUBLIC'), admin).catch(() => {});
        await executeSql(parseSql('DROP TABLE IF EXISTS public.rbac_e2e_secret'), admin).catch(() => {});
        await executeSql(parseSql('DROP ROLE IF EXISTS rbac_e2e_role'), admin).catch(() => {});
        await executeSql(parseSql('DROP ROLE IF EXISTS rbac_e2e_user'), admin).catch(() => {});
        await shutdown();
    });

    test('persists owners, object ACLs, grant options, revoked PUBLIC ACLs, and scrubbed dropped roles across restart and compactManifest', async () => {
        const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rbac-persist-'));
        try {
            let mgr = new DatabaseManager(tmpDir);
            await mgr.open();
            try {
                await mgr.createRole('app_owner', { password: 'pw', canLogin: true });
                await mgr.createRole('app_reader', { password: 'pw', canLogin: true });
                await mgr.createDatabase('app_db', false, { owner: 'app_owner' });

                const dbMeta = mgr.getDatabaseMeta('app_db');
                await mgr.updateDatabaseAcl(
                    'app_db',
                    new Map([['app_reader', new Set(['CONNECT'])]]),
                    new Map()
                );
                expect(dbMeta).toBeDefined();

                const defaultDb = mgr.getDatabase(DEFAULT_DATABASE);
                // Simulate REVOKE CREATE ON SCHEMA public FROM PUBLIC + GRANT USAGE to app_reader
                await defaultDb.catalog.updateObjectAcl(
                    'SCHEMA',
                    'public',
                    'public',
                    new Map([['PUBLIC', new Set(['USAGE'])], ['app_reader', new Set(['USAGE'])]]),
                    new Map()
                );

                const appSchema = await defaultDb.catalog.createSchema('app_ns', { owner: 'app_owner' });
                await defaultDb.catalog.updateObjectAcl(
                    'SCHEMA',
                    'app_ns',
                    'app_ns',
                    new Map([['app_reader', new Set(['USAGE'])]]),
                    new Map([['app_reader', new Set(['USAGE'])]])
                );
                expect(appSchema.owner).toBe('app_owner');

                const tbl = await defaultDb.catalog.createTable(
                    'app_ns',
                    'records',
                    [{ name: 'id', dataType: 'INTEGER', primaryKey: true }],
                    { owner: 'app_owner' }
                );
                await defaultDb.catalog.updateObjectAcl(
                    'TABLE',
                    'app_ns',
                    'records',
                    new Map([['app_reader', new Set(['SELECT'])]]),
                    new Map([['app_reader', new Set(['SELECT'])]])
                );
                expect(tbl.owner).toBe('app_owner');

                const vw = await defaultDb.catalog.createView(
                    'app_ns',
                    'records_v',
                    'SELECT id FROM app_ns.records',
                    [{ name: 'id', dataType: 'INTEGER' }],
                    null,
                    false,
                    false,
                    { owner: 'app_owner' }
                );
                await defaultDb.catalog.updateObjectAcl(
                    'VIEW',
                    'app_ns',
                    'records_v',
                    new Map([['app_reader', new Set(['SELECT'])]]),
                    new Map()
                );
                expect(vw.owner).toBe('app_owner');

                // Persist compact snapshot
                await defaultDb.catalog.compactManifest();
            } finally {
                await mgr.closeAll();
            }

            // Re-open fresh DatabaseManager from disk and verify everything survived
            mgr = new DatabaseManager(tmpDir);
            await mgr.open();
            try {
                expect(mgr.getDatabaseMeta('app_db').owner).toBe('app_owner');
                // Empty PUBLIC on app_db must stay revoked rather than falling back to defaults
                expect(hasDatabasePrivilege(mgr, 'app_db', 'nobody_else', 'CONNECT')).toBe(false);
                expect(hasDatabasePrivilege(mgr, 'app_db', 'app_reader', 'CONNECT')).toBe(true);

                const cat = mgr.getDatabase(DEFAULT_DATABASE).catalog;
                const pubSchema = cat.getSchema('public');
                expect(pubSchema.aclModified).toBe(true);
                expect(hasSchemaPrivilege(mgr, pubSchema, 'app_reader', 'CREATE')).toBe(false);
                expect(hasSchemaPrivilege(mgr, pubSchema, 'app_reader', 'USAGE')).toBe(true);

                const appNs = cat.getSchema('app_ns');
                expect(appNs.owner).toBe('app_owner');
                expect(hasSchemaPrivilege(mgr, appNs, 'app_reader', 'USAGE')).toBe(true);
                expect(hasGrantOption(mgr, appNs.grantOptions, 'app_reader', 'USAGE')).toBe(true);

                const tbl = cat.resolveTable('app_ns', 'records');
                expect(tbl.owner).toBe('app_owner');
                expect(hasRelationPrivilege(mgr, tbl, 'app_reader', 'SELECT')).toBe(true);
                expect(hasRelationPrivilege(mgr, tbl, 'app_reader', 'INSERT')).toBe(false);
                expect(hasGrantOption(mgr, tbl.grantOptions, 'app_reader', 'SELECT')).toBe(true);

                const vw = cat.resolveView('app_ns', 'records_v');
                expect(vw.owner).toBe('app_owner');
                expect(hasRelationPrivilege(mgr, vw, 'app_reader', 'SELECT')).toBe(true);

                // Dropping app_reader scrubs its ACL entries durably
                await mgr.dropRole('app_reader');
                await mgr.createRole('app_reader', { password: 'pw', canLogin: true });
                expect(hasDatabasePrivilege(mgr, 'app_db', 'app_reader', 'CONNECT')).toBe(false);
                expect(hasRelationPrivilege(mgr, cat.resolveTable('app_ns', 'records'), 'app_reader', 'SELECT')).toBe(false);
            } finally {
                await mgr.closeAll();
            }
        } finally {
            await fs.rm(tmpDir, { recursive: true, force: true });
        }
    });

    test('enforces SCRAM PgWire ParameterStatus, SQLSTATE 42501, Extended Query runtime check, and CONNECT denial', async () => {
        const admin = { searchPath: ['public'], currentDatabase: DEFAULT_DATABASE, user: 'postgres' };
        await executeSql(parseSql("CREATE ROLE rbac_e2e_user LOGIN PASSWORD 'pw';"), admin);
        await executeSql(parseSql('CREATE ROLE rbac_e2e_role NOLOGIN;'), admin);
        await executeSql(parseSql('GRANT rbac_e2e_role TO rbac_e2e_user;'), admin);
        await executeSql(parseSql('CREATE TABLE public.rbac_e2e_secret (id INTEGER PRIMARY KEY, val TEXT);'), admin);
        await executeSql(parseSql("INSERT INTO public.rbac_e2e_secret VALUES (1, 'hidden');"), admin);
        await executeSql(parseSql('GRANT SELECT ON public.rbac_e2e_secret TO rbac_e2e_role;'), admin);
        // Set user NOINHERIT so Parse succeeds before SET ROLE, and Execute checks at runtime
        await executeSql(parseSql('ALTER ROLE rbac_e2e_user NOINHERIT;'), admin);

        const server = new PgWireServer(0, '127.0.0.1', 0, { method: 'scram-sha-256' });
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const port = server.server.address().port;

        try {
            const sock = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => sock.once('connect', resolve));
            try {
                const authMsgs = await authenticateScram(sock, 'rbac_e2e_user', 'pw', DEFAULT_DATABASE);
                expect(authMsgs.find(m => m.type === 'Z')?.txStatus).toBe('I');
                const isSuParam = authMsgs.find(m => m.type === 'S' && m.name === 'is_superuser');
                const sessAuthParam = authMsgs.find(m => m.type === 'S' && m.name === 'session_authorization');
                expect(isSuParam?.value).toBe('off');
                expect(sessAuthParam?.value).toBe('rbac_e2e_user');

                // Unauthorized CREATE DATABASE / CREATE ROLE / SELECT / SET SESSION AUTHORIZATION fail with 42501
                for (const badSql of [
                    'CREATE DATABASE nope_db;',
                    'CREATE ROLE nope_role LOGIN;',
                    'SET SESSION AUTHORIZATION postgres;',
                    'SELECT id FROM public.rbac_e2e_secret;'
                ]) {
                    const res = await sendAndCollect(
                        sock,
                        buildSimpleQuery(badSql),
                        (m) => m.some(x => x.type === 'Z')
                    );
                    const err = res.find(m => m.type === 'E');
                    expect(err?.fields?.C).toBe('42501');
                }

                // Extended Query Parse before SET ROLE must succeed, Bind/Execute fails with 42501 until SET ROLE
                const parseMsgs = await sendAndCollect(
                    sock,
                    Buffer.concat([
                        buildParse('st_secret', 'SELECT val FROM public.rbac_e2e_secret WHERE id = 1'),
                        buildSync()
                    ]),
                    (m) => m.some(x => x.type === 'Z')
                );
                expect(parseMsgs.some(m => m.type === 'E')).toBe(false);

                const deniedExec = await sendAndCollect(
                    sock,
                    Buffer.concat([buildBind('p1', 'st_secret'), buildExecute('p1', 0), buildSync()]),
                    (m) => m.some(x => x.type === 'Z')
                );
                expect(deniedExec.find(m => m.type === 'E')?.fields?.C).toBe('42501');

                // SET ROLE rbac_e2e_role -> cached prepared statement now succeeds at Execute
                await sendAndCollect(
                    sock,
                    buildSimpleQuery('SET ROLE rbac_e2e_role;'),
                    (m) => m.some(x => x.type === 'Z')
                );
                const allowedExec = await sendAndCollect(
                    sock,
                    Buffer.concat([buildBind('p2', 'st_secret'), buildExecute('p2', 0), buildSync()]),
                    (m) => m.some(x => x.type === 'Z')
                );
                expect(allowedExec.find(m => m.type === 'D')?.values).toEqual(['hidden']);
                expect(allowedExec.find(m => m.type === 'C')?.tag).toBe('SELECT 1');
            } finally {
                sock.destroy();
            }

            // Revoke CONNECT FROM PUBLIC and verify new non-superuser startup fails with FATAL 42501
            await executeSql(parseSql('REVOKE CONNECT ON DATABASE relational FROM PUBLIC;'), admin);
            const deniedSock = net.createConnection({ host: '127.0.0.1', port });
            await new Promise((resolve) => deniedSock.once('connect', resolve));
            try {
                const startMsgs = await authenticateScram(deniedSock, 'rbac_e2e_user', 'pw', DEFAULT_DATABASE);
                const err = startMsgs.find(m => m.type === 'E');
                expect(err?.fields?.S).toBe('FATAL');
                expect(err?.fields?.C).toBe('42501');
                expect(getDatabaseManager().getRole('rbac_e2e_user')).not.toBeNull();
            } finally {
                deniedSock.destroy();
                await executeSql(parseSql('GRANT CONNECT ON DATABASE relational TO PUBLIC;'), admin);
            }
        } finally {
            await new Promise((resolve) => server.server.close(resolve));
        }
    });
});
