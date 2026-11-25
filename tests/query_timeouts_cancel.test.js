import net from 'node:net';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';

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

function buildCancelRequest(pid, secretKey) {
    const buf = Buffer.alloc(16);
    buf.writeUInt32BE(16, 0);
    buf.writeUInt32BE(80877102, 4);
    buf.writeInt32BE(pid, 8);
    buf.writeInt32BE(secretKey, 12);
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

function parseMessages(buf) {
    const msgs = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        if (offset + 1 + length > buf.length) break;
        const payload = buf.subarray(offset + 5, offset + 1 + length);
        offset += 1 + length;

        if (type === 'K') {
            msgs.push({
                type,
                pid: payload.readInt32BE(0),
                secretKey: payload.readInt32BE(4)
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
            msgs.push({ type });
        }
    }
    return msgs;
}

function connectClient(port) {
    return new Promise((resolve, reject) => {
        const sock = net.createConnection({ port, host: '127.0.0.1' });
        const chunks = [];
        let ready = false;
        let closed = false;

        const client = {
            sock,
            backendPid: null,
            secretKey: null,
            getMessages: () => parseMessages(Buffer.concat(chunks)),
            query: (sql, timeoutMs = 5000) => {
                const startCount = client.getMessages().length;
                return new Promise((res, rej) => {
                    const check = () => {
                        const recent = client.getMessages().slice(startCount);
                        if (recent.some((m) => m.type === 'Z')) {
                            cleanup();
                            res({ messages: recent });
                        }
                    };
                    const onData = () => check();
                    const onClose = () => {
                        const recent = client.getMessages().slice(startCount);
                        cleanup();
                        res({ messages: recent, closed: true });
                    };
                    const timer = setTimeout(() => {
                        cleanup();
                        rej(new Error(`Timed out waiting for query completion: ${sql}`));
                    }, timeoutMs);
                    const cleanup = () => {
                        clearTimeout(timer);
                        sock.off('data', onData);
                        sock.off('close', onClose);
                    };
                    sock.on('data', onData);
                    sock.on('close', onClose);
                    sock.write(buildSimpleQuery(sql));
                });
            },
            waitForMessage: (predicate, timeoutMs = 5000) => {
                return new Promise((res, rej) => {
                    const check = () => {
                        const match = client.getMessages().find(predicate);
                        if (match) {
                            cleanup();
                            res(match);
                        }
                    };
                    const timer = setTimeout(() => {
                        cleanup();
                        rej(new Error('Timed out waiting for PgWire message'));
                    }, timeoutMs);
                    const onClose = () => {
                        const match = client.getMessages().find(predicate);
                        cleanup();
                        if (match) res(match);
                        else rej(new Error('Socket closed before expected message arrived'));
                    };
                    const cleanup = () => {
                        clearTimeout(timer);
                        sock.off('data', check);
                        sock.off('close', onClose);
                    };
                    sock.on('data', check);
                    sock.on('close', onClose);
                    check();
                });
            },
            waitForClose: (timeoutMs = 5000) => {
                if (closed || sock.destroyed) return Promise.resolve();
                return new Promise((res, rej) => {
                    const timer = setTimeout(() => rej(new Error('Timed out waiting for close')), timeoutMs);
                    sock.once('close', () => {
                        clearTimeout(timer);
                        res();
                    });
                });
            },
            close: () => {
                if (!sock.destroyed) sock.destroy();
            }
        };

        sock.on('data', (chunk) => {
            chunks.push(chunk);
            if (!ready) {
                const msgs = client.getMessages();
                const backendKey = msgs.find((m) => m.type === 'K');
                if (backendKey) {
                    client.backendPid = backendKey.pid;
                    client.secretKey = backendKey.secretKey;
                }
                if (msgs.some((m) => m.type === 'Z')) {
                    ready = true;
                    resolve(client);
                }
            }
        });
        sock.once('close', () => {
            closed = true;
        });
        sock.once('error', (err) => {
            if (!ready) reject(err);
        });
        sock.once('connect', () => {
            sock.write(buildStartupMessage());
        });
    });
}

function sendCancelRequest(port, pid, secretKey) {
    return new Promise((resolve, reject) => {
        const sock = net.createConnection({ port, host: '127.0.0.1' });
        const replyChunks = [];
        sock.on('data', (c) => replyChunks.push(c));
        sock.once('error', reject);
        sock.once('close', () => resolve(Buffer.concat(replyChunks)));
        sock.once('connect', () => {
            sock.write(buildCancelRequest(pid, secretKey));
        });
    });
}

describe('Query Timeouts & PgWire CancelRequest (#224)', () => {
    let tempDir;
    let shutdown;
    let PgWireServer;
    let server;
    let port;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-timeouts-cancel-'));
        process.env.DATA_DIR = path.join(tempDir, 'data');

        const engineMod = await import('../execution-engine/index.js');
        shutdown = engineMod.shutdown;
        const srvMod = await import('../networking/pgwire/PgWireServer.js');
        PgWireServer = srvMod.PgWireServer;

        server = new PgWireServer(0, '127.0.0.1', 0);
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        port = server.server.address().port;

        const setup = await connectClient(port);
        await setup.query('CREATE TABLE lock_timeout_test (id INT PRIMARY KEY, val INT)');
        await setup.query('INSERT INTO lock_timeout_test VALUES (1, 10)');
        await setup.query('CREATE TABLE cpu_nums (id INT PRIMARY KEY)');
        const vals = Array.from({ length: 250 }, (_, i) => `(${i + 1})`).join(', ');
        await setup.query(`INSERT INTO cpu_nums VALUES ${vals}`);
        setup.close();
    });

    afterAll(async () => {
        if (server) {
            await server.drainAndClose(500);
        }
        if (shutdown) {
            await shutdown();
        }
        await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {});
    });

    test('enforces statement_timeout on PG_SLEEP, keeps session alive, and aborts open transaction', async () => {
        const client = await connectClient(port);
        try {
            await client.query("SET statement_timeout = '120ms'");

            const started = Date.now();
            const sleepRes = await client.query('SELECT PG_SLEEP(2)');
            const elapsed = Date.now() - started;

            expect(elapsed).toBeLessThan(800);
            const errMsg = sleepRes.messages.find((m) => m.type === 'E');
            expect(errMsg).toBeTruthy();
            expect(errMsg.fields.C).toBe('57014');
            expect(errMsg.fields.M).toMatch(/statement timeout/i);

            // Session remains usable after statement timeout
            await client.query('SET statement_timeout = 0');
            const okRes = await client.query('SELECT 1 AS ok');
            const row = okRes.messages.find((m) => m.type === 'D');
            expect(row.values).toEqual(['1']);

            // Statement timeout inside transaction marks transaction aborted (25P02) and ROLLBACK restores SET LOCAL
            await client.query('BEGIN');
            await client.query("SET LOCAL statement_timeout = '100ms'");
            const txSleep = await client.query('SELECT PG_SLEEP(2)');
            expect(txSleep.messages.find((m) => m.type === 'E')?.fields.C).toBe('57014');

            const abortedRes = await client.query('SELECT 1');
            expect(abortedRes.messages.find((m) => m.type === 'E')?.fields.C).toBe('25P02');

            await client.query('ROLLBACK');
            const gucRes = await client.query('SHOW statement_timeout');
            expect(gucRes.messages.find((m) => m.type === 'D')?.values).toEqual(['0']);
        } finally {
            client.close();
        }
    });

    test('statement_timeout cancels queries blocked waiting on a row lock (57014)', async () => {
        const holder = await connectClient(port);
        const waiter = await connectClient(port);
        try {
            await holder.query('BEGIN');
            await holder.query('SELECT * FROM lock_timeout_test WHERE id = 1 FOR UPDATE');

            await waiter.query("SET statement_timeout = '120ms'");
            const started = Date.now();
            const res = await waiter.query('SELECT * FROM lock_timeout_test WHERE id = 1 FOR UPDATE');
            const elapsed = Date.now() - started;

            expect(elapsed).toBeLessThan(800);
            const err = res.messages.find((m) => m.type === 'E');
            expect(err).toBeTruthy();
            expect(err.fields.C).toBe('57014');

            // Holder's lock and transaction remain intact
            const upd = await holder.query('UPDATE lock_timeout_test SET val = 20 WHERE id = 1');
            expect(upd.messages.find((m) => m.type === 'C')?.tag).toBe('UPDATE 1');
            await holder.query('COMMIT');
        } finally {
            holder.close();
            waiter.close();
        }
    });

    test('statement_timeout cooperatively cancels CPU-bound cross joins (57014)', async () => {
        const client = await connectClient(port);
        try {
            await client.query("SET statement_timeout = '80ms'");
            const started = Date.now();
            const res = await client.query(
                'SELECT COUNT(*) FROM cpu_nums a CROSS JOIN cpu_nums b CROSS JOIN cpu_nums c'
            );
            const elapsed = Date.now() - started;

            expect(elapsed).toBeLessThan(1500);
            const err = res.messages.find((m) => m.type === 'E');
            expect(err).toBeTruthy();
            expect(err.fields.C).toBe('57014');
        } finally {
            client.close();
        }
    });

    test('enforces idle_in_transaction_session_timeout (25P03), releases locks, and keeps active txs alive', async () => {
        const idleConn = await connectClient(port);
        const checker = await connectClient(port);
        const activeConn = await connectClient(port);

        try {
            // Idle outside transaction must NOT be terminated
            await idleConn.query("SET idle_in_transaction_session_timeout = '120ms'");
            await sleep(200);
            const ping = await idleConn.query('SELECT 7');
            expect(ping.messages.find((m) => m.type === 'D')?.values).toEqual(['7']);

            // Active transaction running queries every 60ms stays alive past 150ms total
            await activeConn.query("SET idle_in_transaction_session_timeout = '150ms'");
            await activeConn.query('BEGIN');
            await sleep(60);
            await activeConn.query('SELECT 1');
            await sleep(60);
            await activeConn.query('SELECT 2');
            await sleep(60);
            const commitRes = await activeConn.query('COMMIT');
            expect(commitRes.messages.find((m) => m.type === 'C')?.tag).toBe('COMMIT');

            // Idle inside transaction holding a lock terminates with FATAL 25P03 and releases lock
            await idleConn.query('BEGIN');
            await idleConn.query('SELECT * FROM lock_timeout_test WHERE id = 1 FOR UPDATE');

            const fatalErr = await idleConn.waitForMessage((m) => m.type === 'E' && m.fields.C === '25P03');
            expect(fatalErr.fields.S).toBe('FATAL');
            expect(fatalErr.fields.C).toBe('25P03');
            await idleConn.waitForClose();

            // Checker can now acquire lock on id = 1 immediately
            const lockRes = await checker.query('SELECT val FROM lock_timeout_test WHERE id = 1 FOR UPDATE', 1000);
            expect(lockRes.messages.find((m) => m.type === 'D')?.values).toEqual(['20']);
        } finally {
            idleConn.close();
            checker.close();
            activeConn.close();
        }
    });

    test('PgWire CancelRequest verifies secretKey, cancels PG_SLEEP and lock waits with 57014, and keeps connection alive', async () => {
        const client = await connectClient(port);
        const holder = await connectClient(port);
        const waiter = await connectClient(port);

        try {
            expect(client.backendPid).toBeGreaterThan(0);
            expect(client.secretKey).toBeGreaterThan(0);

            // 1. Cancel PG_SLEEP(2); mismatched secretKey must be ignored
            const sleepQueryPromise = client.query('SELECT PG_SLEEP(2)');
            await sleep(60);

            const badReply = await sendCancelRequest(port, client.backendPid, client.secretKey ^ 0x1234);
            expect(badReply.length).toBe(0);
            await sleep(80);
            // Still in flight (not yet resolved after wrong secretKey)
            let settledEarly = false;
            await Promise.race([
                sleepQueryPromise.then(() => { settledEarly = true; }),
                sleep(20)
            ]);
            expect(settledEarly).toBe(false);

            const goodReply = await sendCancelRequest(port, client.backendPid, client.secretKey);
            expect(goodReply.length).toBe(0);

            const cancelRes = await sleepQueryPromise;
            const err = cancelRes.messages.find((m) => m.type === 'E');
            expect(err).toBeTruthy();
            expect(err.fields.C).toBe('57014');
            expect(err.fields.M).toMatch(/user request/i);

            // Connection stays alive after CancelRequest
            const postCancel = await client.query('SELECT 42');
            expect(postCancel.messages.find((m) => m.type === 'D')?.values).toEqual(['42']);

            // 2. Cancel blocked FOR UPDATE lock wait
            await holder.query('BEGIN');
            await holder.query('SELECT * FROM lock_timeout_test WHERE id = 1 FOR UPDATE');

            const lockWaitPromise = waiter.query('SELECT * FROM lock_timeout_test WHERE id = 1 FOR UPDATE');
            await sleep(60);
            await sendCancelRequest(port, waiter.backendPid, waiter.secretKey);

            const waitCancelRes = await lockWaitPromise;
            expect(waitCancelRes.messages.find((m) => m.type === 'E')?.fields.C).toBe('57014');
            await holder.query('COMMIT');
        } finally {
            client.close();
            holder.close();
            waiter.close();
        }
    });
});
