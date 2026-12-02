import http from 'node:http';
import net from 'node:net';
import { parseLogConfig, parseAdminServerConfig } from '../utils/config.js';
import { Logger, configureLogger, logSlowQuery } from '../utils/Logger.js';
import { MetricsRegistry, getMetricsRegistry } from '../utils/MetricsRegistry.js';
import { AdminServer } from '../networking/http/AdminServer.js';
import { PgWireServer } from '../networking/pgwire/PgWireServer.js';
import parseSql from '../parser/index.js';
import executeSql, { getDatabaseManager, shutdown } from '../execution-engine/index.js';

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

        if (type === 'D') {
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
        } else if (type === 'T') {
            const fieldCount = payload.readInt16BE(0);
            const fields = [];
            let p = 2;
            for (let i = 0; i < fieldCount; i++) {
                const end = payload.indexOf(0, p);
                fields.push(payload.toString('utf8', p, end));
                p = end + 1 + 18;
            }
            msgs.push({ type, fields });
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

class WireClient {
    constructor(socket) {
        this.socket = socket;
        this.buf = Buffer.alloc(0);
        this.waiter = null;
        this.msgs = [];
        socket.on('data', (chunk) => {
            this.buf = Buffer.concat([this.buf, chunk]);
            const { msgs, rest } = parseMessages(this.buf);
            this.buf = rest;
            this.msgs.push(...msgs);
            this._checkWaiter();
        });
    }

    _checkWaiter() {
        if (!this.waiter) return;
        if (this.waiter.stopFn(this.msgs)) {
            const { resolve, timer } = this.waiter;
            const out = this.msgs.splice(0, this.msgs.length);
            this.waiter = null;
            clearTimeout(timer);
            resolve(out);
        }
    }

    waitUntil(stopFn, timeoutMs = 5000) {
        if (stopFn(this.msgs)) {
            return Promise.resolve(this.msgs.splice(0, this.msgs.length));
        }
        return new Promise((resolve, reject) => {
            const timer = setTimeout(() => {
                this.waiter = null;
                reject(new Error(`WireClient timeout (msgs: ${this.msgs.map(m => m.type).join(',')})`));
            }, timeoutMs);
            this.waiter = { stopFn, resolve, timer };
        });
    }

    sendQuery(sql) {
        const p = this.waitUntil((m) => m.some(x => x.type === 'Z'));
        this.socket.write(buildSimpleQuery(sql));
        return p;
    }

    close() {
        if (this.waiter) {
            clearTimeout(this.waiter.timer);
            this.waiter = null;
        }
        this.socket.destroy();
    }
}

async function connectPgWire(port, user = 'postgres', database = 'relational') {
    const sock = net.createConnection({ host: '127.0.0.1', port });
    await new Promise((resolve) => sock.once('connect', resolve));
    const client = new WireClient(sock);
    const p = client.waitUntil((m) => m.some(x => x.type === 'Z' || x.type === 'E'));
    sock.write(buildStartupMessage({ user, database }));
    const msgs = await p;
    if (msgs.some(m => m.type === 'E')) {
        client.close();
        throw new Error(`Startup failed: ${JSON.stringify(msgs)}`);
    }
    return client;
}

function httpRequest(port, method, urlPath) {
    return new Promise((resolve, reject) => {
        const req = http.request({ host: '127.0.0.1', port, path: urlPath, method }, (res) => {
            const chunks = [];
            res.on('data', (c) => chunks.push(c));
            res.on('end', () => {
                resolve({
                    status: res.statusCode,
                    headers: res.headers,
                    body: Buffer.concat(chunks).toString('utf8')
                });
            });
        });
        req.on('error', reject);
        req.end();
    });
}

describe('Server-Wide Production Observability (#227)', () => {
    afterAll(async () => {
        configureLogger({ level: 'info', format: 'text', minDurationStatementMs: -1, sink: null });
        const admin = { searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
        await executeSql(parseSql('DROP TABLE IF EXISTS public.obs_lock_tbl'), admin).catch(() => {});
        await shutdown();
    });

    test('parses log and admin server configs with validation', () => {
        expect(parseLogConfig({ NODE_ENV: 'production' })).toEqual({
            level: 'info',
            format: 'json',
            minDurationStatementMs: -1
        });
        expect(parseLogConfig({ LOG_LEVEL: 'debug', LOG_FORMAT: 'text', LOG_MIN_DURATION_STATEMENT: '250' })).toEqual({
            level: 'debug',
            format: 'text',
            minDurationStatementMs: 250
        });
        expect(() => parseLogConfig({ LOG_LEVEL: 'verbose' })).toThrow(/Invalid LOG_LEVEL/);
        expect(() => parseLogConfig({ LOG_FORMAT: 'xml' })).toThrow(/Invalid LOG_FORMAT/);
        expect(() => parseLogConfig({ LOG_MIN_DURATION_STATEMENT: '-2' })).toThrow(/Invalid LOG_MIN_DURATION_STATEMENT/);

        expect(parseAdminServerConfig({})).toEqual({ enabled: false, port: 0, host: '127.0.0.1' });
        expect(parseAdminServerConfig({ METRICS_PORT: '9100', METRICS_HOST: '0.0.0.0' })).toEqual({
            enabled: true,
            port: 9100,
            host: '0.0.0.0'
        });
        expect(parseAdminServerConfig({ HEALTH_PORT: '8080' })).toEqual({
            enabled: true,
            port: 8080,
            host: '127.0.0.1'
        });
        expect(() => parseAdminServerConfig({ METRICS_PORT: '70000' })).toThrow(/Invalid METRICS_PORT/);
    });

    test('structured Logger emits filtered JSON/text logs and slow-query entries via log_min_duration_statement', async () => {
        const emitted = [];
        const logger = new Logger({
            level: 'warn',
            format: 'json',
            component: 'test',
            sink: (line, entry) => emitted.push({ line, entry })
        });
        logger.info('ignored_info');
        logger.warn('kept_warn', { detail: 42 });
        expect(emitted).toHaveLength(1);
        expect(JSON.parse(emitted[0].line)).toMatchObject({
            level: 'warn',
            component: 'test',
            msg: 'kept_warn',
            detail: 42
        });

        const child = logger.child({ component: 'worker', pid: 7 });
        logger.setLevel('info');
        child.info('child_msg');
        expect(emitted).toHaveLength(2);
        expect(emitted[1].entry).toMatchObject({ component: 'worker', pid: 7, msg: 'child_msg' });

        // Test SQL truncation & slow-query helper
        const longSql = 'SELECT ' + 'x'.repeat(2100);
        logSlowQuery(logger, { durationMs: 5, thresholdMs: 50, sql: 'SELECT 1' });
        expect(emitted).toHaveLength(2);
        logSlowQuery(logger, { durationMs: 60.25, thresholdMs: 50, sql: longSql, pid: 12, rowCount: 3 });
        expect(emitted).toHaveLength(3);
        expect(emitted[2].entry.event).toBe('slow_query');
        expect(emitted[2].entry.sql.endsWith('...')).toBe(true);
        expect(emitted[2].entry.sql.length).toBeLessThan(2100);

        // Live SET log_min_duration_statement = 0 via executeSql captures query log in global logger
        const captured = [];
        configureLogger({
            level: 'info',
            format: 'json',
            sink: (_line, entry) => captured.push(entry)
        });
        try {
            const sess = { searchPath: ['public'], currentDatabase: 'relational', user: 'postgres', backendPid: 99 };
            await executeSql(parseSql('SET log_min_duration_statement = 0'), sess);
            await executeSql(parseSql('SELECT 42 AS answer'), sess, null, [], { returnObject: true, rawSql: 'SELECT 42 AS answer' });
            const slowEntry = captured.find(e => e.event === 'slow_query' && e.sql === 'SELECT 42 AS answer');
            expect(slowEntry).toBeDefined();
            expect(slowEntry.pid).toBe(99);
            expect(slowEntry.row_count).toBe(1);
            expect(slowEntry.duration_ms).toBeGreaterThanOrEqual(0);
        } finally {
            configureLogger({ level: 'info', format: 'text', minDurationStatementMs: -1, sink: null });
        }
    });

    test('AdminServer serves /healthz, /readyz lifecycle, and Prometheus /metrics with runtime counters', async () => {
        const registry = new MetricsRegistry();
        registry.recordQuery('SELECT', 'ok', 0.002);
        registry.recordTransaction('commit');
        registry.recordErrorSqlState('40P01');
        registry.recordErrorSqlState('40001');
        registry.recordErrorSqlState('55P03');
        registry.recordErrorSqlState('57014');

        const admin = new AdminServer({
            port: 0,
            host: '127.0.0.1',
            databaseManager: getDatabaseManager(),
            metricsRegistry: registry
        });
        const { port } = await admin.start();
        try {
            // /readyz returns 503 until setReady(true)
            const rInit = await httpRequest(port, 'GET', '/readyz');
            expect(rInit.status).toBe(503);
            expect(JSON.parse(rInit.body)).toMatchObject({ status: 'not_ready', reason: 'initializing' });

            admin.setReady(true);
            const rReady = await httpRequest(port, 'GET', '/readyz');
            expect(rReady.status).toBe(200);
            expect(JSON.parse(rReady.body).databases).toContain('relational');

            const rHealth = await httpRequest(port, 'GET', '/healthz');
            expect(rHealth.status).toBe(200);
            expect(JSON.parse(rHealth.body).status).toBe('ok');

            const rMetrics = await httpRequest(port, 'GET', '/metrics');
            expect(rMetrics.status).toBe(200);
            expect(rMetrics.headers['content-type']).toMatch(/text\/plain; version=0\.0\.4/);
            expect(rMetrics.body).toContain('relational_queries_total{command="SELECT",status="ok"} 1');
            expect(rMetrics.body).toContain('relational_query_duration_seconds_bucket{le="0.005"} 1');
            expect(rMetrics.body).toContain('relational_transactions_total{outcome="commit"} 1');
            expect(rMetrics.body).toContain('relational_deadlocks_total 1');
            expect(rMetrics.body).toContain('relational_serialization_conflicts_total 1');
            expect(rMetrics.body).toContain('relational_lock_timeouts_total 1');
            expect(rMetrics.body).toContain('relational_query_cancellations_total 1');
            expect(rMetrics.body).toContain('relational_wal_bytes{database="relational"}');
            expect(rMetrics.body).toContain('relational_lsm_sstables_count{database="relational"}');
            expect(rMetrics.body).toContain('relational_locks_held{database="relational"}');
            expect(rMetrics.body).toContain('relational_nodejs_heap_used_bytes');
            expect(rMetrics.body).toContain('relational_nodejs_eventloop_lag_seconds{quantile="p95"}');

            const rNotFound = await httpRequest(port, 'GET', '/unknown');
            expect(rNotFound.status).toBe(404);
            const rMethod = await httpRequest(port, 'POST', '/metrics');
            expect(rMethod.status).toBe(405);

            admin.beginShutdown();
            const rShut = await httpRequest(port, 'GET', '/readyz');
            expect(rShut.status).toBe(503);
            expect(JSON.parse(rShut.body)).toMatchObject({ status: 'not_ready', reason: 'shutting_down' });
        } finally {
            await admin.close();
        }
    });

    test('exposes multi-client pg_stat_activity, pg_locks contention, and AdminServer /metrics end-to-end', async () => {
        getMetricsRegistry().reset();
        const server = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' });
        await new Promise((resolve) => {
            server.start();
            server.server.once('listening', resolve);
        });
        const pgPort = server.server.address().port;

        const admin = new AdminServer({
            port: 0,
            host: '127.0.0.1',
            databaseManager: getDatabaseManager(),
            metricsRegistry: getMetricsRegistry()
        });
        const { port: adminPort } = await admin.start();
        admin.setReady(true);

        let c1;
        let c2;
        let c3;
        try {
            c1 = await connectPgWire(pgPort, 'postgres', 'relational');
            c2 = await connectPgWire(pgPort, 'postgres', 'relational');
            c3 = await connectPgWire(pgPort, 'postgres', 'relational');

            await c1.sendQuery('CREATE TABLE public.obs_lock_tbl (id INTEGER PRIMARY KEY, val TEXT);');
            await c1.sendQuery("INSERT INTO public.obs_lock_tbl VALUES (1, 'initial');");

            // Client 1 locks row 1 exclusively inside an open transaction
            await c1.sendQuery('BEGIN;');
            await c1.sendQuery('SELECT id FROM public.obs_lock_tbl WHERE id = 1 FOR UPDATE;');

            // Client 2 starts a blocked UPDATE on row 1
            await c2.sendQuery('BEGIN;');
            const c2UpdatePromise = c2.sendQuery("UPDATE public.obs_lock_tbl SET val = 'blocked' WHERE id = 1;");

            // Wait via Client 3 until pg_locks reflects both holder (granted=true) and waiter (granted=false)
            let lockRows = [];
            for (let attempt = 0; attempt < 40; attempt++) {
                const res = await c3.sendQuery(
                    "SELECT l.pid, l.mode, l.granted FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_class c ON c.oid = l.relation WHERE c.relname = 'obs_lock_tbl' AND l.locktype = 'tuple' ORDER BY l.granted DESC, l.pid ASC;"
                );
                lockRows = res.filter(m => m.type === 'D').map(m => m.values);
                if (lockRows.some(r => r[2] === 'true') && lockRows.some(r => r[2] === 'false')) {
                    break;
                }
                await new Promise(r => setTimeout(r, 25));
            }
            expect(lockRows).toHaveLength(2);
            expect(lockRows[0][1]).toBe('ExclusiveLock');
            expect(lockRows[0][2]).toBe('true');
            expect(lockRows[1][1]).toBe('ExclusiveLock');
            expect(lockRows[1][2]).toBe('false');
            const holderPid = Number(lockRows[0][0]);
            const waiterPid = Number(lockRows[1][0]);
            expect(holderPid).not.toBe(waiterPid);

            // Client 3 inspects pg_stat_activity and verifies live wait_event_type / wait_event & state
            const actMsgs = await c3.sendQuery(
                'SELECT pid, state, wait_event_type, wait_event, query FROM pg_catalog.pg_stat_activity ORDER BY pid;'
            );
            const actRows = actMsgs.filter(m => m.type === 'D').map(m => m.values);
            const holderRow = actRows.find(r => Number(r[0]) === holderPid);
            const waiterRow = actRows.find(r => Number(r[0]) === waiterPid);
            expect(holderRow?.[1]).toBe('idle in transaction');
            expect(holderRow?.[2]).toBeNull();
            expect(waiterRow?.[1]).toBe('active');
            expect(waiterRow?.[2]).toBe('Lock');
            expect(waiterRow?.[3]).toBe('tuple');
            expect(waiterRow?.[4]).toContain('UPDATE public.obs_lock_tbl');

            // /metrics reports live connections, locks held, and locks waiting
            const metricsRes = await httpRequest(adminPort, 'GET', '/metrics');
            expect(metricsRes.status).toBe(200);
            expect(metricsRes.body).toContain('relational_connections_active 3');
            expect(metricsRes.body).toContain('relational_locks_held{database="relational"} 1');
            expect(metricsRes.body).toContain('relational_locks_waiting{database="relational"} 1');

            // Commit Client 1 -> Client 2 finishes -> Commit Client 2 -> locks clear
            await c1.sendQuery('COMMIT;');
            const c2UpdateMsgs = await c2UpdatePromise;
            expect(c2UpdateMsgs.find(m => m.type === 'C')?.tag).toBe('UPDATE 1');
            await c2.sendQuery('COMMIT;');

            const clearedMsgs = await c3.sendQuery(
                "SELECT l.pid FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_class c ON c.oid = l.relation WHERE c.relname = 'obs_lock_tbl';"
            );
            expect(clearedMsgs.filter(m => m.type === 'D')).toHaveLength(0);
        } finally {
            c1?.close();
            c2?.close();
            c3?.close();
            await admin.close();
            await server.drainAndClose(1000);
        }
    });
});
