import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { AdminServer } from '../networking/http/AdminServer.js';
import { ReplicationLog, REPL_FRAME_KIND } from '../storage/replication/ReplicationLog.js';
import { formatLsn, parseLsn, compareLsn, diffLsn } from '../storage/replication/lsn.js';

let executeSql = null;
let runWithDatabaseManager = null;
let shutdownEngine = null;
let PgWireServer = null;

/**
 * Minimal PgWire v3 client used by integration tests to verify real socket queries,
 * SQLSTATE codes, and replication authentication rejections.
 */
class SimplePgClient {
    constructor(port, user = 'postgres', database = 'relational', extraParams = {}) {
        this.port = port;
        this.user = user;
        this.database = database;
        this.extraParams = extraParams;
        this.socket = null;
        this.buffer = Buffer.alloc(0);
    }

    async connect() {
        return new Promise((resolve, reject) => {
            this.socket = net.connect(this.port, '127.0.0.1', () => {
                const kv = [
                    `user\0${this.user}\0`,
                    `database\0${this.database}\0`,
                    ...Object.entries(this.extraParams).map(([k, v]) => `${k}\0${v}\0`),
                    '\0'
                ].join('');
                const kvBuf = Buffer.from(kv, 'utf8');
                const pkt = Buffer.alloc(8 + kvBuf.length);
                pkt.writeUInt32BE(8 + kvBuf.length, 0);
                pkt.writeUInt32BE(196608, 4);
                kvBuf.copy(pkt, 8);
                this.socket.write(pkt);
            });
            const msgs = [];
            const onData = (chunk) => {
                this.buffer = Buffer.concat([this.buffer, chunk]);
                while (this.buffer.length >= 5) {
                    const type = String.fromCharCode(this.buffer[0]);
                    const len = this.buffer.readInt32BE(1);
                    if (this.buffer.length < 1 + len) break;
                    const payload = Buffer.from(this.buffer.subarray(5, 1 + len));
                    this.buffer = this.buffer.subarray(1 + len);
                    msgs.push({ type, payload });
                    if (type === 'Z' || type === 'E') {
                        this.socket.off('data', onData);
                        resolve(msgs);
                        return;
                    }
                }
            };
            this.socket.on('data', onData);
            this.socket.once('error', reject);
        });
    }

    close() {
        if (this.socket && !this.socket.destroyed) {
            this.socket.destroy();
        }
    }
}

/**
 * Executes a SQL statement against an explicit isolated DatabaseManager.
 * @param {DatabaseManager} dbMgr
 * @param {string} sql
 * @param {Object} [session]
 */
async function runSqlOn(dbMgr, sql, session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', trackFailedTransaction: true }) {
    const ast = parseSql(sql);
    const res = await runWithDatabaseManager(dbMgr, () => executeSql(ast, session));
    return typeof res === 'string' ? JSON.parse(res.slice(0, -1)) : res;
}

describe('Streaming WAL Replication and High Availability (#232)', () => {
    describe('LSN & ReplicationLog Unit Tests', () => {
        test('formatLsn, parseLsn, compareLsn, and diffLsn handle 64-bit boundary values', () => {
            expect(formatLsn(0n)).toBe('0/0');
            expect(formatLsn(26n)).toBe('0/1A');
            expect(formatLsn(0x123456789ABCDEF0n)).toBe('12345678/9ABCDEF0');
            expect(parseLsn('0/1a')).toBe(26n);
            expect(parseLsn('12345678/9abcdef0')).toBe(0x123456789ABCDEF0n);
            expect(compareLsn('0/10', '0/20')).toBe(-1);
            expect(compareLsn('1/0', '0/FFFFFFFF')).toBe(1);
            expect(diffLsn('1/0', '0/FFFFFFFF')).toBe(1n);
            expect(() => parseLsn('bad')).toThrow(/pg_lsn/i);
        });

        test('ReplicationLog persists CRC32 frames, recovers from torn tails, and streams via readFrom', async () => {
            const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-repl-log-'));
            try {
                const log1 = new ReplicationLog(tmpDir);
                await log1.open();
                const f1 = log1.appendFrame(REPL_FRAME_KIND.CLUSTER_EDIT, { edit: { type: 'CREATE_ROLE', name: 'r1' } });
                const f2 = log1.appendFrame(REPL_FRAME_KIND.CATALOG_EDIT, { dbName: 'relational', edit: { type: 'CREATE_SCHEMA', name: 's1' } });
                await Promise.all([f1.flushPromise, f2.flushPromise]);
                expect(f1.lsn).toBe(1n);
                expect(f2.lsn).toBe(2n);
                await log1.close();

                // Simulate a crash leaving truncated garbage at the tail of repl.log
                await fs.appendFile(path.join(tmpDir, 'replication', 'repl.log'), Buffer.from([0x00, 0x01, 0x02, 0x03, 0xff]));

                const log2 = new ReplicationLog(tmpDir);
                await log2.open();
                expect(log2.currentLsn).toBe(2n);
                expect(log2.flushedLsn).toBe(2n);

                const replayed = [];
                for await (const frame of log2.readFrom(0n)) {
                    replayed.push(frame);
                }
                expect(replayed.map(f => f.lsn)).toEqual([1n, 2n]);
                expect(replayed[0].payload.edit.name).toBe('r1');
                expect(replayed[1].payload.edit.name).toBe('s1');
                await log2.close();
            } finally {
                await fs.rm(tmpDir, { recursive: true, force: true });
            }
        });
    });

    describe('End-to-End PgWire Physical Streaming, Sync Commit, and Failover', () => {
        let engineTempDir;
        let prevDataDir;
        let primaryDir;
        let standbyDir;
        let primaryMgr;
        let standbyMgr;
        let primaryServer;
        let standbyServer;
        let primaryPort;

        beforeAll(async () => {
            prevDataDir = process.env.DATA_DIR;
            engineTempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-repl-engine-'));
            process.env.DATA_DIR = engineTempDir;
            const execMod = await import('../execution-engine/index.js');
            executeSql = execMod.default;
            runWithDatabaseManager = execMod.runWithDatabaseManager;
            shutdownEngine = execMod.shutdown;
            const pgMod = await import('../networking/pgwire/PgWireServer.js');
            PgWireServer = pgMod.PgWireServer;
        });

        afterAll(async () => {
            if (shutdownEngine) {
                await shutdownEngine().catch(() => {});
            }
            if (prevDataDir === undefined) {
                delete process.env.DATA_DIR;
            } else {
                process.env.DATA_DIR = prevDataDir;
            }
            if (engineTempDir) {
                await fs.rm(engineTempDir, { recursive: true, force: true }).catch(() => {});
            }
        });

        afterEach(async () => {
            if (standbyServer) {
                await standbyServer.drainAndClose(500).catch(() => {});
                standbyServer = null;
            }
            if (primaryServer) {
                await primaryServer.drainAndClose(500).catch(() => {});
                primaryServer = null;
            }
            if (standbyMgr) {
                await standbyMgr.closeAll().catch(() => {});
                standbyMgr = null;
            }
            if (primaryMgr) {
                await primaryMgr.closeAll().catch(() => {});
                primaryMgr = null;
            }
            if (standbyDir) {
                await fs.rm(standbyDir, { recursive: true, force: true }).catch(() => {});
                standbyDir = null;
            }
            if (primaryDir) {
                await fs.rm(primaryDir, { recursive: true, force: true }).catch(() => {});
                primaryDir = null;
            }
        });

        async function startNode(dir, replOpts) {
            const mgr = new DatabaseManager(dir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                replication: replOpts
            });
            await mgr.open();
            const srv = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' }, null, {
                databaseManager: mgr
            });
            srv.start();
            await new Promise((resolve) => srv.server.once('listening', resolve));
            return { mgr, srv, port: srv.server.address().port };
        }

        test('bootstraps standby via BASE_BACKUP, streams live DDL/DML, enforces 25006 read-only, syncs & promotes cleanly', async () => {
            primaryDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-primary-'));
            standbyDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-standby-'));

            // 1. Start primary and populate baseline objects + secondary index + role BEFORE standby connects
            // Start with synchronousStandbyNames empty until standby connects (otherwise sync commit blocks waiting for standby)
            ({ mgr: primaryMgr, srv: primaryServer, port: primaryPort } = await startNode(primaryDir, {
                role: 'primary',
                synchronousCommit: 'on',
                synchronousStandbyNames: [],
                syncTimeoutMs: 5000
            }));

            await runSqlOn(primaryMgr, 'CREATE ROLE reader_only LOGIN');
            await runSqlOn(primaryMgr, 'CREATE ROLE repl_user REPLICATION LOGIN');
            await runSqlOn(primaryMgr, 'CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner TEXT, balance INTEGER)');
            await runSqlOn(primaryMgr, 'CREATE INDEX idx_accounts_owner ON accounts (owner)');
            await runSqlOn(primaryMgr, "INSERT INTO accounts VALUES (1, 'alice', 100), (2, 'bob', 200)");

            // Non-replication, non-superuser role must be rejected with SQLSTATE 42501 on replication=true
            const unauthClient = new SimplePgClient(primaryPort, 'reader_only', 'relational', { replication: 'true' });
            const unauthMsgs = await unauthClient.connect();
            unauthClient.close();
            const errMsg = unauthMsgs.find(m => m.type === 'E');
            expect(errMsg).toBeDefined();
            expect(errMsg.payload.toString('utf8')).toContain('42501');

            // 2. Start standby pointing at primary -> triggers BASE_BACKUP bootstrap + START_REPLICATION
            ({ mgr: standbyMgr, srv: standbyServer } = await startNode(standbyDir, {
                role: 'standby',
                primaryConnInfo: {
                    host: '127.0.0.1',
                    port: primaryPort,
                    user: 'repl_user',
                    password: '',
                    applicationName: 'standby_1'
                }
            }));

            await standbyMgr.replicationManager.walReceiver.waitForReplay(primaryMgr.replicationManager.getCurrentLsn(), 10000);
            // Enable synchronous standby mode now that standby_1 is streaming
            await runSqlOn(primaryMgr, "SET synchronous_standby_names = '*'");

            // Standby sees all baseline data and secondary index lookups work
            const baseRows = await runSqlOn(standbyMgr, 'SELECT id, owner, balance FROM accounts ORDER BY id');
            expect(baseRows.rows).toEqual([[1, 'alice', 100], [2, 'bob', 200]]);
            const idxRows = await runSqlOn(standbyMgr, "SELECT id, balance FROM accounts WHERE owner = 'bob'");
            expect(idxRows.rows).toEqual([[2, 200]]);

            // Standby is strictly read-only (SQLSTATE 25006) & recovery inspection functions report standby state
            await expect(runSqlOn(standbyMgr, "INSERT INTO accounts VALUES (3, 'carol', 300)"))
                .rejects.toMatchObject({ sqlState: '25006' });
            await expect(runSqlOn(standbyMgr, 'CREATE TABLE forbidden_t (id INT)'))
                .rejects.toMatchObject({ sqlState: '25006' });
            await expect(runSqlOn(standbyMgr, 'SELECT * FROM accounts FOR UPDATE'))
                .rejects.toMatchObject({ sqlState: '25006' });
            await expect(runSqlOn(standbyMgr, 'SELECT pg_current_wal_lsn()'))
                .rejects.toMatchObject({ sqlState: '55000' });

            const standbyRec = await runSqlOn(standbyMgr, 'SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()');
            expect(standbyRec.rows[0][0]).toBe(true);
            expect(standbyRec.rows[0][1]).toBe(formatLsn(standbyMgr.replicationManager.getReplayedLsn()));

            // 3. Live synchronous DDL + DML streaming (with synchronous_commit = 'remote_apply')
            const pSession = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', trackFailedTransaction: true };
            await runSqlOn(primaryMgr, "SET synchronous_commit = 'remote_apply'", pSession);
            await runSqlOn(primaryMgr, 'CREATE SCHEMA analytics', pSession);
            await runSqlOn(primaryMgr, 'CREATE TABLE analytics.events (id INTEGER PRIMARY KEY, kind TEXT, payload JSONB)', pSession);
            await runSqlOn(primaryMgr, "INSERT INTO analytics.events VALUES (1, 'signup', '{\"plan\":\"pro\"}')", pSession);
            await runSqlOn(primaryMgr, 'BEGIN', pSession);
            await runSqlOn(primaryMgr, 'UPDATE accounts SET balance = balance + 50 WHERE id = 1', pSession);
            await runSqlOn(primaryMgr, "INSERT INTO analytics.events VALUES (2, 'upgrade', '{\"plan\":\"team\"}')", pSession);
            await runSqlOn(primaryMgr, 'COMMIT', pSession);

            // Because synchronous_commit = 'remote_apply' waited for standby replay ACK before returning COMMIT,
            // standby already sees the committed changes immediately with zero polling!
            const sbAcc = await runSqlOn(standbyMgr, 'SELECT balance FROM accounts WHERE id = 1');
            expect(sbAcc.rows).toEqual([[150]]);
            const sbEv = await runSqlOn(standbyMgr, 'SELECT id, kind, payload FROM analytics.events ORDER BY id');
            expect(sbEv.rows).toEqual([
                [1, 'signup', '{"plan":"pro"}'],
                [2, 'upgrade', '{"plan":"team"}']
            ]);

            // Telemetry views & AdminServer endpoints
            const statRepl = await runSqlOn(primaryMgr, 'SELECT application_name, state, sync_state, sent_lsn, replay_lsn FROM pg_catalog.pg_stat_replication');
            expect(statRepl.rows).toHaveLength(1);
            expect(statRepl.rows[0][0]).toBe('standby_1');
            expect(statRepl.rows[0][1]).toBe('streaming');
            expect(statRepl.rows[0][2]).toBe('sync');

            const statRecv = await runSqlOn(standbyMgr, 'SELECT status, sender_host, sender_port, flushed_lsn FROM pg_catalog.pg_stat_wal_receiver');
            expect(statRecv.rows).toHaveLength(1);
            expect(statRecv.rows[0][0]).toBe('streaming');
            expect(statRecv.rows[0][1]).toBe('127.0.0.1');
            expect(statRecv.rows[0][2]).toBe(primaryPort);

            // AdminServer /readyz & /metrics expose replication role & timeline
            const adminSrv = new AdminServer({ port: 0, databaseManager: standbyMgr });
            adminSrv.setReady(true);
            const { port: adminPort } = await adminSrv.start();
            try {
                const readyRes = await fetch(`http://127.0.0.1:${adminPort}/readyz`);
                expect(readyRes.status).toBe(200);
                const readyBody = await readyRes.json();
                expect(readyBody.role).toBe('standby');
                expect(readyBody.timeline).toBe(1);

                const metricsRes = await fetch(`http://127.0.0.1:${adminPort}/metrics`);
                const metricsText = await metricsRes.text();
                expect(metricsText).toContain('relational_replication_role 1');
                expect(metricsText).toContain('relational_replication_timeline 1');
            } finally {
                await adminSrv.close();
            }

            // 4. Test disconnect & automatic catch-up recovery after network interruption
            await standbyMgr.replicationManager.stopStandbyReceiver();
            await runSqlOn(primaryMgr, "SET synchronous_commit = 'local'", pSession);
            await runSqlOn(primaryMgr, "DELETE FROM accounts WHERE id = 2", pSession);
            await runSqlOn(primaryMgr, "INSERT INTO accounts VALUES (4, 'dave', 400)", pSession);
            const targetLsnAfterDisconnect = primaryMgr.replicationManager.getCurrentLsn();

            standbyMgr.replicationManager.startStandbyReceiver();
            await standbyMgr.replicationManager.walReceiver.waitForReplay(targetLsnAfterDisconnect, 10000);

            const caughtUp = await runSqlOn(standbyMgr, 'SELECT id, owner, balance FROM accounts ORDER BY id');
            expect(caughtUp.rows).toEqual([[1, 'alice', 150], [4, 'dave', 400]]);

            // 5. Simulate primary outage & cleanly promote standby to writable primary on timeline 2
            await primaryServer.drainAndClose(500);
            primaryServer = null;
            await primaryMgr.closeAll();
            primaryMgr = null;

            const promoRes = await runSqlOn(standbyMgr, 'SELECT pg_promote()');
            expect(promoRes.rows[0][0]).toBe(true);
            expect(standbyMgr.isStandby()).toBe(false);
            expect(standbyMgr.replicationManager.getTimeline()).toBe(2);

            const postPromoRec = await runSqlOn(standbyMgr, 'SELECT pg_is_in_recovery()');
            expect(postPromoRec.rows[0][0]).toBe(false);

            // Promoted standby now accepts new writes immediately without losing any replicated rows
            await runSqlOn(standbyMgr, "INSERT INTO accounts VALUES (5, 'eve', 500)");
            const finalRows = await runSqlOn(standbyMgr, 'SELECT id, owner, balance FROM accounts ORDER BY id');
            expect(finalRows.rows).toEqual([[1, 'alice', 150], [4, 'dave', 400], [5, 'eve', 500]]);
        }, 30000);
    });
});
