import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import {
    ReplicationLog,
    REPL_FRAME_KIND,
    REPLICATION_DIRNAME,
    REPLICATION_STATE_FILENAME
} from '../storage/replication/ReplicationLog.js';
import { REPLICATION_SLOTS_FILENAME } from '../storage/replication/ReplicationManager.js';
import { WalReceiver } from '../storage/replication/WalReceiver.js';
import { formatLsn } from '../storage/replication/lsn.js';
import { parseReplicationConfig, parseTlsConfig } from '../utils/config.js';
import { decodeVersionedKey } from '../storage/lsm/mvccUtils.js';

let executeSql = null;
let runWithDatabaseManager = null;
let shutdownEngine = null;
let PgWireServer = null;

/**
 * Generates an ephemeral CA and server certificate for 127.0.0.1 / localhost in `dir`.
 * @param {string} dir
 */
function generateTestCerts(dir) {
    const openssl = (args) => execFileSync('openssl', args, { cwd: dir, stdio: 'pipe' });
    openssl(['req', '-x509', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '2',
        '-subj', '/CN=ReplTestCA']);
    openssl(['req', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', 'server.key', '-out', 'server.csr',
        '-subj', '/CN=127.0.0.1']);
    execFileSync('sh', ['-c', `printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\\n' > server.ext`], { cwd: dir });
    openssl(['x509', '-req', '-in', 'server.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key',
        '-CAcreateserial', '-out', 'server.crt', '-days', '2', '-extfile', 'server.ext']);
}

/**
 * Minimal PgWire replication client for testing `CREATE_REPLICATION_SLOT`, `DROP_REPLICATION_SLOT`,
 * and `START_REPLICATION` error responses over a real socket.
 */
class RawReplWireClient {
    constructor(port, user = 'postgres', database = 'relational', extraParams = { replication: 'true' }) {
        this.port = port;
        this.user = user;
        this.database = database;
        this.extraParams = extraParams;
        this.socket = null;
        this.buffer = Buffer.alloc(0);
        this.queue = [];
        this.waiters = [];
    }

    async connect() {
        await new Promise((resolve, reject) => {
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
                resolve();
            });
            this.socket.on('data', (chunk) => {
                this.buffer = Buffer.concat([this.buffer, chunk]);
                while (this.buffer.length >= 5) {
                    const type = String.fromCharCode(this.buffer[0]);
                    const len = this.buffer.readInt32BE(1);
                    if (len < 4 || this.buffer.length < 1 + len) break;
                    const payload = Buffer.from(this.buffer.subarray(5, 1 + len));
                    this.buffer = this.buffer.subarray(1 + len);
                    const msg = { type, payload };
                    if (this.waiters.length > 0) {
                        this.waiters.shift().resolve(msg);
                    } else {
                        this.queue.push(msg);
                    }
                }
            });
            this.socket.once('error', reject);
        });
        return this.readUntilReady();
    }

    nextMsg() {
        if (this.queue.length > 0) {
            return Promise.resolve(this.queue.shift());
        }
        return new Promise((resolve, reject) => {
            const t = setTimeout(() => reject(new Error('Timed out waiting for PgWire message')), 5000);
            this.waiters.push({
                resolve: (msg) => {
                    clearTimeout(t);
                    resolve(msg);
                }
            });
        });
    }

    async readUntilReady() {
        const msgs = [];
        while (true) {
            const m = await this.nextMsg();
            msgs.push(m);
            if (m.type === 'Z' || m.type === 'W') {
                return msgs;
            }
        }
    }

    async query(sql) {
        const strBuf = Buffer.from(`${sql}\0`, 'utf8');
        const pkt = Buffer.alloc(5 + strBuf.length);
        pkt.write('Q', 0, 'ascii');
        pkt.writeUInt32BE(4 + strBuf.length, 1);
        strBuf.copy(pkt, 5);
        this.socket.write(pkt);
        return this.readUntilReady();
    }

    parseError(msgs) {
        const err = msgs.find((m) => m.type === 'E');
        if (!err) return null;
        const fields = {};
        let off = 0;
        while (off < err.payload.length) {
            const code = String.fromCharCode(err.payload[off++]);
            if (code === '\0') break;
            const nul = err.payload.indexOf(0, off);
            fields[code] = nul === -1 ? err.payload.toString('utf8', off) : err.payload.toString('utf8', off, nul);
            off = nul === -1 ? err.payload.length : nul + 1;
        }
        return fields;
    }

    parseRows(msgs) {
        const rows = [];
        for (const m of msgs) {
            if (m.type === 'D') {
                const count = m.payload.readInt16BE(0);
                let off = 2;
                const row = [];
                for (let i = 0; i < count; i++) {
                    const colLen = m.payload.readInt32BE(off);
                    off += 4;
                    if (colLen === -1) {
                        row.push(null);
                    } else {
                        row.push(m.payload.subarray(off, off + colLen).toString('utf8'));
                        off += colLen;
                    }
                }
                rows.push(row);
            }
        }
        return rows;
    }

    close() {
        if (this.socket && !this.socket.destroyed) {
            this.socket.destroy();
        }
    }
}

async function runSqlOn(dbMgr, sql, session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', trackFailedTransaction: true }) {
    const ast = parseSql(sql);
    const res = await runWithDatabaseManager(dbMgr, () => executeSql(ast, session));
    return typeof res === 'string' ? JSON.parse(res.slice(0, -1)) : res;
}

describe('Replication Hardening (#270)', () => {
    let engineTempDir;
    let prevDataDir;
    const tempDirs = [];

    async function makeTmpDir(prefix) {
        const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
        tempDirs.push(dir);
        return dir;
    }

    beforeAll(async () => {
        prevDataDir = process.env.DATA_DIR;
        engineTempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-repl-hard-engine-'));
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
        while (tempDirs.length > 0) {
            const d = tempDirs.pop();
            await fs.rm(d, { recursive: true, force: true }).catch(() => {});
        }
    });

    test('ReplicationLog rotates segments, bounds _lsnOffsets in RAM, honors slot pinning, and preserves legacy repl.log compatibility', async () => {
        const dir = await makeTmpDir('rel-seg-');
        let pinnedMinLsn = null;
        const log = new ReplicationLog(dir, {
            segmentMaxBytes: 300,
            walKeepSizeBytes: 600,
            maxReplLogBytes: 900,
            sparseIndexStride: 3,
            getMinSlotRestartLsn: () => pinnedMinLsn
        });
        await log.open();

        // Pin LSN 3 so segment 1 (containing LSN 1..~3) cannot be pruned yet
        pinnedMinLsn = 3n;
        const totalFrames = 24;
        for (let i = 0; i < totalFrames; i++) {
            const rec = log.appendFrame(REPL_FRAME_KIND.CATALOG_EDIT, {
                dbName: 'relational',
                edit: { type: 'SET_SEQUENCE', name: 'public.t_id_seq', value: String(i + 1), isCalled: true }
            });
            await rec.flushPromise;
        }

        // Active _lsnOffsets must stay strictly bounded to only the active repl.log head
        expect(log._lsnOffsets.size).toBeLessThan(totalFrames);
        expect(log._segments.length).toBeGreaterThanOrEqual(2);
        // Because pinnedMinLsn=3n pins frames > 3n, earliestAvailableLsn cannot exceed 3n
        expect(log.getEarliestAvailableLsn()).toBeLessThanOrEqual(3n);

        // Advance slot restartLsn to 20n and prune -> old segments are reclaimed & prunedUpToLsn advances
        pinnedMinLsn = 20n;
        const prunedCount = await log.pruneSegments(20n);
        expect(prunedCount).toBeGreaterThanOrEqual(1);
        expect(log.getEarliestAvailableLsn()).toBeGreaterThan(0n);
        expect(log.getTotalLogBytes()).toBeLessThanOrEqual(900 + 300);

        // Remaining frames from earliestAvailableLsn stream seamlessly across sealed + active segments
        const streamed = [];
        for await (const frame of log.readFrom(log.getEarliestAvailableLsn())) {
            streamed.push(frame.lsn);
        }
        expect(streamed[0]).toBe(log.getEarliestAvailableLsn() + 1n);
        expect(streamed[streamed.length - 1]).toBe(BigInt(totalFrames));
        await log.close();

        // Reopen from disk and verify sealed segments + prunedUpToLsn + bounded _lsnOffsets reload cleanly
        const reopened = new ReplicationLog(dir, {
            segmentMaxBytes: 300,
            walKeepSizeBytes: 600,
            maxReplLogBytes: 900,
            sparseIndexStride: 3
        });
        await reopened.open();
        expect(reopened.flushedLsn).toBe(BigInt(totalFrames));
        expect(reopened.getEarliestAvailableLsn()).toBe(log.getEarliestAvailableLsn());
        expect(reopened._lsnOffsets.size).toBe(log._lsnOffsets.size);

        const afterReopen = [];
        for await (const frame of reopened.readFrom(reopened.getEarliestAvailableLsn())) {
            afterReopen.push(frame.lsn);
        }
        expect(afterReopen).toEqual(streamed);
        await reopened.close();

        // Legacy single-file repl.log compatibility: write raw legacy repl.log with no segments, open with small segmentMaxBytes
        const legacyDir = await makeTmpDir('rel-legacy-');
        const legacySeed = new ReplicationLog(legacyDir, { segmentMaxBytes: 0 });
        await legacySeed.open();
        for (let i = 0; i < 6; i++) {
            await legacySeed.appendFrame(REPL_FRAME_KIND.CLUSTER_EDIT, { edit: { type: 'CREATE_ROLE', name: `r_${i}` } }).flushPromise;
        }
        await legacySeed.close();

        const legacyOpen = new ReplicationLog(legacyDir, { segmentMaxBytes: 256, walKeepSizeBytes: 512 });
        await legacyOpen.open();
        expect(legacyOpen.flushedLsn).toBe(6n);
        const rec7 = legacyOpen.appendFrame(REPL_FRAME_KIND.CLUSTER_EDIT, { edit: { type: 'CREATE_ROLE', name: 'r_6' } });
        await rec7.flushPromise;
        expect(legacyOpen._segments.length).toBeGreaterThanOrEqual(1);
        const allLegacy = [];
        for await (const frame of legacyOpen.readFrom(0n)) {
            allLegacy.push(frame.lsn);
        }
        expect(allLegacy).toEqual([1n, 2n, 3n, 4n, 5n, 6n, 7n]);
        await legacyOpen.close();
    });

    test('persistent physical replication slots, slot retention, and TIMELINE/LSN validation on START_REPLICATION', async () => {
        const primaryDir = await makeTmpDir('rel-slot-prim-');
        const standbyDir = await makeTmpDir('rel-slot-stby-');

        let primaryMgr = new DatabaseManager(primaryDir, {
            walCheckpointBytes: 0,
            walCheckpointIntervalMs: 0,
            replication: {
                role: 'primary',
                segmentMaxBytes: 250,
                walKeepSizeBytes: 250,
                maxReplLogBytes: 500
            }
        });
        await primaryMgr.open();
        let primarySrv = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' }, null, { databaseManager: primaryMgr });
        primarySrv.start();
        await new Promise((r) => primarySrv.server.once('listening', r));
        let primaryPort = primarySrv.server.address().port;

        let standbyMgr = null;
        let client1 = null;
        let client2 = null;
        try {
            await runSqlOn(primaryMgr, 'CREATE TABLE slot_t (id INTEGER PRIMARY KEY, note TEXT)');
            for (let i = 1; i <= 10; i++) {
                await runSqlOn(primaryMgr, `INSERT INTO slot_t VALUES (${i}, 'row_${i}_${'x'.repeat(40)}')`);
            }

            client1 = new RawReplWireClient(primaryPort);
            await client1.connect();

            // CREATE_REPLICATION_SLOT succeeds and persists REPL_SLOTS.json
            const createRes = await client1.query('CREATE_REPLICATION_SLOT slot_a PHYSICAL RESERVE_WAL');
            expect(client1.parseError(createRes)).toBeNull();
            expect(client1.parseRows(createRes)[0][0]).toBe('slot_a');

            // Duplicate slot rejected with 42710
            const dupRes = await client1.query('CREATE_REPLICATION_SLOT slot_a PHYSICAL');
            expect(client1.parseError(dupRes)?.C).toBe('42710');

            // Diverged TIMELINE rejected with 55000
            const badTli = await client1.query('START_REPLICATION SLOT slot_a PHYSICAL 0/0 TIMELINE 99');
            expect(client1.parseError(badTli)?.C).toBe('55000');

            // Ahead-of-flushed startLsn rejected with 58P01
            const aheadLsn = await client1.query('START_REPLICATION PHYSICAL FFFF/FFFFFFFF');
            expect(client1.parseError(aheadLsn)?.C).toBe('58P01');

            // Below-earliestAvailable startLsn rejected with 58P01
            const earliestAvail = primaryMgr.replicationManager.replicationLog.getEarliestAvailableLsn();
            expect(earliestAvail).toBeGreaterThan(0n);
            const staleLsn = await client1.query('START_REPLICATION PHYSICAL 0/0 TIMELINE 1');
            expect(client1.parseError(staleLsn)?.C).toBe('58P01');

            // Missing slot rejected with 42704
            const missingSlot = await client1.query(`START_REPLICATION SLOT nope PHYSICAL ${formatLsn(earliestAvail)}`);
            expect(client1.parseError(missingSlot)?.C).toBe('42704');

            // pg_replication_slots view reflects persisted slot
            const slotsView = await runSqlOn(primaryMgr, 'SELECT slot_name, slot_type, active, wal_status FROM pg_catalog.pg_replication_slots');
            expect(slotsView.rows).toEqual([['slot_a', 'physical', false, 'reserved']]);

            client1.close();
            client1 = null;

            // Restart primary -> REPL_SLOTS.json reloads slot_a durably
            await primarySrv.drainAndClose(500);
            await primaryMgr.closeAll();
            primaryMgr = new DatabaseManager(primaryDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                replication: {
                    role: 'primary',
                    segmentMaxBytes: 250,
                    walKeepSizeBytes: 250,
                    maxReplLogBytes: 500
                }
            });
            await primaryMgr.open();
            primarySrv = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' }, null, { databaseManager: primaryMgr });
            primarySrv.start();
            await new Promise((r) => primarySrv.server.once('listening', r));
            primaryPort = primarySrv.server.address().port;

            const reloadedSlots = await runSqlOn(primaryMgr, 'SELECT slot_name FROM pg_catalog.pg_replication_slots');
            expect(reloadedSlots.rows).toEqual([['slot_a']]);

            // Start standby configured with slotName: 'slot_a' -> BASE_BACKUP + streaming with slot_a
            standbyMgr = new DatabaseManager(standbyDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                replication: {
                    role: 'standby',
                    primaryConnInfo: {
                        host: '127.0.0.1',
                        port: primaryPort,
                        user: 'postgres',
                        applicationName: 'slot_sb',
                        slotName: 'slot_a'
                    }
                }
            });
            await standbyMgr.open();
            await standbyMgr.replicationManager.walReceiver.waitForReplay(primaryMgr.replicationManager.getCurrentLsn(), 10000);

            await runSqlOn(primaryMgr, "INSERT INTO slot_t VALUES (99, 'via_slot')");
            await standbyMgr.replicationManager.walReceiver.waitForReplay(primaryMgr.replicationManager.getCurrentLsn(), 10000);

            // Second client attempting to use active slot_a or DROP it while active is rejected with 55006
            client2 = new RawReplWireClient(primaryPort);
            await client2.connect();
            const busyStart = await client2.query(`START_REPLICATION SLOT slot_a PHYSICAL ${formatLsn(primaryMgr.replicationManager.getFlushedLsn())} TIMELINE 1`);
            expect(client2.parseError(busyStart)?.C).toBe('55006');
            const busyDrop = await client2.query('DROP_REPLICATION_SLOT slot_a');
            expect(client2.parseError(busyDrop)?.C).toBe('55006');

            // Stop standby -> slot becomes inactive and DROP_REPLICATION_SLOT succeeds
            await standbyMgr.closeAll();
            standbyMgr = null;

            // Wait briefly for server socket close handler to release slot_a
            for (let attempt = 0; attempt < 30; attempt++) {
                const s = primaryMgr.replicationManager.slots.get('slot_a');
                if (!s?.active) break;
                await new Promise((r) => setTimeout(r, 20));
            }

            const dropOk = await client2.query('DROP_REPLICATION_SLOT slot_a');
            expect(client2.parseError(dropOk)).toBeNull();
            const slotsJson = JSON.parse(await fs.readFile(path.join(primaryDir, REPLICATION_DIRNAME, REPLICATION_SLOTS_FILENAME), 'utf8'));
            expect(slotsJson.slots).toEqual([]);
        } finally {
            client1?.close();
            client2?.close();
            await standbyMgr?.closeAll().catch(() => {});
            await primarySrv?.drainAndClose(500).catch(() => {});
            await primaryMgr?.closeAll().catch(() => {});
        }
    });

    test('standby open() and promote() replay (replayedLsn, flushedLsn], Catalog.applyReplicatedEdit() is idempotent, and CREATE_INDEX backfill uses MVCC commitTs', async () => {
        const primaryDir = await makeTmpDir('rel-rec-prim-');
        const standbyDir = await makeTmpDir('rel-rec-stby-');

        const primaryMgr = new DatabaseManager(primaryDir, {
            walCheckpointBytes: 0,
            walCheckpointIntervalMs: 0,
            replication: { role: 'primary' }
        });
        await primaryMgr.open();
        const primarySrv = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' }, null, { databaseManager: primaryMgr });
        primarySrv.start();
        await new Promise((r) => primarySrv.server.once('listening', r));
        const primaryPort = primarySrv.server.address().port;

        let standbyMgr = null;
        try {
            await runSqlOn(primaryMgr, 'CREATE TABLE items (id SERIAL PRIMARY KEY, label TEXT)');
            await runSqlOn(primaryMgr, "INSERT INTO items (label) VALUES ('first'), ('second'), ('third')");
            await runSqlOn(primaryMgr, 'CREATE INDEX idx_items_label ON items (label)');

            standbyMgr = new DatabaseManager(standbyDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                replication: {
                    role: 'standby',
                    primaryConnInfo: { host: '127.0.0.1', port: primaryPort, user: 'postgres' }
                }
            });
            await standbyMgr.open();
            await standbyMgr.replicationManager.walReceiver.waitForReplay(primaryMgr.replicationManager.getCurrentLsn(), 10000);

            // Verify standby CREATE_INDEX backfill wrote versioned MVCC entries (txId > 0), not txId=0 unversioned
            await runSqlOn(primaryMgr, "INSERT INTO items (label) VALUES ('fourth')");
            await runSqlOn(primaryMgr, 'CREATE INDEX idx_items_label_post ON items (label)');
            await standbyMgr.replicationManager.walReceiver.waitForReplay(primaryMgr.replicationManager.getCurrentLsn(), 10000);

            const stbyDb = standbyMgr.getDatabase('relational');
            const postIdx = stbyDb.indexManager.getIndex('idx_items_label_post', 'public');
            expect(postIdx).toBeDefined();
            let rawCount = 0;
            for await (const entry of postIdx.lsm.scanRaw(null, null)) {
                const decoded = decodeVersionedKey(entry.key);
                expect(decoded.isVersioned).toBe(true);
                expect(decoded.txId).toBeGreaterThan(0);
                rawCount += 1;
            }
            expect(rawCount).toBe(4);

            // Verify standby enforces 25006 on nextval() and setval() (autocommit and inside BEGIN)
            await expect(runSqlOn(standbyMgr, "SELECT nextval('public.items_id_seq')"))
                .rejects.toMatchObject({ sqlState: '25006' });
            await expect(runSqlOn(standbyMgr, "SELECT setval('public.items_id_seq', 999)"))
                .rejects.toMatchObject({ sqlState: '25006' });
            const stbyTxSess = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', trackFailedTransaction: true };
            await runSqlOn(standbyMgr, 'BEGIN', stbyTxSess);
            await expect(runSqlOn(standbyMgr, "SELECT nextval('public.items_id_seq')", stbyTxSess))
                .rejects.toMatchObject({ sqlState: '25006' });
            await runSqlOn(standbyMgr, 'ROLLBACK', stbyTxSess);

            // Verify Catalog.applyReplicatedEdit() is idempotent without resetting serial sequence to 1n or duplicating MANIFEST
            const seqBefore = stbyDb.catalog.getSequence('public.items_id_seq').value;
            expect(seqBefore).toBe(4n);
            const manifestBefore = (await fs.readFile(stbyDb.catalog.manifestPath, 'utf8')).split('\n').filter(Boolean).length;
            const tbl = stbyDb.catalog.resolveTable('public', 'items');
            const dupEdit = {
                type: 'CREATE_TABLE',
                schema: 'public',
                name: 'items',
                oid: tbl.oid,
                columns: tbl.columns.map((c) => c.toJSON()),
                primaryKey: tbl.primaryKey,
                primaryKeyColumns: tbl.getPrimaryKeyColumns()
            };
            const applied = await stbyDb.catalog.applyReplicatedEdit(dupEdit);
            expect(applied).toBe(false);
            expect(stbyDb.catalog.getSequence('public.items_id_seq').value).toBe(4n);
            const manifestAfter = (await fs.readFile(stbyDb.catalog.manifestPath, 'utf8')).split('\n').filter(Boolean).length;
            expect(manifestAfter).toBe(manifestBefore);

            // Stream 3 more frames (< 32, so REPL_STATE.json replayedLsn lags behind flushedLsn on crash)
            const lsnBeforeLag = standbyMgr.replicationManager.getReplayedLsn();
            await runSqlOn(primaryMgr, "INSERT INTO items (label) VALUES ('fifth')");
            await runSqlOn(primaryMgr, "INSERT INTO items (label) VALUES ('sixth')");
            await standbyMgr.replicationManager.walReceiver.waitForReplay(primaryMgr.replicationManager.getCurrentLsn(), 10000);
            const lsnAfterLag = standbyMgr.replicationManager.getReplayedLsn();
            expect(lsnAfterLag).toBeGreaterThan(lsnBeforeLag);

            // Stop primary and simulate unpersisted replayedLsn in REPL_STATE.json before standby restart
            await primarySrv.drainAndClose(500);
            await primaryMgr.closeAll();
            await standbyMgr.closeAll();
            standbyMgr = null;

            const statePath = path.join(standbyDir, REPLICATION_DIRNAME, REPLICATION_STATE_FILENAME);
            const stateObj = JSON.parse(await fs.readFile(statePath, 'utf8'));
            stateObj.replayedLsn = lsnBeforeLag.toString();
            await fs.writeFile(statePath, `${JSON.stringify(stateObj, null, 2)}\n`);

            // Standby open() without primary must replay (replayedLsn, flushedLsn] locally
            standbyMgr = new DatabaseManager(standbyDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                replication: { role: 'standby' }
            });
            await standbyMgr.open();
            expect(standbyMgr.replicationManager.getReplayedLsn()).toBe(lsnAfterLag);
            const recoveredRows = await runSqlOn(standbyMgr, 'SELECT id, label FROM items ORDER BY id');
            expect(recoveredRows.rows.map((r) => r[1])).toEqual(['first', 'second', 'third', 'fourth', 'fifth', 'sixth']);

            // Also verify promote() replays any pending locally flushed frame before finalizing recovery
            const extraFrame = standbyMgr.replicationManager.replicationLog.appendFrame(
                REPL_FRAME_KIND.CATALOG_EDIT,
                { dbName: 'relational', edit: { type: 'CREATE_SCHEMA', name: 'promo_schema' } },
                { explicitLsn: lsnAfterLag + 1n }
            );
            await extraFrame.flushPromise;
            expect(standbyMgr.replicationManager.getFlushedLsn()).toBe(lsnAfterLag + 1n);
            expect(standbyMgr.replicationManager.getReplayedLsn()).toBe(lsnAfterLag);

            const promo = await standbyMgr.promote();
            expect(promo.promoted).toBe(true);
            expect(standbyMgr.replicationManager.getReplayedLsn()).toBe(lsnAfterLag + 1n);
            expect(standbyMgr.getDatabase('relational').catalog.getSchema('promo_schema')).not.toBeNull();

            // Promoted primary sequence continues cleanly at 7 without resetting to 1
            await runSqlOn(standbyMgr, "INSERT INTO items (label) VALUES ('seventh')");
            const afterPromoRows = await runSqlOn(standbyMgr, 'SELECT id, label FROM items ORDER BY id');
            expect(afterPromoRows.rows[afterPromoRows.rows.length - 1]).toEqual([7, 'seventh']);
        } finally {
            await standbyMgr?.closeAll().catch(() => {});
            await primarySrv.drainAndClose(500).catch(() => {});
            await primaryMgr.closeAll().catch(() => {});
        }
    });

    test('TLS (SSLRequest) + SCRAM-SHA-256 mutual auth replication and streaming BASE_BACKUP without os.tmpdir() cloning', async () => {
        const certDir = await makeTmpDir('rel-repl-certs-');
        generateTestCerts(certDir);

        const primaryDir = await makeTmpDir('rel-tls-prim-');
        const standbyDir = await makeTmpDir('rel-tls-stby-');

        const serverTls = parseTlsConfig({
            PG_SSL_MODE: 'require',
            PG_SSL_CERT: path.join(certDir, 'server.crt'),
            PG_SSL_KEY: path.join(certDir, 'server.key')
        });

        const primaryMgr = new DatabaseManager(primaryDir, {
            walCheckpointBytes: 0,
            walCheckpointIntervalMs: 0,
            replication: { role: 'primary' }
        });
        await primaryMgr.open();
        const primarySrv = new PgWireServer(0, '127.0.0.1', 0, { method: 'scram-sha-256' }, serverTls, {
            databaseManager: primaryMgr
        });
        primarySrv.start();
        await new Promise((r) => primarySrv.server.once('listening', r));
        const primaryPort = primarySrv.server.address().port;

        let standbyMgr = null;
        try {
            await runSqlOn(primaryMgr, "CREATE ROLE repl_scram WITH REPLICATION LOGIN PASSWORD 's3cr3t_repl_pw'");
            await runSqlOn(primaryMgr, 'CREATE TABLE tls_t (id INTEGER PRIMARY KEY, val TEXT)');
            await runSqlOn(primaryMgr, "INSERT INTO tls_t VALUES (1, 'encrypted_base')");

            const tmpBefore = new Set((await fs.readdir(os.tmpdir())).filter((n) => n.startsWith('rel_repl_backup_')));
            const replCfg = parseReplicationConfig({
                REPL_ROLE: 'standby',
                PRIMARY_HOST: '127.0.0.1',
                PRIMARY_PORT: String(primaryPort),
                PRIMARY_USER: 'repl_scram',
                PRIMARY_PASSWORD: 's3cr3t_repl_pw',
                PRIMARY_SSL_MODE: 'verify-full',
                PRIMARY_SSL_CA: path.join(certDir, 'ca.crt')
            });

            standbyMgr = new DatabaseManager(standbyDir, {
                walCheckpointBytes: 0,
                walCheckpointIntervalMs: 0,
                replication: replCfg
            });
            await standbyMgr.open();
            await standbyMgr.replicationManager.walReceiver.waitForReplay(primaryMgr.replicationManager.getCurrentLsn(), 10000);

            // Verify zero os.tmpdir() backup clones were created by streaming BASE_BACKUP
            const tmpAfter = new Set((await fs.readdir(os.tmpdir())).filter((n) => n.startsWith('rel_repl_backup_')));
            expect([...tmpAfter].filter((n) => !tmpBefore.has(n))).toEqual([]);

            await runSqlOn(primaryMgr, "INSERT INTO tls_t VALUES (2, 'encrypted_stream')");
            await standbyMgr.replicationManager.walReceiver.waitForReplay(primaryMgr.replicationManager.getCurrentLsn(), 10000);

            const sbRows = await runSqlOn(standbyMgr, 'SELECT id, val FROM tls_t ORDER BY id');
            expect(sbRows.rows).toEqual([[1, 'encrypted_base'], [2, 'encrypted_stream']]);
        } finally {
            await standbyMgr?.closeAll().catch(() => {});
            await primarySrv.drainAndClose(500).catch(() => {});
            await primaryMgr.closeAll().catch(() => {});
        }
    });

    test('WalReceiver fails closed when primary sends invalid SCRAM AuthenticationSASLFinal server signature', async () => {
        const standbyDir = await makeTmpDir('rel-scram-bad-');
        const standbyMgr = new DatabaseManager(standbyDir, {
            walCheckpointBytes: 0,
            walCheckpointIntervalMs: 0,
            replication: { role: 'standby' }
        });
        await standbyMgr.open();

        // Rogue mock server that completes SCRAM up to AuthenticationSASLFinal with a forged v= signature
        const rogueServer = net.createServer((sock) => {
            let buf = Buffer.alloc(0);
            let phase = 0;
            sock.on('data', (chunk) => {
                buf = Buffer.concat([buf, chunk]);
                if (phase === 0 && buf.length >= 8) {
                    const len = buf.readUInt32BE(0);
                    if (buf.length < len) return;
                    buf = buf.subarray(len);
                    phase = 1;
                    // AuthenticationSASL (10): SCRAM-SHA-256\0\0
                    const mech = Buffer.from('SCRAM-SHA-256\0\0', 'utf8');
                    const hdr = Buffer.alloc(9);
                    hdr.write('R', 0);
                    hdr.writeUInt32BE(8 + mech.length, 1);
                    hdr.writeUInt32BE(10, 5);
                    sock.write(Buffer.concat([hdr, mech]));
                } else if (phase === 1 && buf.length >= 5) {
                    const len = buf.readInt32BE(1);
                    if (buf.length < 1 + len) return;
                    const payload = buf.subarray(5, 1 + len);
                    buf = buf.subarray(1 + len);
                    const nul = payload.indexOf(0);
                    const initLen = payload.readInt32BE(nul + 1);
                    const clientFirst = payload.subarray(nul + 5, nul + 5 + initLen).toString('utf8');
                    const clientNonce = clientFirst.split('r=')[1];
                    const salt = crypto.randomBytes(16).toString('base64');
                    const serverFirst = Buffer.from(`r=${clientNonce}serverNonce,s=${salt},i=4096`, 'utf8');
                    const hdr = Buffer.alloc(9);
                    hdr.write('R', 0);
                    hdr.writeUInt32BE(8 + serverFirst.length, 1);
                    hdr.writeUInt32BE(11, 5);
                    phase = 2;
                    sock.write(Buffer.concat([hdr, serverFirst]));
                } else if (phase === 2 && buf.length >= 5) {
                    const len = buf.readInt32BE(1);
                    if (buf.length < 1 + len) return;
                    buf = buf.subarray(1 + len);
                    // Forged v= signature (all zeros)
                    const badFinal = Buffer.from(`v=${Buffer.alloc(32).toString('base64')}`, 'utf8');
                    const hdr = Buffer.alloc(9);
                    hdr.write('R', 0);
                    hdr.writeUInt32BE(8 + badFinal.length, 1);
                    hdr.writeUInt32BE(12, 5);
                    phase = 3;
                    sock.write(Buffer.concat([hdr, badFinal]));
                }
            });
        });

        await new Promise((r) => rogueServer.listen(0, '127.0.0.1', r));
        const roguePort = rogueServer.address().port;

        const receiver = new WalReceiver({
            replicationManager: standbyMgr.replicationManager,
            applier: standbyMgr.replicationManager.applier,
            connInfo: { host: '127.0.0.1', port: roguePort, user: 'postgres', password: 'pw' }
        });

        try {
            await expect(receiver._connectAndStreamOnce()).rejects.toThrow(/signature verification failed/i);
        } finally {
            await receiver.stop().catch(() => {});
            await new Promise((r) => rogueServer.close(r));
            await standbyMgr.closeAll().catch(() => {});
        }
    });

    test('DatabaseManager.reloadFromStagingDir() preserves live data atomically on failure and swaps cleanly with fsync on success', async () => {
        const liveDir = await makeTmpDir('rel-reload-live-');
        const badStageDir = await makeTmpDir('rel-reload-bad-');
        const goodSourceDir = await makeTmpDir('rel-reload-src-');
        const goodStageDir = await makeTmpDir('rel-reload-good-');

        // 1. Populate live cluster with table `keep_me`
        const mgr = new DatabaseManager(liveDir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
        await mgr.open();
        try {
            await runSqlOn(mgr, 'CREATE TABLE keep_me (id INTEGER PRIMARY KEY, msg TEXT)');
            await runSqlOn(mgr, "INSERT INTO keep_me VALUES (1, 'intact')");

            // 2. Stage an invalid backup (`databases` is a regular file so mkdir fails mid-swap)
            // -> reloadFromStagingDir must roll back and leave `keep_me` intact on disk
            await fs.writeFile(path.join(badStageDir, 'databases'), 'not-a-directory\n', 'utf8');
            await expect(mgr.reloadFromStagingDir(badStageDir)).rejects.toThrow();

            // Re-open liveDir in a fresh DatabaseManager to verify disk state was rolled back intact
            await mgr.closeAll();
            const verifyIntact = new DatabaseManager(liveDir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
            await verifyIntact.open();
            const rows = await runSqlOn(verifyIntact, 'SELECT id, msg FROM keep_me');
            expect(rows.rows).toEqual([[1, 'intact']]);
            await verifyIntact.closeAll();

            // 3. Create a valid backup in goodStageDir from goodSourceDir and atomically reload liveDir
            const srcMgr = new DatabaseManager(goodSourceDir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
            await srcMgr.open();
            await runSqlOn(srcMgr, 'CREATE TABLE replaced_tbl (id INTEGER PRIMARY KEY, label TEXT)');
            await runSqlOn(srcMgr, "INSERT INTO replaced_tbl VALUES (42, 'swapped_in')");
            await srcMgr.backup(goodStageDir, { scope: 'cluster', overwrite: true });
            await srcMgr.closeAll();

            const targetMgr = new DatabaseManager(liveDir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
            await targetMgr.open();
            try {
                await targetMgr.reloadFromStagingDir(goodStageDir);
                const swappedRows = await runSqlOn(targetMgr, 'SELECT id, label FROM replaced_tbl');
                expect(swappedRows.rows).toEqual([[42, 'swapped_in']]);
                const leftovers = (await fs.readdir(liveDir)).filter((n) => n.startsWith('.reload_'));
                expect(leftovers).toEqual([]);
            } finally {
                await targetMgr.closeAll().catch(() => {});
            }
        } finally {
            await mgr.closeAll().catch(() => {});
        }
    });
});
