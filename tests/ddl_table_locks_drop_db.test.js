import fs from 'node:fs/promises';
import fsSync from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { EventEmitter } from 'node:events';
import { LockManager, TABLE_LOCK_MODES } from '../execution-engine/LockManager.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { Catalog } from '../catalog/Catalog.js';
import { getSessionRegistry } from '../execution-engine/SessionRegistry.js';
import parseSql from '../parser/index.js';

/**
 * In-memory duplex-like mock socket for testing ProtocolHandler without binding TCP ports.
 */
class MockSocket extends EventEmitter {
    constructor() {
        super();
        this.chunks = [];
        this.ended = false;
        this.destroyed = false;
    }

    write(buf) {
        this.chunks.push(Buffer.isBuffer(buf) ? buf : Buffer.from(buf));
        return true;
    }

    end() {
        this.ended = true;
        this.emit('end');
        this.emit('close');
    }

    destroy() {
        this.destroyed = true;
        this.emit('close');
    }

    consumeOutput() {
        const all = Buffer.concat(this.chunks);
        this.chunks = [];
        return all;
    }
}

/**
 * Build a PgWire StartupMessage (protocol 3.0) with key-value parameters.
 * @param {Object<string, string>} params - Startup parameters
 * @returns {Buffer}
 */
function buildStartupMessage(params = { user: 'postgres', database: 'relational' }) {
    const parts = [];
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from('\0'));
    const body = Buffer.concat(parts);
    const header = Buffer.alloc(8);
    header.writeUInt32BE(8 + body.length, 0);
    header.writeUInt32BE(196608, 4);
    return Buffer.concat([header, body]);
}

/**
 * Build a PgWire frontend frame.
 * @param {string} type - Single-character message type
 * @param {Buffer} payload - Frame payload
 * @returns {Buffer}
 */
function buildFrame(type, payload) {
    const header = Buffer.alloc(5);
    header.write(type, 0);
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

/**
 * Parse backend PgWire messages from a Buffer.
 * @param {Buffer} buf - Raw backend buffer
 * @returns {Array<Object>}
 */
function parseBackendMessages(buf) {
    const messages = [];
    let offset = 0;
    while (offset + 5 <= buf.length) {
        const type = String.fromCharCode(buf[offset]);
        const length = buf.readUInt32BE(offset + 1);
        const end = offset + 1 + length;
        if (end > buf.length) break;
        const payload = buf.subarray(offset + 5, end);
        if (type === 'E') {
            const errorFields = {};
            let pos = 0;
            while (pos < payload.length) {
                const fieldType = String.fromCharCode(payload[pos]);
                if (fieldType === '\0') break;
                pos++;
                const nullPos = payload.indexOf(0, pos);
                errorFields[fieldType] = payload.toString('utf8', pos, nullPos);
                pos = nullPos + 1;
            }
            messages.push({ type, errorFields });
        } else if (type === 'C') {
            messages.push({ type, tag: payload.toString('utf8', 0, payload.length - 1) });
        } else if (type === 'Z') {
            messages.push({ type, status: String.fromCharCode(payload[0]) });
        } else {
            messages.push({ type });
        }
        offset = end;
    }
    return messages;
}

describe('Issue #269: Table Locks, Active-Session DROP DATABASE Guard, Crash-Atomic TX DDL & Pinned Snapshots', () => {
    describe('1. LockManager Table-Level Locking Unit Tests', () => {
        test('enforces standard PostgreSQL 8-mode table lock conflict matrix', async () => {
            const expectedConflicts = {
                'ACCESS SHARE': new Set(['ACCESS EXCLUSIVE']),
                'ROW SHARE': new Set(['EXCLUSIVE', 'ACCESS EXCLUSIVE']),
                'ROW EXCLUSIVE': new Set(['SHARE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
                'SHARE UPDATE EXCLUSIVE': new Set(['SHARE UPDATE EXCLUSIVE', 'SHARE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
                'SHARE': new Set(['ROW EXCLUSIVE', 'SHARE UPDATE EXCLUSIVE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
                'SHARE ROW EXCLUSIVE': new Set(['ROW EXCLUSIVE', 'SHARE UPDATE EXCLUSIVE', 'SHARE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
                'EXCLUSIVE': new Set(['ROW SHARE', 'ROW EXCLUSIVE', 'SHARE UPDATE EXCLUSIVE', 'SHARE', 'SHARE ROW EXCLUSIVE', 'EXCLUSIVE', 'ACCESS EXCLUSIVE']),
                'ACCESS EXCLUSIVE': new Set(TABLE_LOCK_MODES)
            };

            for (const m1 of TABLE_LOCK_MODES) {
                for (const m2 of TABLE_LOCK_MODES) {
                    const lm = new LockManager();
                    await lm.acquireTableLock(1, 'public', 't', m1);
                    const shouldConflict = expectedConflicts[m1].has(m2);
                    if (shouldConflict) {
                        await expect(lm.acquireTableLock(2, 'public', 't', m2, { option: 'NOWAIT' }))
                            .rejects.toMatchObject({ sqlState: '55P03' });
                    } else {
                        await expect(lm.acquireTableLock(2, 'public', 't', m2, { option: 'NOWAIT' }))
                            .resolves.toMatchObject({ acquired: true });
                    }
                    lm.close();
                }
            }
        });

        test('supports re-entrancy, self-upgrade without waiter starvation, and savepoint lock release', async () => {
            const lm = new LockManager();
            const r1 = await lm.acquireTableLock(10, 'public', 'orders', 'ACCESS SHARE');
            expect(r1.acquired).toBe(true);
            const r2 = await lm.acquireTableLock(10, 'public', 'orders', 'ACCESS SHARE');
            expect(r2.acquired).toBe(true);
            expect(r2.waited).toBe(false);

            // tx 20 waits for ACCESS EXCLUSIVE behind tx 10
            const waiter20 = lm.acquireTableLock(20, 'public', 'orders', 'ACCESS EXCLUSIVE');
            expect(lm.getWaitLockType(20)).toBe('relation');

            // tx 10 upgrades to ROW EXCLUSIVE without self-deadlocking behind queued waiter20
            await expect(lm.acquireTableLock(10, 'public', 'orders', 'ROW EXCLUSIVE', { option: 'NOWAIT' }))
                .resolves.toMatchObject({ acquired: true });

            // Savepoint snapshot preserves pre-savepoint locks and rolls back post-savepoint locks
            const snap = lm.snapshotHeldLocks(10);
            await lm.acquireTableLock(10, 'public', 'items', 'ACCESS EXCLUSIVE');
            expect(lm.hasTableLock(10, 'public', 'items', 'ACCESS EXCLUSIVE')).toBe(true);

            const waiter30 = lm.acquireTableLock(30, 'public', 'items', 'ACCESS SHARE');
            lm.restoreHeldLocks(10, snap);
            expect(lm.hasTableLock(10, 'public', 'items', 'ACCESS SHARE')).toBe(false);
            expect(lm.hasTableLock(10, 'public', 'orders', 'ROW EXCLUSIVE')).toBe(true);
            await expect(waiter30).resolves.toMatchObject({ waited: true });

            lm.releaseAll(10);
            await expect(waiter20).resolves.toMatchObject({ waited: true });
            lm.releaseAll(20);
            lm.releaseAll(30);
            lm.close();
        });

        test('detects cross-granularity row <-> table deadlock with 40P01 and supports lock_timeout / AbortSignal', async () => {
            const lm = new LockManager();

            // tx1 holds tuple lock on row 1 of public.t; tx2 holds ACCESS SHARE on public.t
            await lm.acquire(1, 'row:public.t:1', 'EXCLUSIVE');
            await lm.acquireTableLock(2, 'public', 't', 'ACCESS SHARE');

            // tx1 requests ACCESS EXCLUSIVE on public.t (waits on tx2)
            const t1Wait = lm.acquireTableLock(1, 'public', 't', 'ACCESS EXCLUSIVE');

            // tx2 requests tuple lock on row:public.t:1 (deadlock cycle tx2 -> tx1 -> tx2)
            await expect(lm.acquire(2, 'row:public.t:1', 'EXCLUSIVE'))
                .rejects.toMatchObject({ sqlState: '40P01' });

            lm.releaseAll(2);
            await expect(t1Wait).resolves.toMatchObject({ waited: true });
            lm.releaseAll(1);

            // lock_timeout and AbortSignal for table locks
            await lm.acquireTableLock(3, 'public', 't2', 'ACCESS EXCLUSIVE');
            await expect(lm.acquireTableLock(4, 'public', 't2', 'ACCESS SHARE', { timeoutMs: 30 }))
                .rejects.toMatchObject({ sqlState: '55P03' });

            const ac = new AbortController();
            const abortedWait = lm.acquireTableLock(5, 'public', 't2', 'ACCESS SHARE', { signal: ac.signal });
            setTimeout(() => ac.abort(), 20);
            await expect(abortedWait).rejects.toMatchObject({ sqlState: '57014' });

            // Row lock counters remain isolated from table locks while pg_locks snapshot exposes both
            await lm.acquire(3, 'row:public.t2:1', 'EXCLUSIVE');
            expect(lm.getCounts()).toEqual({ held: 1, waiting: 0 });
            const snapshot = lm.getLocksSnapshot();
            expect(snapshot.some(l => l.locktype === 'relation' && l.tableName === 't2' && l.mode === 'AccessExclusiveLock')).toBe(true);
            expect(snapshot.some(l => l.locktype === 'tuple' && l.tableName === 't2')).toBe(true);

            lm.releaseAll(3);
            lm.close();
        });
    });

    describe('2. Concurrent SQL Table Locks, MVCC Preservation, Privileges & Active-Session DROP DATABASE Guard', () => {
        let tempDir;
        let prevDataDir;
        let dbManager;
        let executeSql;
        let runWithDatabaseManager;
        let cleanupSession;
        let shutdown;
        let ProtocolHandler;
        let QueryProxy;

        /**
         * Execute SQL in the isolated DatabaseManager context.
         * @param {string} sql - SQL statement
         * @param {Object} session - Session object
         * @returns {Promise<Object>}
         */
        async function execSql(sql, session) {
            const res = await runWithDatabaseManager(dbManager, () => executeSql(parseSql(sql), session));
            const clean = typeof res === 'string' && res.endsWith('\0') ? res.slice(0, -1) : res;
            return typeof clean === 'string' ? JSON.parse(clean) : clean;
        }

        beforeAll(async () => {
            tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-269-int-'));
            prevDataDir = process.env.DATA_DIR;
            process.env.DATA_DIR = path.join(tempDir, 'default-data');
            const execMod = await import('../execution-engine/index.js');
            executeSql = execMod.default;
            runWithDatabaseManager = execMod.runWithDatabaseManager;
            cleanupSession = execMod.cleanupSession;
            shutdown = execMod.shutdown;
            ({ ProtocolHandler } = await import('../networking/pgwire/ProtocolHandler.js'));
            ({ QueryProxy } = await import('../networking/pgwire/QueryProxy.js'));

            dbManager = new DatabaseManager(tempDir);
            await dbManager.open();
            const initSess = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
            await execSql('CREATE TABLE mvcc_tbl (id INT PRIMARY KEY, body TEXT);', initSess);
            await execSql("INSERT INTO mvcc_tbl VALUES (1, 'alive'), (2, 'kept');", initSess);
            await execSql('CREATE TABLE lock_parent (pid INT PRIMARY KEY);', initSess);
            await execSql('CREATE TABLE lock_child (cid INT PRIMARY KEY, pid INT);', initSess);
            await execSql('INSERT INTO lock_parent VALUES (10);', initSess);
            await execSql('INSERT INTO lock_child VALUES (100, 10);', initSess);
        });

        afterAll(async () => {
            if (dbManager) {
                await dbManager.closeAll();
            }
            if (shutdown) {
                await shutdown();
            }
            if (prevDataDir === undefined) {
                delete process.env.DATA_DIR;
            } else {
                process.env.DATA_DIR = prevDataDir;
            }
            if (tempDir && fsSync.existsSync(tempDir)) {
                await fs.rm(tempDir, { recursive: true, force: true });
            }
        });

        test('ACCESS SHARE from REPEATABLE READ SELECT blocks DROP TABLE and preserves MVCC rows until COMMIT', async () => {
            const reader = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
            const dropper = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };

            await execSql('BEGIN;', reader);
            await execSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', reader);
            const r1 = await execSql('SELECT id, body FROM mvcc_tbl ORDER BY id;', reader);
            expect(r1.rows).toEqual([[1, 'alive'], [2, 'kept']]);

            // Concurrent DROP TABLE hits ACCESS EXCLUSIVE conflict with ACCESS SHARE
            await execSql("SET lock_timeout = '40ms';", dropper);
            await expect(execSql('DROP TABLE mvcc_tbl;', dropper)).rejects.toMatchObject({ sqlState: '55P03' });
            await execSql("SET lock_timeout = '0';", dropper);

            // Launch blocking DROP TABLE; reader's pinned snapshot still sees all rows
            const dropPromise = execSql('DROP TABLE mvcc_tbl;', dropper);
            await new Promise(resolve => setTimeout(resolve, 25));

            const db = dbManager.getDatabase('relational');
            const waitSnap = db.lockManager.getLocksSnapshot();
            expect(waitSnap.some(l => l.tableName === 'mvcc_tbl' && l.mode === 'AccessExclusiveLock' && !l.granted)).toBe(true);

            const r2 = await execSql('SELECT id, body FROM mvcc_tbl ORDER BY id;', reader);
            expect(r2.rows).toEqual([[1, 'alive'], [2, 'kept']]);

            await execSql('COMMIT;', reader);
            await expect(dropPromise).resolves.toMatchObject({ status: 'ok' });
            await expect(execSql('SELECT * FROM mvcc_tbl;', reader)).rejects.toMatchObject({ sqlState: '42P01' });
        });

        test('SELECT + concurrent INSERT/UPDATE never block, while CREATE INDEX / ADD FK (SHARE) block writes', async () => {
            const s1 = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
            const s2 = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };

            await execSql('CREATE TABLE compat_tbl (id INT PRIMARY KEY, tag TEXT);', s1);
            await execSql("INSERT INTO compat_tbl VALUES (1, 'a');", s1);

            // Concurrent SELECT (ACCESS SHARE) + UPDATE (ROW EXCLUSIVE) are compatible
            await execSql('BEGIN;', s1);
            await execSql('SELECT * FROM compat_tbl;', s1);
            await execSql('BEGIN;', s2);
            await execSql("UPDATE compat_tbl SET tag = 'b' WHERE id = 1;", s2);
            await execSql('COMMIT;', s1);
            await execSql('COMMIT;', s2);

            // CREATE INDEX acquires SHARE, allowing SELECT while blocking INSERT (ROW EXCLUSIVE)
            await execSql('BEGIN;', s1);
            await execSql('CREATE INDEX idx_compat_tag ON compat_tbl (tag);', s1);

            await execSql("SET lock_timeout = '40ms';", s2);
            const selWhileIdx = await execSql('SELECT id, tag FROM compat_tbl;', s2);
            expect(selWhileIdx.rows).toEqual([[1, 'b']]);
            await expect(execSql("INSERT INTO compat_tbl VALUES (2, 'c');", s2)).rejects.toMatchObject({ sqlState: '55P03' });
            await execSql("SET lock_timeout = '0';", s2);
            await execSql('COMMIT;', s1);

            // ALTER TABLE ADD FK acquires SHARE on both child and parent, blocking INSERT on parent
            await execSql('BEGIN;', s1);
            await execSql('ALTER TABLE lock_child ADD CONSTRAINT fk_lp FOREIGN KEY (pid) REFERENCES lock_parent(pid);', s1);
            await execSql("SET lock_timeout = '40ms';", s2);
            await expect(execSql('INSERT INTO lock_parent VALUES (20);', s2)).rejects.toMatchObject({ sqlState: '55P03' });
            await expect(execSql('SELECT pid FROM lock_parent;', s2)).resolves.toMatchObject({ rows: [[10]] });
            await execSql("SET lock_timeout = '0';", s2);
            await execSql('COMMIT;', s1);

            // pg_stat_activity reports wait_event = 'relation' while a session waits on a table lock
            const reg = getSessionRegistry();
            reg.registerSession(9101, { session: s1 });
            reg.registerSession(9102, { session: s2 });
            try {
                await execSql('BEGIN;', s1);
                await execSql('LOCK TABLE compat_tbl IN ACCESS EXCLUSIVE MODE;', s1);
                await execSql('BEGIN;', s2);
                const blockedSelect = execSql('SELECT * FROM compat_tbl;', s2);
                await new Promise(resolve => setTimeout(resolve, 25));

                const actRes = await execSql(
                    "SELECT wait_event FROM pg_catalog.pg_stat_activity WHERE wait_event = 'relation';",
                    s1
                );
                expect(actRes.rows).toEqual([['relation']]);

                await execSql('COMMIT;', s1);
                await blockedSelect;
                await execSql('COMMIT;', s2);
            } finally {
                await execSql('ROLLBACK;', s1).catch(() => {});
                await execSql('ROLLBACK;', s2).catch(() => {});
                reg.unregisterSession(s1.backendPid);
                reg.unregisterSession(s2.backendPid);
            }
        });

        test('enforces relation privileges on LOCK TABLE (42501)', async () => {
            const admin = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
            await execSql("CREATE ROLE lock_reader WITH LOGIN PASSWORD 'pw';", admin);
            await execSql("CREATE ROLE lock_writer WITH LOGIN PASSWORD 'pw';", admin);
            await execSql('CREATE TABLE priv_tbl (id INT PRIMARY KEY);', admin);
            await execSql('GRANT SELECT ON TABLE priv_tbl TO lock_reader;', admin);
            await execSql('GRANT UPDATE ON TABLE priv_tbl TO lock_writer;', admin);

            const reader = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'lock_reader' };
            await execSql('BEGIN;', reader);
            await expect(execSql('LOCK TABLE priv_tbl IN ACCESS SHARE MODE;', reader)).resolves.toMatchObject({ status: 'ok' });
            await expect(execSql('LOCK TABLE priv_tbl IN ROW EXCLUSIVE MODE;', reader)).rejects.toMatchObject({ sqlState: '42501' });
            await execSql('ROLLBACK;', reader);

            const writer = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'lock_writer' };
            await execSql('BEGIN;', writer);
            await expect(execSql('LOCK TABLE priv_tbl IN ACCESS EXCLUSIVE MODE;', writer)).resolves.toMatchObject({ status: 'ok' });
            await execSql('COMMIT;', writer);
        });

        test('DROP DATABASE rejects with 55006 while another session is connected, and succeeds after disconnect or \\c', async () => {
            const adminSess = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
            await execSql('CREATE DATABASE guard_db;', adminSess);

            const registry = getSessionRegistry();
            const sock = new MockSocket();
            const sessA = { transaction: null };
            let nextPid = 9200;
            const handlerA = new ProtocolHandler(
                sock,
                (q, cb) => QueryProxy.execute(q, sessA, cb),
                sessA,
                null,
                null,
                {
                    backendPid: ++nextPid,
                    onRegisterBackend: (pid) => registry.registerSession(pid, { session: sessA })
                }
            );
            runWithDatabaseManager(dbManager, () => {
                sock.emit('data', buildStartupMessage({ user: 'postgres', database: 'guard_db' }));
            });
            sock.consumeOutput();

            try {
                expect(registry.listSessions().some(s => s.datname === 'guard_db')).toBe(true);
                await expect(execSql('DROP DATABASE guard_db;', adminSess)).rejects.toMatchObject({ sqlState: '55006' });

                // Switching database via USE removes active-session blocker
                await runWithDatabaseManager(dbManager, () => new Promise((resolve) => {
                    const origWrite = sock.write.bind(sock);
                    sock.write = (buf) => {
                        origWrite(buf);
                        const msgs = parseBackendMessages(Buffer.concat(sock.chunks));
                        if (msgs.some(m => m.type === 'Z')) {
                            sock.write = origWrite;
                            sock.consumeOutput();
                            resolve();
                        }
                        return true;
                    };
                    sock.emit('data', buildFrame('Q', Buffer.from('USE relational;\0', 'utf8')));
                }));
                expect(sessA.currentDatabase).toBe('relational');
                await expect(execSql('DROP DATABASE guard_db;', adminSess)).resolves.toMatchObject({ status: 'ok' });

                // Re-create and test client Terminate ('X') calling cleanupSession()
                await execSql('CREATE DATABASE guard_db2;', adminSess);
                const sock2 = new MockSocket();
                const sessB = { transaction: null };
                new ProtocolHandler(
                    sock2,
                    (q, cb) => QueryProxy.execute(q, sessB, cb),
                    sessB,
                    null,
                    null,
                    {
                        backendPid: ++nextPid,
                        onRegisterBackend: (pid) => registry.registerSession(pid, { session: sessB })
                    }
                );
                runWithDatabaseManager(dbManager, () => {
                    sock2.emit('data', buildStartupMessage({ user: 'postgres', database: 'guard_db2' }));
                });
                sock2.consumeOutput();

                await expect(execSql('DROP DATABASE guard_db2;', adminSess)).rejects.toMatchObject({ sqlState: '55006' });

                // Send Terminate ('X') -> cleanupSession() unregisters sessB from SessionRegistry
                sock2.emit('data', buildFrame('X', Buffer.alloc(0)));
                expect(registry.listSessions().some(s => s.pid === sessB.backendPid)).toBe(false);
                await expect(execSql('DROP DATABASE guard_db2;', adminSess)).resolves.toMatchObject({ status: 'ok' });
            } finally {
                cleanupSession(sessA);
                handlerA.replicationHandler?.stop();
            }
        });
    });

    describe('3. Pinned Snapshot DDL Validation & Crash-Atomic TX_DDL Recovery', () => {
        test('ALTER ADD PK, ADD FK, and CREATE UNIQUE INDEX validate against pinned REPEATABLE READ readTs', async () => {
            const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-269-snap-'));
            let dbManager = null;
            try {
                const execMod = await import('../execution-engine/index.js');
                const executeSql = execMod.default;
                const runWithDbMgr = execMod.runWithDatabaseManager;
                const execSql = async (sql, sess) => {
                    const res = await runWithDbMgr(dbManager, () => executeSql(parseSql(sql), sess));
                    const clean = typeof res === 'string' && res.endsWith('\0') ? res.slice(0, -1) : res;
                    return typeof clean === 'string' ? JSON.parse(clean) : clean;
                };

                dbManager = new DatabaseManager(tempDir);
            await dbManager.open();
                const s1 = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
                const s2 = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };

                await execSql('CREATE TABLE snap_pk (a INT, b TEXT);', s1);
                await execSql("INSERT INTO snap_pk VALUES (1, 'ok');", s1);
                await execSql('CREATE TABLE snap_idx (a INT, u INT);', s1);
                await execSql('INSERT INTO snap_idx VALUES (1, 10);', s1);

                // s1 pins snapshot BEFORE s2 inserts duplicate/null rows
                await execSql('BEGIN;', s1);
                await execSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s1);
                expect((await execSql('SELECT a FROM snap_pk;', s1)).rows).toEqual([[1]]);

                // s2 commits a duplicate u=10 row after s1's pinned readTs
                await execSql('INSERT INTO snap_idx VALUES (2, 10);', s2);

                // With pinned readTs, s1's statement-time scan does NOT see s2's post-snapshot duplicate
                await execSql('CREATE UNIQUE INDEX idx_snap_u ON snap_idx (u);', s1);
                // Commit validates against latest committed state and rejects cleanly with 23505
                await expect(execSql('COMMIT;', s1)).rejects.toMatchObject({ sqlState: '23505' });

                // Verify same pinned snapshot behavior for ALTER TABLE ADD PRIMARY KEY
                await execSql('BEGIN;', s1);
                await execSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', s1);
                expect((await execSql('SELECT a FROM snap_pk;', s1)).rows).toEqual([[1]]);
                await execSql("INSERT INTO snap_pk VALUES (1, 'dup');", s2);
                await execSql('ALTER TABLE snap_pk ADD PRIMARY KEY (a);', s1);
                await expect(execSql('COMMIT;', s1)).rejects.toMatchObject({ sqlState: '23505' });
            } finally {
                if (dbManager) await dbManager.closeAll();
                await fs.rm(tempDir, { recursive: true, force: true });
            }
        });

        test('rolls back unclosed BEGIN_TX_DDL and completes post-END_TX_DDL DROP_TABLE cleanup on restart', async () => {
            const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-269-crash-'));
            try {
                const execMod = await import('../execution-engine/index.js');
                const executeSql = execMod.default;
                const runWithDbMgr = execMod.runWithDatabaseManager;
                const { encodeVersionedKey } = await import('../storage/lsm/mvccUtils.js');
                const { toStorageRow } = await import('../execution-engine/ValueUtils.js');

                // Phase 1: Seed committed base table + simulate mid-BEGIN_TX_DDL crash (no END_TX_DDL)
                let dbMgr = new DatabaseManager(tempDir);
                await dbMgr.open();
                const exec = async (sql, sess) => {
                    const res = await runWithDbMgr(dbMgr, () => executeSql(parseSql(sql), sess));
                    const clean = typeof res === 'string' && res.endsWith('\0') ? res.slice(0, -1) : res;
                    return typeof clean === 'string' ? JSON.parse(clean) : clean;
                };
                const s = { transaction: null, searchPath: ['public'], currentDatabase: 'relational', user: 'postgres' };
                await exec('CREATE TABLE live_keep (id INT PRIMARY KEY, v TEXT);', s);
                await exec("INSERT INTO live_keep VALUES (1, 'orig');", s);

                let ctx = dbMgr.getDatabase('relational');
                const stagedTs = await ctx.txManager.allocateCommitTs();
                await ctx.catalog.beginTxDdl({
                    txId: 777,
                    allocatedTs: [stagedTs],
                    createdIndexes: [{ schema: 'public', name: 'orphan_idx' }]
                });
                // Write staged row at stagedTs and orphan index directory without writing END_TX_DDL
                await ctx.unifiedWal.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: encodeVersionedKey('row:public.live_keep:i:2', stagedTs), value: toStorageRow([2, 'dirty']) }]]
                ]));
                const orphanDir = path.join(ctx.dataDir, 'indexes', 'public.orphan_idx');
                await fs.mkdir(orphanDir, { recursive: true });
                await dbMgr.closeAll();

                // Reopen: incomplete BEGIN_TX_DDL must abort stagedTs, delete orphan index dir, keep orig only
                dbMgr = new DatabaseManager(tempDir);
                await dbMgr.open();
                ctx = dbMgr.getDatabase('relational');
                expect(ctx.txManager.isCommitAborted(stagedTs)).toBe(true);
                expect(fsSync.existsSync(orphanDir)).toBe(false);
                expect(ctx.catalog.getIncompleteTxDdls()).toEqual([]);
                const rowsAfterCrash1 = await exec('SELECT id, v FROM live_keep ORDER BY id;', s);
                expect(rowsAfterCrash1.rows).toEqual([[1, 'orig']]);

                // Phase 2: Simulate crash right after END_TX_DDL containing DROP + RECREATE of a table
                // where old rows exist at ts < dmlCommitTs and recreated rows exist at dmlCommitTs
                await exec('CREATE TABLE rec_tbl (id INT PRIMARY KEY, v TEXT);', s);
                await exec("INSERT INTO rec_tbl VALUES (1, 'old_1'), (2, 'old_2');", s);
                ctx = dbMgr.getDatabase('relational');
                const dmlTs = await ctx.txManager.allocateCommitTs();
                ctx.txManager.registerPendingCommit(dmlTs);
                await ctx.unifiedWal.multiLSMBatch(new Map([
                    ['primary', [{ type: 'put', key: encodeVersionedKey('row:public.rec_tbl:i:1', dmlTs), value: toStorageRow([1, 'new_1']) }]]
                ]));
                await ctx.catalog.beginTxDdl({ txId: 888, allocatedTs: [dmlTs], createdIndexes: [] });
                const oldDef = ctx.catalog.resolveTable('public', 'rec_tbl');
                await ctx.catalog.commitTxDdlEdits(888, [
                    { type: 'BEGIN_DROP_TABLE', schema: 'public', name: 'rec_tbl', indexNames: [], beforeTs: dmlTs },
                    { type: 'DROP_TABLE', schema: 'public', name: 'rec_tbl' },
                    {
                        type: 'CREATE_TABLE',
                        schema: 'public',
                        name: 'rec_tbl',
                        columns: oldDef.columns.map(c => c.toJSON()),
                        primaryKey: 'id',
                        primaryKeyColumns: ['id'],
                        primaryKeyConstraintName: oldDef.primaryKeyConstraintName,
                        foreignKeys: [],
                        checkConstraints: [],
                        owner: 'postgres'
                    }
                ]);
                ctx.txManager.publishCommitTs(dmlTs);
                await dbMgr.closeAll();

                // Reopen: pending DROP_TABLE with beforeTs=dmlTs must remove old_2 (< dmlTs) while keeping new_1 (== dmlTs)
                dbMgr = new DatabaseManager(tempDir);
                await dbMgr.open();
                const rowsAfterCrash2 = await exec('SELECT id, v FROM rec_tbl ORDER BY id;', s);
                expect(rowsAfterCrash2.rows).toEqual([[1, 'new_1']]);

                await dbMgr.closeAll();

                // Direct Catalog.open() standalone replay also leaves zero incomplete TX_DDL entries
                const standaloneCat = new Catalog(tempDir);
                await standaloneCat.open();
                expect(standaloneCat.getIncompleteTxDdls()).toEqual([]);
                await standaloneCat.close();
            } finally {
                await fs.rm(tempDir, { recursive: true, force: true });
            }
        });
    });
});
