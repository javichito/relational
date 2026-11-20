import fs from 'fs';
import os from 'os';
import path from 'path';
import parseSql from '../parser/index.js';
import { LockManager, parseLockTimeoutMs } from '../execution-engine/LockManager.js';
import { DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';
import { Binder } from '../query-processor/binder/Binder.js';

/**
 * Yields to the macrotask queue so concurrent async queries reach their lock wait point.
 * @param {number} [ms=15]
 * @returns {Promise<void>}
 */
function tick(ms = 15) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

describe('PR 6: Pessimistic Row-Level LockManager, EvalPlanQual & SSI Write-Skew Detection (#186)', () => {
    let tempDir;
    let executeSql;
    let getDatabaseManager;
    let cleanupSession;
    let shutdown;

    /**
     * Execute a SQL statement in-process against `executeSql` and parse its JSON response.
     * @param {string} sql
     * @param {Object} session
     * @param {Array<*>|null} [params=null] - Bound $1..$N parameter values
     * @returns {Promise<Object>}
     */
    async function runSql(sql, session, params = null) {
        const raw = await executeSql(parseSql(sql), session, params);
        const trimmed = raw.endsWith('\0') ? raw.slice(0, -1) : raw;
        return JSON.parse(trimmed);
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-lock-ssi-'));
        process.env.DATA_DIR = tempDir;

        const engine = await import('../execution-engine/index.js');
        executeSql = engine.default;
        getDatabaseManager = engine.getDatabaseManager;
        cleanupSession = engine.cleanupSession;
        shutdown = engine.shutdown;
    });

    afterAll(async () => {
        if (shutdown) {
            await shutdown();
        }
        if (tempDir && fs.existsSync(tempDir)) {
            fs.rmSync(tempDir, { recursive: true, force: true });
        }
    });

    describe('1. LockManager & Binder Unit Tests', () => {
        test('parseLockTimeoutMs parses numbers, plain ms strings, units, and zero/null values', () => {
            expect(parseLockTimeoutMs(null)).toBe(0);
            expect(parseLockTimeoutMs(undefined)).toBe(0);
            expect(parseLockTimeoutMs('0')).toBe(0);
            expect(parseLockTimeoutMs(0)).toBe(0);
            expect(parseLockTimeoutMs(-50)).toBe(0);
            expect(parseLockTimeoutMs(125)).toBe(125);
            expect(parseLockTimeoutMs('80')).toBe(80);
            expect(parseLockTimeoutMs('80ms')).toBe(80);
            expect(parseLockTimeoutMs('2s')).toBe(2000);
            expect(parseLockTimeoutMs('1min')).toBe(60000);
            expect(parseLockTimeoutMs('1h')).toBe(3600000);
        });

        test('LockManager prevents writer starvation and wakes queued SHARE waiters when EXCLUSIVE waiter times out', async () => {
            const lm = new LockManager();
            const order = [];

            // T1 holds SHARE
            await lm.acquire(1, 'k1', 'SHARE');

            // T2 queues for EXCLUSIVE
            const t2Promise = lm.acquire(2, 'k1', 'EXCLUSIVE').then(() => order.push('T2'));
            // T3 requests SHARE while T2 is queued -> must queue BEHIND T2 for fairness
            const t3Promise = lm.acquire(3, 'k1', 'SHARE').then(() => order.push('T3'));

            await tick();
            expect(order).toEqual([]);

            // Release T1 -> T2 gets EXCLUSIVE first (NOT T3!)
            lm.releaseAll(1);
            await t2Promise;
            expect(order).toEqual(['T2']);

            // Release T2 -> T3 now gets SHARE
            lm.releaseAll(2);
            await t3Promise;
            expect(order).toEqual(['T2', 'T3']);
            lm.releaseAll(3);
            expect(lm.getTotalLockedKeys()).toBe(0);

            // Timeout wakeup: T10 holds SHARE, T11 waits on EXCLUSIVE with 40ms timeout,
            // T12 queues on SHARE behind T11. When T11 times out, T12 wakes immediately!
            await lm.acquire(10, 'k2', 'SHARE');
            const t11Promise = lm.acquire(11, 'k2', 'EXCLUSIVE', { timeoutMs: 40 });
            const t12Promise = lm.acquire(12, 'k2', 'SHARE');

            await expect(t11Promise).rejects.toMatchObject({ sqlState: '55P03' });
            await expect(t12Promise).resolves.toEqual({ acquired: true, skipped: false });

            lm.releaseAll(10);
            lm.releaseAll(12);
            expect(lm.getTotalLockedKeys()).toBe(0);
        });

        test('LockManager detects 3-way deadlock cycle immediately with SQLSTATE 40P01', async () => {
            const lm = new LockManager();
            await lm.acquire(1, 'r1', 'EXCLUSIVE');
            await lm.acquire(2, 'r2', 'EXCLUSIVE');
            await lm.acquire(3, 'r3', 'EXCLUSIVE');

            const w1 = lm.acquire(1, 'r2', 'EXCLUSIVE'); // 1 -> 2
            const w2 = lm.acquire(2, 'r3', 'EXCLUSIVE'); // 2 -> 3

            // 3 -> 1 completes cycle 3 -> 1 -> 2 -> 3
            await expect(lm.acquire(3, 'r1', 'EXCLUSIVE')).rejects.toMatchObject({
                sqlState: '40P01',
                message: expect.stringMatching(/deadlock/i)
            });

            // Releasing T3 unblocks T2, then releasing T2 unblocks T1
            lm.releaseAll(3);
            await expect(w2).resolves.toEqual({ acquired: true, skipped: false });
            lm.releaseAll(2);
            await expect(w1).resolves.toEqual({ acquired: true, skipped: false });
            lm.releaseAll(1);
            expect(lm.getTotalLockedKeys()).toBe(0);
        });

        test('Binder rejects FOR UPDATE/FOR SHARE with GROUP BY, HAVING, aggregates, DISTINCT, and set operations (0A000)', async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS bind_lock_t;', admin);
            await runSql('CREATE TABLE bind_lock_t (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER);', admin);

            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const binder = new Binder(db.catalog, ['public']);

            await expect(
                runSql('SELECT grp, COUNT(*) FROM bind_lock_t GROUP BY grp FOR UPDATE;', admin)
            ).rejects.toMatchObject({ sqlState: '0A000' });

            await expect(
                runSql('SELECT grp FROM bind_lock_t GROUP BY grp HAVING COUNT(*) > 0 FOR SHARE;', admin)
            ).rejects.toMatchObject({ sqlState: '0A000' });

            await expect(
                runSql('SELECT COUNT(*) FROM bind_lock_t FOR UPDATE;', admin)
            ).rejects.toMatchObject({ sqlState: '0A000' });

            await expect(
                runSql('SELECT id FROM bind_lock_t UNION SELECT id FROM bind_lock_t FOR UPDATE;', admin)
            ).rejects.toMatchObject({ sqlState: '0A000' });

            await expect(
                runSql('SELECT id FROM bind_lock_t INTERSECT SELECT id FROM bind_lock_t FOR SHARE;', admin)
            ).rejects.toMatchObject({ sqlState: '0A000' });

            await expect(
                runSql('SELECT id FROM bind_lock_t EXCEPT SELECT id FROM bind_lock_t FOR UPDATE;', admin)
            ).rejects.toMatchObject({ sqlState: '0A000' });

            // Verify DISTINCT check in Binder for AST nodes carrying distinct: true
            const ast = parseSql('SELECT id FROM bind_lock_t FOR UPDATE;');
            ast.distinct = true;
            expect(() => binder.bind(ast)).toThrow(/DISTINCT/i);
            try {
                binder.bind(ast);
            } catch (err) {
                expect(err.sqlState).toBe('0A000');
            }
        });
    });

    describe('2. Multi-Session Row Locking (FOR UPDATE / FOR SHARE / NOWAIT / SKIP LOCKED / Deadlock)', () => {
        beforeEach(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS acc;', admin);
            await runSql('DROP TABLE IF EXISTS jobs;', admin);
            await runSql('CREATE TABLE acc (id INTEGER PRIMARY KEY, name TEXT, bal INTEGER);', admin);
            await runSql("INSERT INTO acc VALUES (1, 'Alice', 100), (2, 'Bob', 200), (3, 'Carol', 300);", admin);

            await runSql('CREATE TABLE jobs (id INTEGER PRIMARY KEY, status TEXT, worker TEXT);', admin);
            await runSql("INSERT INTO jobs VALUES (1, 'open', NULL), (2, 'open', NULL), (3, 'open', NULL);", admin);
        });

        test('Blocking FOR UPDATE waits until holder commits and sees updated row under READ COMMITTED', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };
            let t2Resolved = false;

            await runSql('BEGIN;', t1);
            const r1 = await runSql('SELECT id, bal FROM acc WHERE id = 1 FOR UPDATE;', t1);
            expect(r1.rows).toEqual([[1, 100]]);

            await runSql('BEGIN;', t2);
            const t2Query = runSql('SELECT id, bal FROM acc WHERE id = 1 FOR UPDATE;', t2).then(res => {
                t2Resolved = true;
                return res;
            });

            await tick(25);
            expect(t2Resolved).toBe(false);

            // T1 updates row and commits -> T2 wakes up and observes committed balance 250
            await runSql('UPDATE acc SET bal = 250 WHERE id = 1;', t1);
            await runSql('COMMIT;', t1);

            const r2 = await t2Query;
            expect(t2Resolved).toBe(true);
            expect(r2.rows).toEqual([[1, 250]]);
            await runSql('COMMIT;', t2);

            // Also verify ROLLBACK releases lock cleanly and T2 sees unchanged value
            t2Resolved = false;
            await runSql('BEGIN;', t1);
            await runSql('SELECT id FROM acc WHERE id = 2 FOR UPDATE;', t1);
            await runSql('UPDATE acc SET bal = 999 WHERE id = 2;', t1);

            await runSql('BEGIN;', t2);
            const t2AfterRb = runSql('SELECT id, bal FROM acc WHERE id = 2 FOR UPDATE;', t2).then(res => {
                t2Resolved = true;
                return res;
            });
            await tick(25);
            expect(t2Resolved).toBe(false);

            await runSql('ROLLBACK;', t1);
            const r2AfterRb = await t2AfterRb;
            expect(r2AfterRb.rows).toEqual([[2, 200]]);
            await runSql('COMMIT;', t2);
        });

        test('FOR SHARE allows concurrent shared locks while blocking FOR UPDATE until ALL shared holders finish', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };
            const t3 = { transaction: null };
            let t3Resolved = false;

            await runSql('BEGIN;', t1);
            await runSql('BEGIN;', t2);
            await runSql('BEGIN;', t3);

            // Both T1 and T2 acquire FOR SHARE concurrently without blocking
            const s1 = await runSql('SELECT id, bal FROM acc WHERE id = 1 FOR SHARE;', t1);
            const s2 = await runSql('SELECT id, bal FROM acc WHERE id = 1 FOR SHARE;', t2);
            expect(s1.rows).toEqual([[1, 100]]);
            expect(s2.rows).toEqual([[1, 100]]);

            // T3 requests FOR UPDATE -> must block while both T1 and T2 hold SHARE
            const t3Query = runSql('SELECT id, bal FROM acc WHERE id = 1 FOR UPDATE;', t3).then(res => {
                t3Resolved = true;
                return res;
            });

            await tick(25);
            expect(t3Resolved).toBe(false);

            // T1 commits -> T2 still holds SHARE, so T3 must STILL remain blocked!
            await runSql('COMMIT;', t1);
            await tick(25);
            expect(t3Resolved).toBe(false);

            // T2 rolls back -> T3 wakes immediately!
            await runSql('ROLLBACK;', t2);
            const r3 = await t3Query;
            expect(t3Resolved).toBe(true);
            expect(r3.rows).toEqual([[1, 100]]);
            await runSql('COMMIT;', t3);
        });

        test('Lock upgrade (FOR SHARE -> FOR UPDATE): sole holder upgrades immediately; dual upgrade triggers 40P01 deadlock', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            // Sole holder upgrades immediately without blocking
            await runSql('BEGIN;', t1);
            await runSql('SELECT id FROM acc WHERE id = 1 FOR SHARE;', t1);
            const upgraded = await runSql('SELECT id, bal FROM acc WHERE id = 1 FOR UPDATE;', t1);
            expect(upgraded.rows).toEqual([[1, 100]]);
            await runSql('COMMIT;', t1);

            // Two concurrent SHARE holders both trying to upgrade -> immediate 40P01 deadlock!
            await runSql('BEGIN;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SELECT id FROM acc WHERE id = 1 FOR SHARE;', t1);
            await runSql('SELECT id FROM acc WHERE id = 1 FOR SHARE;', t2);

            const t1Upgrade = runSql('SELECT id, bal FROM acc WHERE id = 1 FOR UPDATE;', t1);
            await tick(20);

            await expect(
                runSql('SELECT id, bal FROM acc WHERE id = 1 FOR UPDATE;', t2)
            ).rejects.toMatchObject({ sqlState: '40P01' });

            // T2 aborted and released its SHARE lock -> T1's upgrade completes immediately!
            const t1Res = await t1Upgrade;
            expect(t1Res.rows).toEqual([[1, 100]]);
            await runSql('COMMIT;', t1);
        });

        test('NOWAIT fails immediately with SQLSTATE 55P03 on locked row', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE;', t1);

            await expect(
                runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE NOWAIT;', t2)
            ).rejects.toMatchObject({ sqlState: '55P03' });

            await expect(
                runSql('SELECT id FROM acc WHERE id = 1 FOR SHARE NOWAIT;', t2)
            ).rejects.toMatchObject({ sqlState: '55P03' });

            // Unlocked row 2 succeeds with NOWAIT
            const ok = await runSql('SELECT id FROM acc WHERE id = 2 FOR UPDATE NOWAIT;', t2);
            expect(ok.rows).toEqual([[2]]);

            await runSql('COMMIT;', t1);
        });

        test('SKIP LOCKED with ORDER BY ... LIMIT 1 returns next unlocked row (job queue pattern)', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };
            const t3 = { transaction: null };

            await runSql('BEGIN;', t1);
            const j1 = await runSql("SELECT id FROM jobs WHERE status = 'open' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED;", t1);
            expect(j1.rows).toEqual([[1]]);

            await runSql('BEGIN;', t2);
            const j2 = await runSql("SELECT id FROM jobs WHERE status = 'open' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED;", t2);
            expect(j2.rows).toEqual([[2]]);

            await runSql('BEGIN;', t3);
            const j3 = await runSql("SELECT id FROM jobs WHERE status = 'open' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED;", t3);
            expect(j3.rows).toEqual([[3]]);

            // All 3 rows are locked -> next worker gets empty result immediately without blocking
            const t4 = { transaction: null };
            const j4 = await runSql("SELECT id FROM jobs WHERE status = 'open' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED;", t4);
            expect(j4.rows).toEqual([]);

            await runSql('COMMIT;', t1);
            await runSql('COMMIT;', t2);
            await runSql('COMMIT;', t3);
        });

        test('lock_timeout cancels waiting lock request with SQLSTATE 55P03', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE;', t1);

            await runSql("SET lock_timeout = '80ms';", t2);
            const start = Date.now();
            await expect(
                runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE;', t2)
            ).rejects.toMatchObject({
                sqlState: '55P03',
                message: expect.stringMatching(/lock timeout/i)
            });
            const elapsed = Date.now() - start;
            expect(elapsed).toBeGreaterThanOrEqual(60);

            await runSql('COMMIT;', t1);
        });

        test('2-transaction AB/BA deadlock triggers immediate SQLSTATE 40P01 and unblocks survivor', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('BEGIN;', t2);

            await runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE;', t1);
            await runSql('SELECT id FROM acc WHERE id = 2 FOR UPDATE;', t2);

            // T1 waits for row 2 (held by T2)
            const t1Wait = runSql('SELECT id, bal FROM acc WHERE id = 2 FOR UPDATE;', t1);
            await tick(20);

            // T2 requests row 1 (held by T1) -> immediate deadlock 40P01!
            await expect(
                runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE;', t2)
            ).rejects.toMatchObject({
                sqlState: '40P01',
                message: expect.stringMatching(/deadlock/i)
            });

            // T2 aborted & released row 2 -> T1 unblocks immediately and commits
            const t1Res = await t1Wait;
            expect(t1Res.rows).toEqual([[2, 200]]);
            await runSql('COMMIT;', t1);
        });

        test('cleanupSession and transaction failure immediately release held locks so waiters unblock', async () => {
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            // Case 1: client disconnect via cleanupSession
            await runSql('BEGIN;', t1);
            const t1TxId = t1.transaction.txId;
            await runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE;', t1);
            expect(db.lockManager.getHeldLockCount(t1TxId)).toBe(1);

            await runSql('BEGIN;', t2);
            let t2Unblocked = false;
            const t2Wait = runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE;', t2).then(r => {
                t2Unblocked = true;
                return r;
            });
            await tick(20);
            expect(t2Unblocked).toBe(false);

            cleanupSession(t1);
            expect(db.lockManager.getHeldLockCount(t1TxId)).toBe(0);

            const t2Res = await t2Wait;
            expect(t2Unblocked).toBe(true);
            expect(t2Res.rows).toEqual([[1]]);
            await runSql('COMMIT;', t2);

            // Case 2: PgWire-style failed transaction (trackFailedTransaction = true) releases locks BEFORE ROLLBACK
            const pgT1 = { transaction: null, trackFailedTransaction: true };
            const pgT2 = { transaction: null };
            await runSql('BEGIN;', pgT1);
            await runSql('SELECT id FROM acc WHERE id = 2 FOR UPDATE;', pgT1);

            const pgT2Wait = runSql('SELECT id FROM acc WHERE id = 2 FOR UPDATE;', pgT2);
            await tick(20);

            // Trigger an error inside pgT1 -> transitions to failed = true and releases locks immediately
            await expect(runSql('SELECT 1 / 0;', pgT1)).rejects.toThrow();
            expect(pgT1.transaction.failed).toBe(true);

            // pgT2 unblocks immediately even before pgT1 sends ROLLBACK!
            expect((await pgT2Wait).rows).toEqual([[2]]);
            await runSql('ROLLBACK;', pgT1);
            expect(db.lockManager.getTotalLockedKeys()).toBe(0);
        });

        test('FOR UPDATE on JOIN locks contributing base-table rows and filters excluded rows cleanly', async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS join_child;', admin);
            await runSql('CREATE TABLE join_child (cid INTEGER PRIMARY KEY, acc_id INTEGER, note TEXT);', admin);
            await runSql("INSERT INTO join_child VALUES (10, 1, 'a1'), (20, 2, 'b2');", admin);

            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            const joined = await runSql(
                'SELECT acc.id, join_child.note FROM acc INNER JOIN join_child ON acc.id = join_child.acc_id WHERE acc.id = 1 FOR UPDATE;',
                t1
            );
            expect(joined.rows).toEqual([[1, 'a1']]);

            // Both acc(1) and join_child(10) must be locked, while acc(2) and join_child(20) are NOT locked
            await expect(runSql('SELECT id FROM acc WHERE id = 1 FOR UPDATE NOWAIT;', t2)).rejects.toMatchObject({ sqlState: '55P03' });
            await expect(runSql('SELECT cid FROM join_child WHERE cid = 10 FOR UPDATE NOWAIT;', t2)).rejects.toMatchObject({ sqlState: '55P03' });
            expect((await runSql('SELECT id FROM acc WHERE id = 2 FOR UPDATE NOWAIT;', t2)).rows).toEqual([[2]]);
            expect((await runSql('SELECT cid FROM join_child WHERE cid = 20 FOR UPDATE NOWAIT;', t2)).rows).toEqual([[20]]);

            await runSql('COMMIT;', t1);
        });
    });

    describe('3. Pessimistic Write Locks, Zero Lost Updates & EvalPlanQual for UPDATE / DELETE / INSERT', () => {
        beforeEach(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS counters;', admin);
            await runSql('DROP TABLE IF EXISTS epq_jobs;', admin);
            await runSql('CREATE TABLE counters (id INTEGER PRIMARY KEY, val INTEGER);', admin);
            await runSql('INSERT INTO counters VALUES (1, 0), (2, 100);', admin);

            await runSql('CREATE TABLE epq_jobs (id INTEGER PRIMARY KEY, status TEXT, owner TEXT);', admin);
            await runSql("INSERT INTO epq_jobs VALUES (1, 'open', NULL), (2, 'open', NULL);", admin);
        });

        test('20 concurrent autocommit UPDATE increments suffer ZERO lost updates', async () => {
            const updates = Array.from({ length: 20 }, () => {
                const sess = { transaction: null };
                return runSql('UPDATE counters SET val = val + 1 WHERE id = 1;', sess);
            });

            const results = await Promise.all(updates);
            for (const res of results) {
                expect(res.rowCount).toBe(1);
            }

            const verify = await runSql('SELECT val FROM counters WHERE id = 1;', { transaction: null });
            expect(verify.rows).toEqual([[20]]);

            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            expect(db.lockManager.getTotalLockedKeys()).toBe(0);
        });

        test('Concurrent explicit READ COMMITTED UPDATEs serialize with zero lost updates via EvalPlanQual', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('UPDATE counters SET val = val + 10 WHERE id = 2;', t1);

            await runSql('BEGIN;', t2);
            let t2Finished = false;
            const t2Update = runSql('UPDATE counters SET val = val + 15 WHERE id = 2;', t2).then(res => {
                t2Finished = true;
                return res;
            });

            await tick(25);
            expect(t2Finished).toBe(false);

            await runSql('COMMIT;', t1);
            const t2Res = await t2Update;
            expect(t2Res.rowCount).toBe(1);
            await runSql('COMMIT;', t2);

            const final = await runSql('SELECT val FROM counters WHERE id = 2;', { transaction: null });
            expect(final.rows).toEqual([[125]]);
        });

        test('EvalPlanQual re-evaluates WHERE on refreshed row under READ COMMITTED (both SeqScan and IndexScan)', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            // Part A: SeqScan + Filter
            await runSql('BEGIN;', t1);
            await runSql("UPDATE epq_jobs SET status = 'claimed', owner = 'w1' WHERE id = 1 AND status = 'open';", t1);

            await runSql('BEGIN;', t2);
            const t2Update = runSql("UPDATE epq_jobs SET status = 'claimed', owner = 'w2' WHERE id = 1 AND status = 'open';", t2);
            await tick(25);

            await runSql('COMMIT;', t1);
            const t2Res = await t2Update;
            expect(t2Res.rowCount).toBe(0);
            await runSql('COMMIT;', t2);

            expect((await runSql('SELECT status, owner FROM epq_jobs WHERE id = 1;', { transaction: null })).rows)
                .toEqual([['claimed', 'w1']]);

            // Part B: IndexScan on status column (WHERE predicate absorbed into IndexScan)
            await runSql('CREATE INDEX idx_epq_status ON epq_jobs (status);', { transaction: null });

            await runSql('BEGIN;', t1);
            await runSql("UPDATE epq_jobs SET status = 'claimed', owner = 'w1' WHERE id = 2;", t1);

            await runSql('BEGIN;', t2);
            const t2IdxUpdate = runSql("UPDATE epq_jobs SET status = 'claimed', owner = 'w2' WHERE status = 'open';", t2);
            await tick(25);

            await runSql('COMMIT;', t1);
            const t2IdxRes = await t2IdxUpdate;
            expect(t2IdxRes.rowCount).toBe(0);
            await runSql('COMMIT;', t2);

            expect((await runSql('SELECT status, owner FROM epq_jobs WHERE id = 2;', { transaction: null })).rows)
                .toEqual([['claimed', 'w1']]);
        });

        test('EvalPlanQual re-evaluates parameterized $N WHERE predicates and FOR UPDATE NOWAIT honors bound params', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('UPDATE epq_jobs SET status = $1, owner = $2 WHERE id = $3;', t1, ['claimed', 'w1', 1]);

            // Bound params must survive the lock wait: re-checking WHERE after T1 commits
            // dereferences $2 again, so a missing ctx.params would throw instead of skipping.
            await runSql('BEGIN;', t2);
            const t2Update = runSql(
                'UPDATE epq_jobs SET status = $1, owner = $2 WHERE id = $3 AND status = $4;',
                t2,
                ['claimed', 'w2', 1, 'open']
            );
            await tick(25);

            await runSql('COMMIT;', t1);
            expect((await t2Update).rowCount).toBe(0);
            await runSql('COMMIT;', t2);

            await runSql('BEGIN;', t1);
            const locked = await runSql('SELECT id, status FROM epq_jobs WHERE id = $1 FOR UPDATE;', t1, [2]);
            expect(locked.rows).toEqual([[2, 'open']]);

            await runSql('BEGIN;', t2);
            let nowaitErr = null;
            try {
                await runSql('SELECT id FROM epq_jobs WHERE id = $1 FOR UPDATE NOWAIT;', t2, [2]);
            } catch (err) {
                nowaitErr = err;
            }
            expect(nowaitErr?.sqlState).toBe('55P03');
            // Sessions without trackFailedTransaction auto-abort on error, releasing T2 immediately
            expect(t2.transaction).toBeNull();
            await runSql('COMMIT;', t1);

            expect((await runSql('SELECT status, owner FROM epq_jobs WHERE id = $1;', { transaction: null }, [1])).rows)
                .toEqual([['claimed', 'w1']]);
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            expect(db.lockManager.getTotalLockedKeys()).toBe(0);
        });

        test('EvalPlanQual skips concurrently deleted rows under READ COMMITTED on UPDATE and DELETE', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('DELETE FROM epq_jobs WHERE id = 1;', t1);

            await runSql('BEGIN;', t2);
            const t2Update = runSql("UPDATE epq_jobs SET status = 'done' WHERE id = 1;", t2);
            await tick(20);

            await runSql('COMMIT;', t1);
            expect((await t2Update).rowCount).toBe(0);
            await runSql('COMMIT;', t2);

            // Concurrent DELETE vs DELETE -> second sees 0 rows
            await runSql('BEGIN;', t1);
            await runSql('DELETE FROM epq_jobs WHERE id = 2;', t1);

            await runSql('BEGIN;', t2);
            const t2Delete = runSql('DELETE FROM epq_jobs WHERE id = 2;', t2);
            await tick(20);

            await runSql('COMMIT;', t1);
            expect((await t2Delete).rowCount).toBe(0);
            await runSql('COMMIT;', t2);
        });

        test('First-Updater-Wins under REPEATABLE READ blocks then fails with SQLSTATE 40001 on UPDATE and FOR UPDATE', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('UPDATE counters SET val = 50 WHERE id = 2;', t1);

            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', t2);
            // Pin snapshot before T1 commits
            expect((await runSql('SELECT val FROM counters WHERE id = 2;', t2)).rows).toEqual([[100]]);

            const t2Update = runSql('UPDATE counters SET val = 60 WHERE id = 2;', t2);
            await tick(25);

            await runSql('COMMIT;', t1);
            await expect(t2Update).rejects.toMatchObject({
                sqlState: '40001',
                message: expect.stringMatching(/concurrent update/i)
            });

            // Also test SELECT ... FOR UPDATE under REPEATABLE READ after concurrent commit
            const t3 = { transaction: null };
            await runSql('BEGIN;', t3);
            await runSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;', t3);
            await runSql('SELECT val FROM counters WHERE id = 2;', t3);

            await runSql('UPDATE counters SET val = 75 WHERE id = 2;', { transaction: null });

            await expect(
                runSql('SELECT val FROM counters WHERE id = 2 FOR UPDATE;', t3)
            ).rejects.toMatchObject({ sqlState: '40001' });
        });

        test('Concurrent duplicate PK INSERT blocks until holder commits (23505) or rolls back (succeeds)', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            // Case 1: holder commits -> waiter gets 23505
            await runSql('BEGIN;', t1);
            await runSql('INSERT INTO counters VALUES (99, 1);', t1);

            const t2InsCommit = runSql('INSERT INTO counters VALUES (99, 2);', t2);
            await tick(20);

            await runSql('COMMIT;', t1);
            await expect(t2InsCommit).rejects.toMatchObject({ sqlState: '23505' });

            // Case 2: holder rolls back -> waiter succeeds cleanly
            await runSql('BEGIN;', t1);
            await runSql('INSERT INTO counters VALUES (100, 1);', t1);

            const t2InsRb = runSql('INSERT INTO counters VALUES (100, 2);', t2);
            await tick(20);

            await runSql('ROLLBACK;', t1);
            expect((await t2InsRb).rowCount).toBe(1);
            expect((await runSql('SELECT val FROM counters WHERE id = 100;', { transaction: null })).rows).toEqual([[2]]);
        });
    });

    describe('4. Serializable Snapshot Isolation (SSI / SIREAD) Write-Skew Detection (40001)', () => {
        beforeEach(async () => {
            const admin = { transaction: null };
            await runSql('DROP TABLE IF EXISTS ssi_accounts;', admin);
            await runSql('DROP TABLE IF EXISTS ssi_slots;', admin);
            await runSql('DROP TABLE IF EXISTS ssi_indexed;', admin);

            await runSql('CREATE TABLE ssi_accounts (id INTEGER PRIMARY KEY, bal INTEGER);', admin);
            await runSql('INSERT INTO ssi_accounts VALUES (1, 100), (2, 100);', admin);

            await runSql('CREATE TABLE ssi_slots (id INTEGER PRIMARY KEY, day TEXT);', admin);

            await runSql('CREATE TABLE ssi_indexed (id INTEGER PRIMARY KEY, code INTEGER, val INTEGER);', admin);
            await runSql('CREATE INDEX idx_ssi_code ON ssi_indexed (code);', admin);
            await runSql('INSERT INTO ssi_indexed VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300);', admin);
        });

        test('Classic 2-row invariant write-skew aborts second SERIALIZABLE transaction with SQLSTATE 40001', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            // Both check invariant SUM(bal) >= 100 (both observe 200)
            expect(Number((await runSql('SELECT SUM(bal) FROM ssi_accounts;', t1)).rows[0][0])).toBe(200);
            expect(Number((await runSql('SELECT SUM(bal) FROM ssi_accounts;', t2)).rows[0][0])).toBe(200);

            // T1 withdraws 100 from account 1; T2 withdraws 100 from account 2 (disjoint rows!)
            await runSql('UPDATE ssi_accounts SET bal = bal - 100 WHERE id = 1;', t1);
            await runSql('UPDATE ssi_accounts SET bal = bal - 100 WHERE id = 2;', t2);

            // T1 commits first -> succeeds
            await runSql('COMMIT;', t1);

            // T2 MUST abort with 40001 so the invariant SUM(bal) >= 100 is preserved!
            await expect(runSql('COMMIT;', t2)).rejects.toMatchObject({
                sqlState: '40001',
                message: expect.stringMatching(/could not serialize access/i)
            });

            const finalSum = await runSql('SELECT SUM(bal) FROM ssi_accounts;', { transaction: null });
            expect(Number(finalSum.rows[0][0])).toBe(100);

            // SSI state must be completely pruned once no SERIALIZABLE transactions remain active
            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            expect(db.ssiManager.getActiveCount()).toBe(0);
            expect(db.ssiManager.getCommittedCount()).toBe(0);
        });

        test('Phantom write-skew (0-row check + insert) aborts with SQLSTATE 40001 on both SeqScan and IndexScan', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            // Part A: SeqScan (no index on day)
            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            expect((await runSql("SELECT COUNT(*) FROM ssi_slots WHERE day = 'Mon';", t1)).rows).toEqual([[0]]);
            expect((await runSql("SELECT COUNT(*) FROM ssi_slots WHERE day = 'Mon';", t2)).rows).toEqual([[0]]);

            await runSql("INSERT INTO ssi_slots VALUES (1, 'Mon');", t1);
            await runSql("INSERT INTO ssi_slots VALUES (2, 'Mon');", t2);

            await runSql('COMMIT;', t1);
            await expect(runSql('COMMIT;', t2)).rejects.toMatchObject({ sqlState: '40001' });

            expect((await runSql("SELECT COUNT(*) FROM ssi_slots WHERE day = 'Mon';", { transaction: null })).rows)
                .toEqual([[1]]);

            // Part B: IndexScan on day — same day conflicts (40001), disjoint days ('Tue' vs 'Wed') BOTH commit!
            await runSql('CREATE INDEX idx_ssi_slots_day ON ssi_slots (day);', { transaction: null });

            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            expect((await runSql("SELECT COUNT(*) FROM ssi_slots WHERE day = 'Fri';", t1)).rows).toEqual([[0]]);
            expect((await runSql("SELECT COUNT(*) FROM ssi_slots WHERE day = 'Fri';", t2)).rows).toEqual([[0]]);

            await runSql("INSERT INTO ssi_slots VALUES (10, 'Fri');", t1);
            await runSql("INSERT INTO ssi_slots VALUES (11, 'Fri');", t2);

            await runSql('COMMIT;', t1);
            await expect(runSql('COMMIT;', t2)).rejects.toMatchObject({ sqlState: '40001' });

            // Disjoint indexed days -> zero rw-conflict -> BOTH commit!
            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            expect((await runSql("SELECT COUNT(*) FROM ssi_slots WHERE day = 'Tue';", t1)).rows).toEqual([[0]]);
            expect((await runSql("SELECT COUNT(*) FROM ssi_slots WHERE day = 'Wed';", t2)).rows).toEqual([[0]]);

            await runSql("INSERT INTO ssi_slots VALUES (20, 'Tue');", t1);
            await runSql("INSERT INTO ssi_slots VALUES (21, 'Wed');", t2);

            await runSql('COMMIT;', t1);
            await runSql('COMMIT;', t2);

            expect((await runSql('SELECT id, day FROM ssi_slots WHERE id >= 20 ORDER BY id;', { transaction: null })).rows)
                .toEqual([[20, 'Tue'], [21, 'Wed']]);
        });

        test('Disjoint indexed SERIALIZABLE transactions BOTH commit cleanly with zero false positives', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            // Confirm IndexScan is chosen for equality predicates on `code`
            const explain = await runSql('EXPLAIN SELECT val FROM ssi_indexed WHERE code = 10;', t1);
            expect(explain.rows.map(r => r[0]).join('\n')).toMatch(/IndexScan \[ssi_indexed USE INDEX idx_ssi_code/);

            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            expect((await runSql('SELECT val FROM ssi_indexed WHERE code = 10;', t1)).rows).toEqual([[100]]);
            expect((await runSql('SELECT val FROM ssi_indexed WHERE code = 20;', t2)).rows).toEqual([[200]]);

            await runSql('UPDATE ssi_indexed SET val = 111 WHERE code = 10;', t1);
            await runSql('UPDATE ssi_indexed SET val = 222 WHERE code = 20;', t2);

            await runSql('COMMIT;', t1);
            await runSql('COMMIT;', t2);

            expect((await runSql('SELECT id, val FROM ssi_indexed ORDER BY id;', { transaction: null })).rows)
                .toEqual([[1, 111], [2, 222], [3, 300]]);
        });

        test('Read-only SERIALIZABLE query concurrent with updater commits cleanly (SIBench pattern)', async () => {
            const reader = { transaction: null };
            const updater = { transaction: null };

            await runSql('BEGIN;', reader);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', reader);
            expect((await runSql('SELECT MIN(val) FROM ssi_indexed;', reader)).rows).toEqual([[100]]);

            await runSql('BEGIN;', updater);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', updater);
            await runSql('UPDATE ssi_indexed SET val = val + 50 WHERE code = 10;', updater);
            await runSql('COMMIT;', updater);

            // Reader still sees its snapshot and commits cleanly with zero false-positive abort
            expect((await runSql('SELECT MIN(val) FROM ssi_indexed;', reader)).rows).toEqual([[100]]);
            await runSql('COMMIT;', reader);

            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            expect(db.ssiManager.getActiveCount()).toBe(0);
            expect(db.ssiManager.getCommittedCount()).toBe(0);
        });

        test('3-transaction write-skew cycle and Read-Only Transaction Anomaly are detected with SQLSTATE 40001', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };
            const t3 = { transaction: null };

            // 3-tx cycle: T1 reads code=10 writes code=30; T2 reads code=20 writes code=10; T3 reads code=30 writes code=20
            // Commit in order T2, then T3 (tests pivot already committed criterion)
            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);
            await runSql('BEGIN;', t3);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t3);

            await runSql('SELECT val FROM ssi_indexed WHERE code = 10;', t1);
            await runSql('SELECT val FROM ssi_indexed WHERE code = 20;', t2);
            await runSql('SELECT val FROM ssi_indexed WHERE code = 30;', t3);

            await runSql('UPDATE ssi_indexed SET val = 999 WHERE code = 30;', t1);
            await runSql('UPDATE ssi_indexed SET val = 888 WHERE code = 10;', t2);
            await runSql('UPDATE ssi_indexed SET val = 777 WHERE code = 20;', t3);

            await runSql('COMMIT;', t2); // T1 --rw--> T2
            await expect(runSql('COMMIT;', t3)).rejects.toMatchObject({ sqlState: '40001' }); // T2 --rw--> T3 with T2 committed pivot
            await runSql('COMMIT;', t1);

            // Fekete Read-Only Transaction Anomaly:
            // T1 reads code=10, updates code=20; T2 updates code=10 and commits;
            // T_ro starts AFTER T2 (sees T2's write to code=10) and reads code=20 (pre-T1).
            // When T1 tries to commit: T_ro --rw--> T1 --rw--> T2 (T2 committed) -> T1 aborts with 40001!
            const ro = { transaction: null };
            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('SELECT val FROM ssi_indexed WHERE code = 10;', t1);
            await runSql('UPDATE ssi_indexed SET val = 500 WHERE code = 20;', t1);

            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);
            await runSql('UPDATE ssi_indexed SET val = 400 WHERE code = 10;', t2);
            await runSql('COMMIT;', t2);

            await runSql('BEGIN;', ro);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', ro);
            expect((await runSql('SELECT val FROM ssi_indexed WHERE code = 10;', ro)).rows).toEqual([[400]]);
            expect((await runSql('SELECT val FROM ssi_indexed WHERE code = 20;', ro)).rows).toEqual([[200]]);

            await expect(runSql('COMMIT;', t1)).rejects.toMatchObject({ sqlState: '40001' });
            await runSql('COMMIT;', ro);

            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            expect(db.ssiManager.getActiveCount()).toBe(0);
            expect(db.ssiManager.getCommittedCount()).toBe(0);
            expect(db.lockManager.getTotalLockedKeys()).toBe(0);
        });

        test('Long-running SERIALIZABLE transaction on unrelated table does not cause false-positive aborts for subsequent sequential transactions', async () => {
            const longTx = { transaction: null };
            const r1 = { transaction: null };
            const w1 = { transaction: null };
            const seqTx = { transaction: null };

            // Long-running SERIALIZABLE tx pins minActiveReadTs on ssi_accounts
            await runSql('BEGIN;', longTx);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', longTx);
            await runSql('SELECT bal FROM ssi_accounts;', longTx);

            // Earlier reader/updater pair on ssi_indexed commits cleanly (retained while longTx is active)
            await runSql('BEGIN;', r1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', r1);
            await runSql('SELECT MIN(val) FROM ssi_indexed;', r1);

            await runSql('BEGIN;', w1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', w1);
            await runSql('UPDATE ssi_indexed SET val = 150 WHERE code = 10;', w1);
            await runSql('COMMIT;', w1);
            await runSql('COMMIT;', r1);

            // A brand-new SERIALIZABLE tx starting AFTER both r1 and w1 committed MUST NOT falsely abort
            await runSql('BEGIN;', seqTx);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', seqTx);
            await runSql('UPDATE ssi_indexed SET val = 175 WHERE code = 10;', seqTx);
            await runSql('COMMIT;', seqTx);

            await runSql('COMMIT;', longTx);

            expect((await runSql('SELECT val FROM ssi_indexed WHERE code = 10;', { transaction: null })).rows)
                .toEqual([[175]]);

            const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
            expect(db.ssiManager.getActiveCount()).toBe(0);
            expect(db.ssiManager.getCommittedCount()).toBe(0);
        });
    });
});
