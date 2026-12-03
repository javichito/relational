import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../parser/index.js';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { ReplicaApplier } from '../storage/replication/ReplicaApplier.js';
import { ZERO_LSN } from '../storage/replication/lsn.js';

let executeSql = null;
let runWithDatabaseManager = null;
let shutdownEngine = null;

/**
 * Execute a SQL statement against an isolated DatabaseManager instance.
 * @param {DatabaseManager} dbMgr
 * @param {string} sql
 * @param {Object} [session]
 * @returns {Promise<Object>}
 */
async function runSqlOn(dbMgr, sql, session = {
    transaction: null,
    searchPath: ['public'],
    currentDatabase: 'relational',
    user: 'postgres',
    authenticatedUser: 'postgres',
    trackFailedTransaction: true
}) {
    const ast = parseSql(sql);
    const res = await runWithDatabaseManager(dbMgr, () => executeSql(ast, session));
    return typeof res === 'string' ? JSON.parse(res.slice(0, -1)) : res;
}

describe('ALTER TABLE Persistence, Replication, MVCC, and RBAC (#129)', () => {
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
        engineTempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-alter-engine-'));
        process.env.DATA_DIR = engineTempDir;
        const execMod = await import('../execution-engine/index.js');
        executeSql = execMod.default;
        runWithDatabaseManager = execMod.runWithDatabaseManager;
        shutdownEngine = execMod.shutdown;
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

    test('persists every ALTER TABLE action across restart and manifest compaction', async () => {
        const dataDir = await makeTmpDir('rel-alter-persist-');

        let mgr = new DatabaseManager(dataDir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
        await mgr.open();
        try {
            await runSqlOn(mgr, 'CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT UNIQUE)');
            await runSqlOn(mgr, "INSERT INTO parents VALUES (1, 'P1'), (2, 'P2')");

            await runSqlOn(mgr, 'CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, qty TEXT, legacy INTEGER)');
            await runSqlOn(mgr, 'CREATE INDEX idx_items_qty ON items (qty)');
            await runSqlOn(mgr, "INSERT INTO items VALUES (1, 'alpha', '10', 100), (2, 'beta', '20', 200)");

            // ADD COLUMN (default + not null + serial + check)
            await runSqlOn(mgr, "ALTER TABLE items ADD COLUMN status TEXT NOT NULL DEFAULT 'active'");
            await runSqlOn(mgr, 'ALTER TABLE items ADD COLUMN seq_id SERIAL');
            await runSqlOn(mgr, 'ALTER TABLE items ADD COLUMN parent_id INTEGER DEFAULT 1 REFERENCES parents(id)');

            // ALTER COLUMN TYPE on indexed column + PK column
            await runSqlOn(mgr, 'ALTER TABLE items ALTER COLUMN qty SET DATA TYPE INTEGER');
            await runSqlOn(mgr, 'ALTER TABLE items ALTER COLUMN id TYPE BIGINT');

            // SET/DROP DEFAULT & SET/DROP NOT NULL
            await runSqlOn(mgr, "ALTER TABLE items ALTER COLUMN label SET DEFAULT 'unnamed'");
            await runSqlOn(mgr, 'ALTER TABLE items ALTER COLUMN label SET NOT NULL');
            await runSqlOn(mgr, 'ALTER TABLE items ALTER COLUMN status DROP NOT NULL');

            // ADD CONSTRAINT CHECK & UNIQUE, DROP CONSTRAINT
            await runSqlOn(mgr, 'ALTER TABLE items ADD CONSTRAINT chk_qty_pos CHECK (qty > 0)');
            await runSqlOn(mgr, 'ALTER TABLE items ADD CONSTRAINT uq_label UNIQUE (label)');
            await runSqlOn(mgr, 'ALTER TABLE items ADD CONSTRAINT chk_temp CHECK (qty < 10000)');
            await runSqlOn(mgr, 'ALTER TABLE items DROP CONSTRAINT chk_temp');

            // DROP COLUMN
            await runSqlOn(mgr, 'ALTER TABLE items DROP COLUMN legacy');

            // RENAME COLUMN & RENAME TABLE
            await runSqlOn(mgr, 'ALTER TABLE items RENAME COLUMN label TO title');
            await runSqlOn(mgr, 'ALTER TABLE items RENAME TO catalog_items');

            // Multi-action + transactional ALTER TABLE
            const txSession = {
                transaction: null,
                searchPath: ['public'],
                currentDatabase: 'relational',
                user: 'postgres',
                authenticatedUser: 'postgres',
                trackFailedTransaction: true
            };
            await runSqlOn(mgr, 'BEGIN', txSession);
            await runSqlOn(
                mgr,
                'ALTER TABLE catalog_items ADD COLUMN rating INTEGER DEFAULT 5, ALTER COLUMN rating SET NOT NULL',
                txSession
            );
            await runSqlOn(mgr, "INSERT INTO catalog_items (id, title, qty) VALUES (3, 'gamma', 30)", txSession);
            await runSqlOn(mgr, 'COMMIT', txSession);
        } finally {
            await mgr.closeAll();
        }

        // Restart #1: verify raw MANIFEST replay restores all schema edits, indexes, constraints, and rows
        mgr = new DatabaseManager(dataDir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
        await mgr.open();
        try {
            await expect(runSqlOn(mgr, 'SELECT * FROM items')).rejects.toThrow(/doesn't exist/i);

            const res = await runSqlOn(
                mgr,
                'SELECT id, title, qty, status, seq_id, parent_id, rating FROM catalog_items ORDER BY id'
            );
            expect(res.rows).toEqual([
                ['1', 'alpha', 10, 'active', 1, 1, 5],
                ['2', 'beta', 20, 'active', 2, 1, 5],
                ['3', 'gamma', 30, 'active', 3, 1, 5]
            ]);

            // Indexed lookup on altered-type column works after restart
            const idxRes = await runSqlOn(mgr, 'SELECT id, title FROM catalog_items WHERE qty = 20');
            expect(idxRes.rows).toEqual([['2', 'beta']]);

            // Default + serial continuation survived restart (verify next value is 4 before failed inserts consume sequence values)
            await runSqlOn(mgr, 'INSERT INTO catalog_items (id, qty) VALUES (4, 40)');
            const defRow = await runSqlOn(mgr, 'SELECT title, seq_id, status FROM catalog_items WHERE id = 4');
            expect(defRow.rows).toEqual([['unnamed', 4, 'active']]);

            // Constraints & defaults survived restart
            await expect(
                runSqlOn(mgr, "INSERT INTO catalog_items (id, title, qty) VALUES (5, 'alpha', 50)")
            ).rejects.toThrow(/unique/i);
            await expect(
                runSqlOn(mgr, "INSERT INTO catalog_items (id, title, qty) VALUES (5, 'delta', -1)")
            ).rejects.toThrow(/check constraint/i);
            await expect(
                runSqlOn(mgr, "INSERT INTO catalog_items (id, title, qty, parent_id) VALUES (5, 'delta', 50, 999)")
            ).rejects.toThrow(/foreign key/i);

            // Trigger MANIFEST compaction and reopen again
            await mgr.getDatabase('relational').catalog.compactManifest();
        } finally {
            await mgr.closeAll();
        }

        // Restart #2: verify compacted MANIFEST preserves all altered metadata cleanly
        mgr = new DatabaseManager(dataDir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
        await mgr.open();
        try {
            const afterCompact = await runSqlOn(mgr, 'SELECT COUNT(*) FROM catalog_items');
            expect(afterCompact.rows).toEqual([[4]]);
            const chkRes = await runSqlOn(mgr, 'SELECT title, qty FROM catalog_items WHERE id = 4');
            expect(chkRes.rows).toEqual([['unnamed', 40]]);
        } finally {
            await mgr.closeAll();
        }
    });

    test('replicates all ALTER TABLE actions to a standby via ReplicaApplier and rejects ALTER on standby (25006)', async () => {
        const primaryDir = await makeTmpDir('rel-alter-primary-');
        const standbyDir = await makeTmpDir('rel-alter-standby-');

        const primaryMgr = new DatabaseManager(primaryDir, {
            walCheckpointBytes: 0,
            walCheckpointIntervalMs: 0,
            replication: { role: 'primary' }
        });
        const standbyMgr = new DatabaseManager(standbyDir, {
            walCheckpointBytes: 0,
            walCheckpointIntervalMs: 0,
            replication: { role: 'standby' }
        });
        await primaryMgr.open();
        await standbyMgr.open();

        try {
            const applier = new ReplicaApplier({
                databaseManager: standbyMgr,
                replicationLog: standbyMgr.replicationManager.replicationLog
            });

            await runSqlOn(primaryMgr, 'CREATE TABLE orders (id INTEGER PRIMARY KEY, code TEXT, amount TEXT, drop_me INTEGER)');
            await runSqlOn(primaryMgr, 'CREATE INDEX idx_orders_amount ON orders (amount)');
            await runSqlOn(primaryMgr, "INSERT INTO orders VALUES (1, 'A', '50', 9), (2, 'B', '75', 8)");
            await runSqlOn(primaryMgr, "ALTER TABLE orders ADD COLUMN note TEXT NOT NULL DEFAULT 'ok'");
            await runSqlOn(primaryMgr, 'ALTER TABLE orders ALTER COLUMN amount TYPE INTEGER');
            await runSqlOn(primaryMgr, 'ALTER TABLE orders ADD CONSTRAINT chk_amt CHECK (amount > 0)');
            await runSqlOn(primaryMgr, 'ALTER TABLE orders ADD CONSTRAINT uq_code UNIQUE (code)');
            await runSqlOn(primaryMgr, 'ALTER TABLE orders DROP COLUMN drop_me');
            await runSqlOn(primaryMgr, 'ALTER TABLE orders RENAME COLUMN code TO order_code');
            await runSqlOn(primaryMgr, 'ALTER TABLE orders RENAME TO sales_orders');
            await runSqlOn(primaryMgr, "INSERT INTO sales_orders VALUES (3, 'C', 100, 'third')");

            await primaryMgr.replicationManager.replicationLog.flushPending();
            const frames = [];
            for await (const frame of primaryMgr.replicationManager.replicationLog.readFrom(ZERO_LSN)) {
                frames.push(frame);
                await applier.applyRawFrame(frame.rawFrame);
            }
            expect(frames.length).toBeGreaterThan(0);

            // Re-applying frames must be idempotent
            for (const frame of frames) {
                const res = await applier.applyRawFrame(frame.rawFrame);
                expect(res.skipped).toBe(true);
            }

            // Standby sees exact post-ALTER table, rows, and working secondary index
            await expect(runSqlOn(standbyMgr, 'SELECT * FROM orders')).rejects.toThrow(/doesn't exist/i);
            const sbRows = await runSqlOn(
                standbyMgr,
                'SELECT id, order_code, amount, note FROM sales_orders ORDER BY id'
            );
            expect(sbRows.rows).toEqual([
                [1, 'A', 50, 'ok'],
                [2, 'B', 75, 'ok'],
                [3, 'C', 100, 'third']
            ]);

            const sbIdxRows = await runSqlOn(standbyMgr, 'SELECT id, order_code FROM sales_orders WHERE amount = 75');
            expect(sbIdxRows.rows).toEqual([[2, 'B']]);

            // Standby rejects ALTER TABLE with SQLSTATE 25006
            await expect(
                runSqlOn(standbyMgr, 'ALTER TABLE sales_orders ADD COLUMN extra INTEGER')
            ).rejects.toMatchObject({ sqlState: '25006' });
        } finally {
            await standbyMgr.closeAll();
            await primaryMgr.closeAll();
        }
    });

    test('enforces table ownership (42501) on all ALTER TABLE actions and preserves MVCC snapshots', async () => {
        const dataDir = await makeTmpDir('rel-alter-rbac-');
        const mgr = new DatabaseManager(dataDir, { walCheckpointBytes: 0, walCheckpointIntervalMs: 0 });
        await mgr.open();

        try {
            await runSqlOn(mgr, "CREATE ROLE alice LOGIN PASSWORD 'pw'");
            await runSqlOn(mgr, "CREATE ROLE bob LOGIN PASSWORD 'pw'");
            await runSqlOn(mgr, 'GRANT CREATE ON SCHEMA public TO alice');

            const aliceSession = {
                transaction: null,
                searchPath: ['public'],
                currentDatabase: 'relational',
                user: 'alice',
                authenticatedUser: 'alice',
                trackFailedTransaction: true
            };
            const bobSession = {
                transaction: null,
                searchPath: ['public'],
                currentDatabase: 'relational',
                user: 'bob',
                authenticatedUser: 'bob',
                trackFailedTransaction: true
            };

            await runSqlOn(mgr, 'CREATE TABLE owned_t (id INTEGER PRIMARY KEY, v INTEGER)', aliceSession);
            await runSqlOn(mgr, 'INSERT INTO owned_t VALUES (1, 10)', aliceSession);

            // Non-owner bob is rejected with 42501 for every ALTER TABLE action
            const forbidden = [
                'ALTER TABLE owned_t ADD COLUMN x INTEGER',
                'ALTER TABLE owned_t DROP COLUMN v',
                'ALTER TABLE owned_t ALTER COLUMN v TYPE BIGINT',
                'ALTER TABLE owned_t ALTER COLUMN v SET DEFAULT 1',
                'ALTER TABLE owned_t ALTER COLUMN v SET NOT NULL',
                'ALTER TABLE owned_t RENAME COLUMN v TO w',
                'ALTER TABLE owned_t RENAME TO stolen_t',
                'ALTER TABLE owned_t ADD CONSTRAINT chk_v CHECK (v > 0)',
                'ALTER TABLE owned_t DROP CONSTRAINT owned_t_pkey'
            ];
            for (const stmt of forbidden) {
                await expect(runSqlOn(mgr, stmt, bobSession)).rejects.toMatchObject({ sqlState: '42501' });
            }

            // Capture MVCC snapshot timestamp BEFORE ALTER TABLE
            const db = mgr.getDatabase('relational');
            const preAlterTs = db.txManager.lastCommittedTs;

            // Owner alice succeeds
            await runSqlOn(mgr, 'ALTER TABLE owned_t ADD COLUMN tag TEXT DEFAULT \'v1\'', aliceSession);
            const postRows = await runSqlOn(mgr, 'SELECT id, v, tag FROM owned_t', aliceSession);
            expect(postRows.rows).toEqual([[1, 10, 'v1']]);

            // Old MVCC snapshot at preAlterTs still sees the exact pre-ALTER 2-column row
            const oldEntries = [];
            for await (const entry of db.lsm.scanVersioned('row:public.owned_t:', 'row:public.owned_t:~', preAlterTs)) {
                oldEntries.push(entry.value);
            }
            expect(oldEntries).toEqual([[1, 10]]);
        } finally {
            await mgr.closeAll();
        }
    });
});
