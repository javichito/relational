import fs from 'fs';
import os from 'os';
import path from 'path';
import parseSql from '../parser/index.js';
import { DEFAULT_DATABASE } from '../execution-engine/DatabaseManager.js';

function tick(ms = 15) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

describe('PR 7 (#193): O(1) Primary Key Point Lookup and Ordered PK Range Scan (PhysicalPkScan)', () => {
    let tempDir;
    let executeSql;
    let getDatabaseManager;
    let shutdown;

    async function runSql(sql, session = { transaction: null }, params = null) {
        const ast = parseSql(sql);
        const raw = await executeSql(ast, session, params);
        return JSON.parse(raw.replace(/\0$/, ''));
    }

    beforeAll(async () => {
        tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'relational-pk-scan-'));
        process.env.DATA_DIR = tempDir;

        const engine = await import('../execution-engine/index.js');
        executeSql = engine.default;
        getDatabaseManager = engine.getDatabaseManager;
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
    beforeEach(async () => {
        const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
        for (const txId of [...db.lockManager.txLocks.keys()]) {
            db.lockManager.releaseAll(txId);
        }
        db.ssiManager.activeSxacts.clear();
        db.ssiManager.committedSxacts.clear();
        for (const s of [...db.txManager.activeSnapshots]) {
            db.txManager.releaseSnapshot(s);
        }

        const admin = { transaction: null };
        await runSql('DROP TABLE IF EXISTS pk_bench;', admin);
        await runSql('DROP TABLE IF EXISTS pk_char_t;', admin);
        await runSql('CREATE TABLE pk_bench (id INTEGER PRIMARY KEY, name TEXT, bal INTEGER);', admin);
        await runSql(
            "INSERT INTO pk_bench VALUES (1, 'Alice', 100), (2, 'Bob', 200), (3, 'Carol', 300), (4, 'Dave', 400), (5, 'Erin', 500);",
            admin
        );
    });

    afterEach(async () => {
        const db = getDatabaseManager().getDatabase(DEFAULT_DATABASE);
        for (const txId of [...db.lockManager.txLocks.keys()]) {
            db.lockManager.releaseAll(txId);
        }
        db.ssiManager.activeSxacts.clear();
        db.ssiManager.committedSxacts.clear();
        for (const s of [...db.txManager.activeSnapshots]) {
            db.txManager.releaseSnapshot(s);
        }

        const admin = { transaction: null };
        await runSql('DROP TABLE IF EXISTS pk_bench;', admin);
        await runSql('DROP TABLE IF EXISTS pk_char_t;', admin);
    });

    describe('1. Parameterized $1..$N PkScan point lookup, range scan, and NULL handling', () => {
        test('Uses PkScan for parameterized SELECT, UPDATE, DELETE, and EXPLAIN', async () => {
            const sess = { transaction: null };

            const explainEq = await runSql('EXPLAIN SELECT name, bal FROM pk_bench WHERE id = $1;', sess, [2]);
            expect(explainEq.rows.map(r => r[0]).join('\n')).toContain('PkScan [pk_bench (id)]');

            const explainEqNoParams = await runSql('EXPLAIN SELECT name, bal FROM pk_bench WHERE id = $1;', sess, null);
            expect(explainEqNoParams.rows.map(r => r[0]).join('\n')).toContain('PkScan [pk_bench (id)]');

            const selEq = await runSql('SELECT name, bal FROM pk_bench WHERE id = $1;', sess, ['2']);
            expect(selEq.rows).toEqual([['Bob', 200]]);

            const selFlipped = await runSql('SELECT name, bal FROM pk_bench WHERE $1 = id;', sess, [4]);
            expect(selFlipped.rows).toEqual([['Dave', 400]]);

            const explainRange = await runSql(
                'EXPLAIN SELECT id, name FROM pk_bench WHERE id >= $1 AND id < $2 ORDER BY id ASC;',
                sess,
                [2, 5]
            );
            const rangePlan = explainRange.rows.map(r => r[0]).join('\n');
            expect(rangePlan).toContain('PkScan [pk_bench (id)]');
            expect(rangePlan).not.toContain('Sort');

            const selRange = await runSql(
                'SELECT id, name FROM pk_bench WHERE id >= $1 AND id < $2 ORDER BY id ASC;',
                sess,
                ['2', '5']
            );
            expect(selRange.rows).toEqual([
                [2, 'Bob'],
                [3, 'Carol'],
                [4, 'Dave']
            ]);

            const explainUpd = await runSql('EXPLAIN UPDATE pk_bench SET bal = $2 WHERE id = $1;', sess, [3, 350]);
            expect(explainUpd.rows.map(r => r[0]).join('\n')).toContain('PkScan [pk_bench (id)]');

            const updRes = await runSql('UPDATE pk_bench SET bal = $2 WHERE id = $1 RETURNING id, bal;', sess, [3, 350]);
            expect(updRes.rows).toEqual([[3, 350]]);

            const explainDel = await runSql('EXPLAIN DELETE FROM pk_bench WHERE id = $1;', sess, [5]);
            expect(explainDel.rows.map(r => r[0]).join('\n')).toContain('PkScan [pk_bench (id)]');

            const delRes = await runSql('DELETE FROM pk_bench WHERE id = $1 RETURNING id;', sess, [5]);
            expect(delRes.rows).toEqual([[5]]);
        });

        test('Handles NULL parameter and out-of-range/empty bounds cleanly with 0 rows', async () => {
            const sess = { transaction: null };

            const nullEq = await runSql('SELECT id, name FROM pk_bench WHERE id = $1;', sess, [null]);
            expect(nullEq.rows).toEqual([]);

            const nullRangeStart = await runSql(
                'SELECT id, name FROM pk_bench WHERE id >= $1 AND id <= $2;',
                sess,
                [null, 4]
            );
            expect(nullRangeStart.rows).toEqual([]);

            const nullRangeEnd = await runSql(
                'SELECT id, name FROM pk_bench WHERE id >= $1 AND id <= $2;',
                sess,
                [1, null]
            );
            expect(nullRangeEnd.rows).toEqual([]);

            const invertedRange = await runSql(
                'SELECT id, name FROM pk_bench WHERE id >= $1 AND id <= $2;',
                sess,
                [4, 2]
            );
            expect(invertedRange.rows).toEqual([]);

            const exclusiveSameBound = await runSql(
                'SELECT id, name FROM pk_bench WHERE id > $1 AND id < $2;',
                sess,
                [2, 2]
            );
            expect(exclusiveSameBound.rows).toEqual([]);
        });

        test('CHAR(N) primary key pads lookup values to match storage keys', async () => {
            const sess = { transaction: null };
            await runSql('CREATE TABLE pk_char_t (code CHAR(4) PRIMARY KEY, val INTEGER);', sess);
            await runSql("INSERT INTO pk_char_t VALUES ('A', 10), ('AB', 20), ('ABCD', 40);", sess);

            const explain = await runSql("EXPLAIN SELECT val FROM pk_char_t WHERE code = 'AB';", sess);
            expect(explain.rows.map(r => r[0]).join('\n')).toContain('PkScan [pk_char_t (code)]');

            const literalRes = await runSql("SELECT val FROM pk_char_t WHERE code = 'AB';", sess);
            expect(literalRes.rows).toEqual([[20]]);

            const paramRes = await runSql('SELECT val FROM pk_char_t WHERE code = $1;', sess, ['A']);
            expect(paramRes.rows).toEqual([[10]]);
        });
    });

    describe('2. SERIALIZABLE Concurrency with Tuple-Level SIREAD Locks on Primary Key', () => {
        test('Disjoint PK point-lookup + UPDATE transactions in SERIALIZABLE BOTH commit with zero false-positive 40001 aborts', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            // pk_bench has NO secondary index — only id INTEGER PRIMARY KEY
            const explainSelect = await runSql('EXPLAIN SELECT bal FROM pk_bench WHERE id = $1;', t1, [1]);
            expect(explainSelect.rows.map(r => r[0]).join('\n')).toContain('PkScan [pk_bench (id)]');

            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            // T1 reads id = 1 via PkScan; T2 reads id = 2 via PkScan
            expect((await runSql('SELECT bal FROM pk_bench WHERE id = $1;', t1, [1])).rows).toEqual([[100]]);
            expect((await runSql('SELECT bal FROM pk_bench WHERE id = $1;', t2, [2])).rows).toEqual([[200]]);

            // T1 updates id = 1 via PkScan; T2 updates id = 2 via PkScan
            await runSql('UPDATE pk_bench SET bal = 150 WHERE id = $1;', t1, [1]);
            await runSql('UPDATE pk_bench SET bal = 250 WHERE id = $1;', t2, [2]);

            // Both commit cleanly because PhysicalPkScan takes tuple-level SIREAD locks (recordReadKey), not recordTableScan
            await runSql('COMMIT;', t1);
            await runSql('COMMIT;', t2);

            const verify = await runSql('SELECT id, bal FROM pk_bench WHERE id <= 3 ORDER BY id ASC;', { transaction: null });
            expect(verify.rows).toEqual([
                [1, 150],
                [2, 250],
                [3, 300]
            ]);
        });

        test('True write-skew cycle across two distinct PK point lookups is still caught with SQLSTATE 40001', async () => {
            const t1 = { transaction: null };
            const t2 = { transaction: null };

            await runSql('BEGIN;', t1);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t1);
            await runSql('BEGIN;', t2);
            await runSql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;', t2);

            // T1 reads id=1 and id=2, then updates id=1
            expect((await runSql('SELECT bal FROM pk_bench WHERE id = 1;', t1)).rows).toEqual([[100]]);
            expect((await runSql('SELECT bal FROM pk_bench WHERE id = 2;', t1)).rows).toEqual([[200]]);

            // T2 reads id=1 and id=2, then updates id=2
            expect((await runSql('SELECT bal FROM pk_bench WHERE id = 1;', t2)).rows).toEqual([[100]]);
            expect((await runSql('SELECT bal FROM pk_bench WHERE id = 2;', t2)).rows).toEqual([[200]]);

            await runSql('UPDATE pk_bench SET bal = 50 WHERE id = 1;', t1);
            await runSql('UPDATE pk_bench SET bal = 150 WHERE id = 2;', t2);

            await runSql('COMMIT;', t1);
            await expect(runSql('COMMIT;', t2)).rejects.toMatchObject({ sqlState: '40001' });
        });
    });

    describe('3. Row Locking (FOR UPDATE / NOWAIT / SKIP LOCKED) and EvalPlanQual over PhysicalPkScan', () => {
        test('SELECT ... WHERE id = $1 FOR UPDATE / NOWAIT / SKIP LOCKED and EvalPlanQual work over PhysicalPkScan', async () => {
            const s1 = { transaction: null };
            const s2 = { transaction: null };

            const explainLock = await runSql('EXPLAIN SELECT id, bal FROM pk_bench WHERE id = $1 FOR UPDATE;', s1, [1]);
            const lockPlan = explainLock.rows.map(r => r[0]).join('\n');
            expect(lockPlan).toContain('LockRows [FOR UPDATE]');
            expect(lockPlan).toContain('PkScan [pk_bench (id)]');

            await runSql('BEGIN;', s1);
            expect((await runSql('SELECT id, bal FROM pk_bench WHERE id = $1 FOR UPDATE;', s1, [1])).rows)
                .toEqual([[1, 100]]);

            // NOWAIT fails immediately with 55P03 on the locked PK row
            await runSql('BEGIN;', s2);
            await expect(
                runSql('SELECT id, bal FROM pk_bench WHERE id = $1 FOR UPDATE NOWAIT;', s2, [1])
            ).rejects.toMatchObject({ sqlState: '55P03' });

            // SKIP LOCKED skips the locked PK row
            await runSql('BEGIN;', s2);
            const skippedPoint = await runSql(
                'SELECT id, bal FROM pk_bench WHERE id = $1 FOR UPDATE SKIP LOCKED;',
                s2,
                [1]
            );
            expect(skippedPoint.rows).toEqual([]);

            // SKIP LOCKED over PK range scan + LIMIT 1 skips id=1 and returns id=2
            const skippedRange = await runSql(
                'SELECT id, bal FROM pk_bench WHERE id >= 1 ORDER BY id ASC LIMIT 1 FOR UPDATE SKIP LOCKED;',
                s2
            );
            expect(skippedRange.rows).toEqual([[2, 200]]);
            await runSql('ROLLBACK;', s2);

            // EvalPlanQual under READ COMMITTED:
            // 1) s2 runs UPDATE WHERE id = $1 AND bal = 100 while s1 holds the lock on id=1.
            //    s1 updates id=1 to bal = 150 and commits; s2 wakes, refreshes row, sees bal = 150 != 100, and updates 0 rows.
            // 2) s1 locks id=1 again; s2 runs UPDATE WHERE id = $1 (or SELECT FOR UPDATE); s1 updates bal to 175 and commits;
            //    s2 wakes, refreshes row via EvalPlanQual, and adds 25 -> 200.
            const s2SkippedUpdate = runSql(
                'UPDATE pk_bench SET bal = bal + 999 WHERE id = $1 AND bal = 100 RETURNING id, bal;',
                s2,
                [1]
            );
            await tick();

            await runSql('UPDATE pk_bench SET bal = 150 WHERE id = 1;', s1);
            await runSql('COMMIT;', s1);

            const skippedEpqRes = await s2SkippedUpdate;
            expect(skippedEpqRes.rows).toEqual([]);

            await runSql('BEGIN;', s1);
            await runSql('SELECT id, bal FROM pk_bench WHERE id = $1 FOR UPDATE;', s1, [1]);

            const s2AppliedUpdate = runSql(
                'UPDATE pk_bench SET bal = bal + 25 WHERE id = $1 AND bal >= 150 RETURNING id, bal;',
                s2,
                [1]
            );
            await tick();

            await runSql('UPDATE pk_bench SET bal = 175 WHERE id = 1;', s1);
            await runSql('COMMIT;', s1);

            const appliedEpqRes = await s2AppliedUpdate;
            expect(appliedEpqRes.rows).toEqual([[1, 200]]);
        });
    });
});
