import assert from 'node:assert/strict';
import { DatabaseManager, DEFAULT_DATABASE } from '../../../execution-engine/DatabaseManager.js';
import { createBackup, restoreBackup, verifyBackup } from '../../../storage/lsm/BackupManager.js';
import { fsyncDirectory } from '../../../storage/lsm/VersionSet.js';
import { SimEnv, parseSeed } from '../../../utils/env/index.js';
import { createSession, driveUntil, execSql, getExecutionEngine } from '../helpers.js';

const NUM_ACCOUNTS = 12;
const INITIAL_BALANCE = 1000;
const EXPECTED_TOTAL_BALANCE = NUM_ACCOUNTS * INITIAL_BALANCE;
const TAGS = ['t0', 't1', 't2', 't3'];

/**
 * Select deterministic buggified DatabaseManager, LSM, archive, and SimFS config.
 * @param {SimEnv} env
 * @returns {Object}
 */
function buildBuggifyConfig(env) {
    const rng = env.rng;
    return {
        walCheckpointBytes: rng.pick([1024, 2048, 4096]),
        walGroupCommit: {
            delayMs: rng.nextInt(0, 2),
            maxBatchSize: rng.nextInt(2, 8)
        },
        lsmOptions: {
            compactionMode: 'in_process',
            sstableCompression: { enabled: false },
            memtableSize: rng.pick([1024, 2048, 4096]),
            blockSize: rng.pick([1024, 2048]),
            l0CompactionTrigger: rng.nextInt(2, 4),
            enableValueSeparation: rng.chance(0.5),
            minBlobSize: 128
        },
        faultConfig: {
            ioDelayMs: { min: 0, max: rng.nextInt(1, 3) },
            shortWriteProb: rng.buggify(0.4) ? 0.15 : 0,
            tornWriteOnCrashProb: 0,
            shuffleReaddir: rng.buggify(0.5)
        }
    };
}

/**
 * Snapshot visible rows of `accounts` sorted by `id` for exact milestone verification.
 * @param {SimEnv} env
 * @param {Object} engine
 * @param {DatabaseManager} dbManager
 * @returns {Promise<Array<Array<*>>>}
 */
async function snapshotAccounts(env, engine, dbManager) {
    const session = createSession();
    const res = await execSql(env, engine, dbManager, session, 'SELECT id, balance, tag FROM accounts ORDER BY id');
    return res.rows;
}

/**
 * Run Tier-3 Deterministic Simulation Testing for hot physical backup,
 * WAL archive rotation, DDL archive replay, and Point-in-Time Recovery (`targetTxId`).
 * @param {bigint|number|string} seed - Deterministic simulation seed
 * @param {Object} [options={}]
 * @param {number} [options.steps=30] - Number of post-backup SQL/DDL/checkpoint mutations
 * @returns {Promise<Object>} Deterministic simulation summary and state hash
 */
export async function runPitrScenario(seed, options = {}) {
    const normalizedSeed = parseSeed(seed);
    const steps = Number(options.steps ?? 30);
    const env = new SimEnv(normalizedSeed);
    const cfg = buildBuggifyConfig(env);
    env.setFaultConfig(cfg.faultConfig);

    const engine = await getExecutionEngine();
    const liveDir = '/sim_pitr_live';
    const archiveDir = '/sim_pitr_archive';
    const backupDir = '/sim_pitr_backup';
    const restoredDir = '/sim_pitr_restored';

    let liveMgr = null;
    let restoredMgr = null;

    try {
        for (const dir of [liveDir, archiveDir, backupDir, restoredDir]) {
            await driveUntil(env, env.fs.mkdir(dir, { recursive: true }));
        }
        await driveUntil(env, fsyncDirectory('/', env));

        liveMgr = new DatabaseManager(liveDir, {
            env,
            walArchiveDir: archiveDir,
            walCheckpointBytes: cfg.walCheckpointBytes,
            walCheckpointIntervalMs: 0,
            walGroupCommit: cfg.walGroupCommit,
            lsmOptions: cfg.lsmOptions
        });
        await driveUntil(env, liveMgr.open());

        const session = createSession();
        await execSql(env, engine, liveMgr, session, 'CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, tag TEXT)');
        await execSql(env, engine, liveMgr, session, 'CREATE INDEX idx_accounts_tag ON accounts (tag)');

        const valuesSql = Array.from(
            { length: NUM_ACCOUNTS },
            (_, idx) => `(${idx}, ${INITIAL_BALANCE}, '${TAGS[idx % TAGS.length]}')`
        ).join(', ');
        await execSql(env, engine, liveMgr, session, `INSERT INTO accounts VALUES ${valuesSql}`);

        const backupResult = await driveUntil(env, createBackup(liveMgr, backupDir, { overwrite: true, env }));
        assert.ok(backupResult.fileCount > 0, 'createBackup produced zero files');
        const verifyResult = await driveUntil(env, verifyBackup(backupDir, { env }));
        assert.equal(verifyResult.valid, true, 'verifyBackup failed on simulated physical backup');

        const ctx = liveMgr.getDatabase(DEFAULT_DATABASE);
        const milestones = [];
        let lastRecordedTs = ctx.txManager.lastCommittedTs;
        let hasBalIndex = false;

        milestones.push({
            step: -1,
            txId: lastRecordedTs,
            rows: await snapshotAccounts(env, engine, liveMgr),
            hasBalIndex
        });

        for (let step = 0; step < steps; step++) {
            const roll = env.rng.nextFloat();

            if (roll < 0.25) {
                const id = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                const newTag = env.rng.pick(TAGS);
                await execSql(env, engine, liveMgr, session, `UPDATE accounts SET tag = '${newTag}' WHERE id = ${id}`);
            } else if (roll < 0.35) {
                if (hasBalIndex) {
                    await execSql(env, engine, liveMgr, session, 'DROP INDEX idx_accounts_bal');
                    hasBalIndex = false;
                } else {
                    await execSql(env, engine, liveMgr, session, 'CREATE INDEX idx_accounts_bal ON accounts (balance)');
                    hasBalIndex = true;
                }
                // Follow DDL with an explicit committed update so `txId` captures the post-DDL state cleanly.
                const touchId = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                const newTag = env.rng.pick(TAGS);
                await execSql(env, engine, liveMgr, session, `UPDATE accounts SET tag = '${newTag}' WHERE id = ${touchId}`);
            } else if (roll < 0.45) {
                await driveUntil(env, liveMgr.getDatabase(DEFAULT_DATABASE).unifiedWal.checkpointAll());
            } else {
                const a = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                const b = (a + env.rng.nextInt(1, NUM_ACCOUNTS - 1)) % NUM_ACCOUNTS;
                const amount = env.rng.nextInt(1, 50);
                await execSql(env, engine, liveMgr, session, 'BEGIN');
                await execSql(env, engine, liveMgr, session, `UPDATE accounts SET balance = balance - ${amount} WHERE id = ${a}`);
                await execSql(env, engine, liveMgr, session, `UPDATE accounts SET balance = balance + ${amount} WHERE id = ${b}`);
                await execSql(env, engine, liveMgr, session, 'COMMIT');
            }

            if (ctx.txManager.lastCommittedTs > lastRecordedTs) {
                lastRecordedTs = ctx.txManager.lastCommittedTs;
                const rows = await snapshotAccounts(env, engine, liveMgr);
                const total = rows.reduce((acc, row) => acc + Number(row[1]), 0);
                assert.equal(total, EXPECTED_TOTAL_BALANCE, `live balance conservation failed at step ${step}`);
                milestones.push({
                    step,
                    txId: lastRecordedTs,
                    rows,
                    hasBalIndex
                });
            }
        }

        // Flush final WAL + DDL state to archive before taking the live cluster offline.
        await driveUntil(env, liveMgr.getDatabase(DEFAULT_DATABASE).unifiedWal.checkpointAll());
        await driveUntil(env, liveMgr.closeAll());
        liveMgr = null;

        assert.ok(milestones.length >= 2, 'PITR scenario requires at least two transaction milestones');
        // Select a deterministic target strictly before the final milestone to test true point-in-time truncation.
        const maxChoiceIdx = Math.max(0, milestones.length - 2);
        const targetIdx = milestones.length > 2 ? env.rng.nextInt(1, maxChoiceIdx) : 0;
        const target = milestones[targetIdx];
        env.recordEvent('pitr.select_target', {
            targetTxId: target.txId,
            targetStep: target.step,
            milestoneCount: milestones.length
        });

        const restoreRes = await driveUntil(
            env,
            restoreBackup(backupDir, restoredDir, {
                env,
                walArchiveDir: archiveDir,
                targetTxId: target.txId,
                overwrite: true,
                verify: true
            })
        );
        assert.equal(restoreRes.pitrApplied, true, 'restoreBackup must apply PITR archive replay');

        restoredMgr = new DatabaseManager(restoredDir, {
            env,
            walCheckpointBytes: cfg.walCheckpointBytes,
            walCheckpointIntervalMs: 0,
            walGroupCommit: cfg.walGroupCommit,
            lsmOptions: cfg.lsmOptions
        });
        await driveUntil(env, restoredMgr.open());

        const restoredRows = await snapshotAccounts(env, engine, restoredMgr);
        assert.deepEqual(
            restoredRows,
            target.rows,
            `PITR restored state diverged from targetTxId=${target.txId} (step=${target.step})`
        );

        const restoredTotal = restoredRows.reduce((acc, row) => acc + Number(row[1]), 0);
        assert.equal(restoredTotal, EXPECTED_TOTAL_BALANCE, 'PITR restored balance conservation violated');

        // Verify secondary index consistency on restored database.
        const checkSession = createSession();
        const tagFilter = TAGS[0];
        const expectedTagRows = target.rows
            .filter((r) => r[2] === tagFilter)
            .map((r) => [r[0], r[1]]);
        const actualTagRes = await execSql(
            env,
            engine,
            restoredMgr,
            checkSession,
            `SELECT id, balance FROM accounts WHERE tag = '${tagFilter}' ORDER BY id`
        );
        assert.deepEqual(
            actualTagRes.rows,
            expectedTagRows,
            'PITR secondary index idx_accounts_tag diverged from primary table'
        );

        const restoredCtx = restoredMgr.getDatabase(DEFAULT_DATABASE);
        const hasRestoredBalIndex = Boolean(restoredCtx.indexManager.getIndex('idx_accounts_bal', 'public'));
        assert.equal(
            hasRestoredBalIndex,
            target.hasBalIndex,
            `PITR idx_accounts_bal presence mismatch (expected=${target.hasBalIndex}, actual=${hasRestoredBalIndex})`
        );
        if (target.hasBalIndex) {
            const expectedBalRows = target.rows
                .filter((r) => Number(r[1]) >= 1000)
                .map((r) => [r[0], r[1]]);
            const actualBalRes = await execSql(
                env,
                engine,
                restoredMgr,
                checkSession,
                'SELECT id, balance FROM accounts WHERE balance >= 1000 ORDER BY id'
            );
            assert.deepEqual(
                actualBalRes.rows,
                expectedBalRows,
                'PITR dynamic index idx_accounts_bal diverged from primary table'
            );
        }

        await driveUntil(env, restoredMgr.closeAll());
        restoredMgr = null;

        assert.equal(
            env.fs.openHandleCount(),
            0,
            `open SimFS handles leaked after PITR restore (${env.fs.openHandleCount()})`
        );

        return {
            ok: true,
            scenario: 'pitr',
            seed: `0x${normalizedSeed.toString(16)}`,
            steps,
            targetTxId: target.txId,
            milestoneCount: milestones.length,
            buggifyConfig: cfg,
            stateHash: env.stateHash(),
            clockNow: env.clock.now(),
            trace: env.getTrace()
        };
    } catch (err) {
        err.dstTrace = env.getTrace();
        err.buggifyConfig = cfg;
        throw err;
    } finally {
        if (restoredMgr) {
            await driveUntil(env, restoredMgr.closeAll()).catch(() => {});
        }
        if (liveMgr) {
            await driveUntil(env, liveMgr.closeAll()).catch(() => {});
        }
    }
}
