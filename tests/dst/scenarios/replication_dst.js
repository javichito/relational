import assert from 'node:assert/strict';
import { DatabaseManager, DEFAULT_DATABASE } from '../../../execution-engine/DatabaseManager.js';
import { PgWireServer } from '../../../networking/pgwire/PgWireServer.js';
import { fsyncDirectory } from '../../../storage/lsm/VersionSet.js';
import { SimEnv, parseSeed } from '../../../utils/env/index.js';
import { createSession, driveUntil, execSql, getExecutionEngine } from '../helpers.js';

const NUM_ACCOUNTS = 12;
const INITIAL_BALANCE = 1000;
const EXPECTED_TOTAL_BALANCE = NUM_ACCOUNTS * INITIAL_BALANCE;
const TAGS = ['t0', 't1', 't2', 't3'];
const PRIMARY_HOST = '10.0.0.1';
const STANDBY_CLIENT_HOST = '127.0.0.1';

/**
 * Select deterministic buggified replication, LSM, FS, and SimNet config for a seed.
 * @param {SimEnv} env
 * @returns {Object}
 */
function buildBuggifyConfig(env) {
    const rng = env.rng;
    return {
        walCheckpointBytes: rng.pick([0, 4096, 8192]),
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
        },
        netFaultConfig: {
            latencyMs: { min: rng.nextInt(0, 2), max: rng.nextInt(3, 12) },
            maxChunkBytes: rng.pick([0, 32, 128, 512]),
            resetProb: 0
        }
    };
}

/**
 * Verify that `standbyMgr` matches `primaryMgr` row-for-row, respects balance conservation,
 * and serves matching secondary index queries.
 * @param {SimEnv} env
 * @param {Object} engine
 * @param {DatabaseManager} primaryMgr
 * @param {DatabaseManager} standbyMgr
 * @param {boolean} hasBalIndex
 * @param {string} contextLabel
 * @returns {Promise<void>}
 */
async function assertReplicationParity(env, engine, primaryMgr, standbyMgr, hasBalIndex, contextLabel) {
    const pSession = createSession();
    const sSession = createSession();

    const pRowsRes = await execSql(env, engine, primaryMgr, pSession, 'SELECT id, balance, tag FROM accounts ORDER BY id');
    const sRowsRes = await execSql(env, engine, standbyMgr, sSession, 'SELECT id, balance, tag FROM accounts ORDER BY id');
    assert.deepEqual(
        sRowsRes.rows,
        pRowsRes.rows,
        `[${contextLabel}] standby rows diverged from primary`
    );
    assert.equal(sRowsRes.rows.length, NUM_ACCOUNTS, `[${contextLabel}] account row count mismatch`);

    const totalBalance = sRowsRes.rows.reduce((acc, row) => acc + Number(row[1]), 0);
    assert.equal(totalBalance, EXPECTED_TOTAL_BALANCE, `[${contextLabel}] standby balance conservation violated`);

    const tagFilter = TAGS[0];
    const pTagRes = await execSql(env, engine, primaryMgr, pSession, `SELECT id, balance FROM accounts WHERE tag = '${tagFilter}' ORDER BY id`);
    const sTagRes = await execSql(env, engine, standbyMgr, sSession, `SELECT id, balance FROM accounts WHERE tag = '${tagFilter}' ORDER BY id`);
    assert.deepEqual(
        sTagRes.rows,
        pTagRes.rows,
        `[${contextLabel}] standby secondary index idx_accounts_tag parity mismatch`
    );

    if (hasBalIndex) {
        const pBalRes = await execSql(env, engine, primaryMgr, pSession, 'SELECT id, balance FROM accounts WHERE balance >= 1000 ORDER BY id');
        const sBalRes = await execSql(env, engine, standbyMgr, sSession, 'SELECT id, balance FROM accounts WHERE balance >= 1000 ORDER BY id');
        assert.deepEqual(
            sBalRes.rows,
            pBalRes.rows,
            `[${contextLabel}] standby dynamic index idx_accounts_bal parity mismatch`
        );
    }
}

/**
 * Run Tier-3 Deterministic Simulation Testing for physical streaming replication,
 * PgWire `BASE_BACKUP` bootstrap, network partitions, index DDL streaming, read-only guards,
 * and standby failover promotion.
 * @param {bigint|number|string} seed - Deterministic simulation seed
 * @param {Object} [options={}]
 * @param {number} [options.steps=30] - Number of workload/partition steps
 * @returns {Promise<Object>} Deterministic simulation summary and state hash
 */
export async function runReplicationScenario(seed, options = {}) {
    const normalizedSeed = parseSeed(seed);
    const steps = Number(options.steps ?? 30);
    const env = new SimEnv(normalizedSeed);
    const cfg = buildBuggifyConfig(env);
    env.setFaultConfig(cfg.faultConfig);
    env.net.setFaultConfig(cfg.netFaultConfig);

    const engine = await getExecutionEngine();
    const primaryDir = '/sim_primary';
    const standbyDir = '/sim_standby';

    let primaryMgr = null;
    let standbyMgr = null;
    let primaryServer = null;
    let partitions = 0;

    try {
        await driveUntil(env, env.fs.mkdir(primaryDir, { recursive: true }));
        await driveUntil(env, env.fs.mkdir(standbyDir, { recursive: true }));
        await driveUntil(env, fsyncDirectory('/', env));

        primaryMgr = new DatabaseManager(primaryDir, {
            env,
            walCheckpointBytes: cfg.walCheckpointBytes,
            walCheckpointIntervalMs: 0,
            walGroupCommit: cfg.walGroupCommit,
            lsmOptions: cfg.lsmOptions,
            replication: {
                role: 'primary',
                synchronousCommit: 'on',
                synchronousStandbyNames: [],
                syncTimeoutMs: 5000
            }
        });
        await driveUntil(env, primaryMgr.open());

        primaryServer = new PgWireServer(0, PRIMARY_HOST, 0, { method: 'trust' }, null, {
            databaseManager: primaryMgr,
            env
        });
        const { port: primaryPort } = await driveUntil(env, primaryServer.start());

        const pSession = createSession();
        await execSql(env, engine, primaryMgr, pSession, 'CREATE ROLE repl_user REPLICATION LOGIN');
        await execSql(env, engine, primaryMgr, pSession, 'CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, tag TEXT)');
        await execSql(env, engine, primaryMgr, pSession, 'CREATE INDEX idx_accounts_tag ON accounts (tag)');

        const valuesSql = Array.from(
            { length: NUM_ACCOUNTS },
            (_, idx) => `(${idx}, ${INITIAL_BALANCE}, '${TAGS[idx % TAGS.length]}')`
        ).join(', ');
        await execSql(env, engine, primaryMgr, pSession, `INSERT INTO accounts VALUES ${valuesSql}`);

        standbyMgr = new DatabaseManager(standbyDir, {
            env,
            walCheckpointBytes: cfg.walCheckpointBytes,
            walCheckpointIntervalMs: 0,
            walGroupCommit: cfg.walGroupCommit,
            lsmOptions: cfg.lsmOptions,
            replication: {
                role: 'standby',
                primaryConnInfo: {
                    host: PRIMARY_HOST,
                    port: primaryPort,
                    user: 'repl_user',
                    password: '',
                    applicationName: 'standby_1'
                }
            }
        });
        await driveUntil(env, standbyMgr.open());
        await driveUntil(
            env,
            standbyMgr.replicationManager.walReceiver.waitForReplay(
                primaryMgr.replicationManager.getCurrentLsn(),
                60000
            )
        );
        env.recordEvent('replication.bootstrap', {
            lsn: primaryMgr.replicationManager.getCurrentLsn().toString()
        });

        let hasBalIndex = false;

        // Verify standby rejects writes with PostgreSQL read-only SQLSTATE 25006.
        const roSession = createSession();
        await assert.rejects(
            () => execSql(env, engine, standbyMgr, roSession, "INSERT INTO accounts VALUES (999, 100, 't0')"),
            (err) => err?.sqlState === '25006'
        );

        await assertReplicationParity(env, engine, primaryMgr, standbyMgr, hasBalIndex, 'bootstrap');

        for (let step = 0; step < steps; step++) {
            const roll = env.rng.nextFloat();

            if (roll < 0.2 && step > 0) {
                // Inject a temporary TCP partition + connection reset while primary continues committing.
                partitions += 1;
                env.net.partition(STANDBY_CLIENT_HOST, PRIMARY_HOST);
                env.net.resetAllConnections(PRIMARY_HOST, primaryPort);
                env.recordEvent('replication.partition', { step });

                const a = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                const b = (a + env.rng.nextInt(1, NUM_ACCOUNTS - 1)) % NUM_ACCOUNTS;
                const amount = env.rng.nextInt(1, 50);
                await execSql(env, engine, primaryMgr, pSession, 'BEGIN');
                await execSql(env, engine, primaryMgr, pSession, `UPDATE accounts SET balance = balance - ${amount} WHERE id = ${a}`);
                await execSql(env, engine, primaryMgr, pSession, `UPDATE accounts SET balance = balance + ${amount} WHERE id = ${b}`);
                await execSql(env, engine, primaryMgr, pSession, 'COMMIT');

                const retagId = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                const newTag = env.rng.pick(TAGS);
                await execSql(env, engine, primaryMgr, pSession, `UPDATE accounts SET tag = '${newTag}' WHERE id = ${retagId}`);

                env.net.heal(STANDBY_CLIENT_HOST, PRIMARY_HOST);
                env.recordEvent('replication.heal', { step });
                await driveUntil(
                    env,
                    standbyMgr.replicationManager.walReceiver.waitForReplay(
                        primaryMgr.replicationManager.getCurrentLsn(),
                        60000
                    )
                );
                await assertReplicationParity(env, engine, primaryMgr, standbyMgr, hasBalIndex, `heal@${step}`);
                continue;
            }

            if (roll < 0.35) {
                const retagId = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                const newTag = env.rng.pick(TAGS);
                await execSql(env, engine, primaryMgr, pSession, `UPDATE accounts SET tag = '${newTag}' WHERE id = ${retagId}`);
            } else if (roll < 0.45) {
                if (hasBalIndex) {
                    await execSql(env, engine, primaryMgr, pSession, 'DROP INDEX idx_accounts_bal');
                    hasBalIndex = false;
                } else {
                    await execSql(env, engine, primaryMgr, pSession, 'CREATE INDEX idx_accounts_bal ON accounts (balance)');
                    hasBalIndex = true;
                }
                env.recordEvent('replication.index_ddl', { step, hasBalIndex });
            } else if (roll < 0.55) {
                await driveUntil(env, primaryMgr.getDatabase(DEFAULT_DATABASE).unifiedWal.checkpointAll());
            } else {
                const a = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                const b = (a + env.rng.nextInt(1, NUM_ACCOUNTS - 1)) % NUM_ACCOUNTS;
                const amount = env.rng.nextInt(1, 50);
                await execSql(env, engine, primaryMgr, pSession, 'BEGIN');
                await execSql(env, engine, primaryMgr, pSession, `UPDATE accounts SET balance = balance - ${amount} WHERE id = ${a}`);
                await execSql(env, engine, primaryMgr, pSession, `UPDATE accounts SET balance = balance + ${amount} WHERE id = ${b}`);
                await execSql(env, engine, primaryMgr, pSession, 'COMMIT');
            }

            if (step % 5 === 4) {
                await driveUntil(
                    env,
                    standbyMgr.replicationManager.walReceiver.waitForReplay(
                        primaryMgr.replicationManager.getCurrentLsn(),
                        60000
                    )
                );
                await assertReplicationParity(env, engine, primaryMgr, standbyMgr, hasBalIndex, `step@${step}`);
            }
        }

        await driveUntil(
            env,
            standbyMgr.replicationManager.walReceiver.waitForReplay(
                primaryMgr.replicationManager.getCurrentLsn(),
                60000
            )
        );
        await assertReplicationParity(env, engine, primaryMgr, standbyMgr, hasBalIndex, 'pre-promote');

        // Promote standby to independent primary and verify it accepts read-write transactions.
        const promoteInfo = await driveUntil(env, standbyMgr.replicationManager.promote());
        assert.equal(standbyMgr.replicationManager.isPrimary(), true, 'promoted standby must report primary role');
        env.recordEvent('replication.promote', { newTimeline: promoteInfo.newTimeline });

        // Disconnect original primary server so the promoted standby acts autonomously.
        await driveUntil(env, primaryServer.drainAndClose(500));
        primaryServer = null;

        const promotedSession = createSession();
        await execSql(env, engine, standbyMgr, promotedSession, 'BEGIN');
        await execSql(env, engine, standbyMgr, promotedSession, 'UPDATE accounts SET balance = balance - 25 WHERE id = 0');
        await execSql(env, engine, standbyMgr, promotedSession, 'UPDATE accounts SET balance = balance + 25 WHERE id = 1');
        await execSql(env, engine, standbyMgr, promotedSession, 'COMMIT');

        const postPromoteRows = await execSql(
            env,
            engine,
            standbyMgr,
            promotedSession,
            'SELECT id, balance FROM accounts ORDER BY id'
        );
        const postPromoteTotal = postPromoteRows.rows.reduce((acc, row) => acc + Number(row[1]), 0);
        assert.equal(postPromoteTotal, EXPECTED_TOTAL_BALANCE, 'post-promotion balance conservation violated');

        const primaryCtx = primaryMgr.getDatabase(DEFAULT_DATABASE);
        const standbyCtx = standbyMgr.getDatabase(DEFAULT_DATABASE);
        assert.ok(primaryCtx && standbyCtx, 'default database context must remain open before shutdown');

        await driveUntil(env, standbyMgr.closeAll());
        standbyMgr = null;
        await driveUntil(env, primaryMgr.closeAll());
        primaryMgr = null;

        assert.equal(
            env.fs.openHandleCount(),
            0,
            `open SimFS handles leaked after shutdown (${env.fs.openHandleCount()})`
        );

        return {
            ok: true,
            scenario: 'replication',
            seed: `0x${normalizedSeed.toString(16)}`,
            steps,
            partitions,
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
        env.net.clearPartitions();
        if (primaryServer) {
            await driveUntil(env, primaryServer.drainAndClose(500)).catch(() => {});
        }
        if (standbyMgr) {
            await driveUntil(env, standbyMgr.closeAll()).catch(() => {});
        }
        if (primaryMgr) {
            await driveUntil(env, primaryMgr.closeAll()).catch(() => {});
        }
    }
}
