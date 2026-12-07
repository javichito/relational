import assert from 'node:assert/strict';
import { DatabaseManager, DEFAULT_DATABASE } from '../../../execution-engine/DatabaseManager.js';
import { fsyncDirectory } from '../../../storage/lsm/VersionSet.js';
import { SimEnv, parseSeed } from '../../../utils/env/index.js';
import {
    createSession,
    driveUntil,
    execSql,
    getExecutionEngine,
    runSqlRaw,
    shutdownSqlEngine
} from '../helpers.js';

export { shutdownSqlEngine };

const NUM_ACCOUNTS = 12;
const INITIAL_BALANCE = 1000;
const EXPECTED_TOTAL_BALANCE = NUM_ACCOUNTS * INITIAL_BALANCE;
const TAGS = ['t0', 't1', 't2', 't3'];
const NUM_GUARD_PAIRS = 4;

/**
 * Return whether an error represents an expected concurrency retry (SSI / deadlock / aborted xact).
 * @param {Error} err
 * @returns {boolean}
 */
function isRetryableTxError(err) {
    const code = err?.sqlState;
    return code === '40001' || code === '40P01' || code === '25P02' || code === '55P03';
}

/**
 * Select deterministic buggified DatabaseManager + LSM + SimFS config for a given seed.
 * @param {SimEnv} env
 * @returns {Object}
 */
function buildBuggifyConfig(env) {
    const rng = env.rng;
    return {
        walCheckpointBytes: rng.pick([0, 2048, 4096, 8192]),
        walGroupCommit: {
            delayMs: rng.nextInt(0, 3),
            maxBatchSize: rng.nextInt(2, 16)
        },
        lsmOptions: {
            memtableSize: rng.pick([1024, 2048, 4096]),
            blockSize: rng.pick([1024, 2048]),
            l0CompactionTrigger: rng.nextInt(2, 4),
            enableValueSeparation: rng.chance(0.5),
            minBlobSize: 128
        },
        faultConfig: {
            ioDelayMs: { min: 0, max: rng.nextInt(1, 4) },
            shortWriteProb: rng.buggify(0.5) ? 0.2 : 0,
            tornWriteOnCrashProb: rng.buggify(0.4) ? 0.2 : 0,
            shuffleReaddir: rng.buggify(0.5)
        }
    };
}

/**
 * Open or recover a simulated `DatabaseManager` cluster at `/sim_db`.
 * @param {SimEnv} env
 * @param {Object} cfg
 * @returns {Promise<DatabaseManager>}
 */
async function openSimulatedDbManager(env, cfg) {
    const dbManager = new DatabaseManager('/sim_db', {
        env,
        walCheckpointBytes: cfg.walCheckpointBytes,
        walCheckpointIntervalMs: 0,
        walGroupCommit: cfg.walGroupCommit,
        lsmOptions: cfg.lsmOptions,
        replication: { role: 'primary' }
    });
    await driveUntil(env, dbManager.open());
    return dbManager;
}

/**
 * Verify all SQL ACID, balance-conservation, write-skew, and secondary-index invariants.
 * @param {SimEnv} env
 * @param {Object} engine
 * @param {DatabaseManager} dbManager
 * @param {Object} stats
 */
async function verifySqlInvariants(env, engine, dbManager, stats) {
    const s = createSession();

    const agg = await execSql(env, engine, dbManager, s, 'SELECT SUM(balance) AS total, COUNT(*) AS cnt FROM accounts;');
    assert.equal(agg.rows.length, 1, 'Expected single aggregate row from accounts');
    const [totalBalance, rowCount] = agg.rows[0];
    assert.equal(Number(rowCount), NUM_ACCOUNTS, `Expected ${NUM_ACCOUNTS} accounts, got ${rowCount}`);
    assert.equal(
        Number(totalBalance),
        EXPECTED_TOTAL_BALANCE,
        `Balance conservation violated: expected ${EXPECTED_TOTAL_BALANCE}, got ${totalBalance}`
    );

    const fullScan = await execSql(
        env,
        engine,
        dbManager,
        s,
        'SELECT id, balance, tag FROM accounts ORDER BY id;'
    );
    assert.equal(fullScan.rows.length, NUM_ACCOUNTS, 'Full scan row count mismatch');
    for (const [id, balance, tag] of fullScan.rows) {
        assert.ok(Number.isInteger(Number(id)), `Invalid account id=${id}`);
        assert.ok(Number.isFinite(Number(balance)), `Corrupted balance for id=${id}: ${balance}`);
        assert.ok(TAGS.includes(tag), `Unexpected tag for id=${id}: ${tag}`);
    }

    // Secondary index scan parity across all tag buckets
    for (const tag of TAGS) {
        const expectedRows = fullScan.rows.filter((r) => r[2] === tag);
        const idxScan = await execSql(
            env,
            engine,
            dbManager,
            s,
            `SELECT id, balance, tag FROM accounts WHERE tag = '${tag}' ORDER BY id;`
        );
        assert.deepEqual(
            idxScan.rows,
            expectedRows,
            `Secondary index scan mismatch for tag=${tag}`
        );
    }

    // Verify no SSI write skew occurred on paired guard invariants
    const guardsRes = await execSql(env, engine, dbManager, s, 'SELECT id, active FROM guards ORDER BY id;');
    assert.equal(guardsRes.rows.length, NUM_GUARD_PAIRS * 2, 'Guards row count mismatch');
    for (let pair = 0; pair < NUM_GUARD_PAIRS; pair++) {
        const left = Number(guardsRes.rows[pair * 2][1]);
        const right = Number(guardsRes.rows[pair * 2 + 1][1]);
        assert.ok(
            left + right >= 1,
            `SSI write-skew invariant violated for guard pair ${pair}: (${left}, ${right})`
        );
    }

    // Exercise optimizer index parity when dynamic balance index exists
    if (stats.hasBalanceIndex) {
        const highFull = fullScan.rows.filter((r) => Number(r[1]) >= 1000);
        const highIdx = await execSql(
            env,
            engine,
            dbManager,
            s,
            'SELECT id, balance, tag FROM accounts WHERE balance >= 1000 ORDER BY id;'
        );
        assert.deepEqual(highIdx.rows, highFull, 'Balance index query mismatch vs full scan');
    }
}

/**
 * Safely run a raw transaction coroutine with automatic rollback on retryable concurrency failures.
 * Must be driven externally by a single outer `driveUntil(env, ...)`.
 * @param {Object} engine
 * @param {DatabaseManager} dbManager
 * @param {Object} session
 * @param {() => Promise<void>} fn
 * @param {Object} stats
 * @returns {Promise<boolean>} True if committed, false if rolled back due to serialization/deadlock/lock timeout
 */
async function runTxBlockRaw(engine, dbManager, session, fn, stats) {
    try {
        await fn();
        return true;
    } catch (err) {
        if (!isRetryableTxError(err)) {
            throw err;
        }
        stats.serializationRetries += 1;
        await runSqlRaw(engine, dbManager, session, 'ROLLBACK;').catch(() => {
            session.transaction = null;
        });
        return false;
    }
}

/**
 * Drive a single-session retryable transaction block through `driveUntil`.
 * @param {SimEnv} env
 * @param {Object} engine
 * @param {DatabaseManager} dbManager
 * @param {Object} session
 * @param {() => Promise<void>} fn
 * @param {Object} stats
 * @returns {Promise<boolean>}
 */
async function withRetryableTx(env, engine, dbManager, session, fn, stats) {
    return driveUntil(env, runTxBlockRaw(engine, dbManager, session, fn, stats));
}

/**
 * Tier 2 SQL/MVCC/SSI/DDL Deterministic Simulation Testing scenario.
 *
 * Exercises multi-session `SERIALIZABLE` (SSI) and `REPEATABLE READ` transfers, classic SSI write-skew
 * pairs, `SELECT ... FOR UPDATE`, `SAVEPOINT`/`ROLLBACK TO SAVEPOINT`, `INSERT ... ON CONFLICT DO UPDATE`,
 * live `CREATE/DROP INDEX` and `ALTER TABLE` DDL, checkpoints, and simulated mid-flight crashes.
 *
 * @param {bigint|number|string} seed - 64-bit deterministic seed
 * @param {Object} [options={}]
 * @param {number} [options.steps=60] - Workload steps to execute
 * @returns {Promise<{ ok: boolean, scenario: string, seed: string, steps: number, crashes: number, transfersCommitted: number, serializationRetries: number, buggifyConfig: Object, stateHash: string, clockNow: number, trace: Array<Object> }>}
 */
export async function runSqlAcidScenario(seed, options = {}) {
    const normalizedSeed = parseSeed(seed);
    const steps = options.steps ?? 60;
    const env = new SimEnv(normalizedSeed, {
        buggifyEnabled: true,
        scheduler: { startTimeMs: 1_700_000_000_000, fuzzOrdering: true }
    });
    const cfg = buildBuggifyConfig(env);
    const engine = await getExecutionEngine();

    const stats = {
        crashes: 0,
        transfersCommitted: 0,
        serializationRetries: 0,
        hasBalanceIndex: false,
        hasExtraCol: false,
        nextAuditId: 1
    };

    // Ensure the simulated root mount directory itself exists durably on `/`.
    await driveUntil(env, (async () => {
        await env.fs.mkdir('/sim_db', { recursive: true });
        await fsyncDirectory('/', env);
    })());

    let dbManager = await openSimulatedDbManager(env, cfg);

    try {
        // Bootstrap deterministic SQL schema cleanly before turning on torn-write fault injection.
        const initSession = createSession();
        await execSql(env, engine, dbManager, initSession, 'CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL, tag TEXT);');
        await execSql(env, engine, dbManager, initSession, 'CREATE INDEX idx_accounts_tag ON accounts (tag);');
        await execSql(env, engine, dbManager, initSession, 'CREATE TABLE guards (id INT PRIMARY KEY, active INT NOT NULL);');
        await execSql(env, engine, dbManager, initSession, 'CREATE TABLE audit_log (id INT PRIMARY KEY, from_id INT, to_id INT, amount INT);');
        await execSql(env, engine, dbManager, initSession, 'CREATE TABLE ddl_scratch (id INT PRIMARY KEY, v INT);');

        for (let i = 0; i < NUM_ACCOUNTS; i++) {
            const tag = TAGS[i % TAGS.length];
            await execSql(
                env,
                engine,
                dbManager,
                initSession,
                `INSERT INTO accounts (id, balance, tag) VALUES (${i}, ${INITIAL_BALANCE}, '${tag}');`
            );
        }
        for (let i = 0; i < NUM_GUARD_PAIRS * 2; i++) {
            await execSql(
                env,
                engine,
                dbManager,
                initSession,
                `INSERT INTO guards (id, active) VALUES (${i}, 1);`
            );
        }

        env.setFaultConfig(cfg.faultConfig);

        const performCrashAndRecover = async (midflightTask = null) => {
            if (midflightTask) {
                midflightTask.catch(() => {});
                await new Promise((resolve) => setImmediate(resolve));
                const ticksBeforeCrash = env.rng.nextInt(1, 5);
                for (let t = 0; t < ticksBeforeCrash; t++) {
                    await env.scheduler.tick();
                }
            }
            await new Promise((resolve) => setImmediate(resolve));
            stats.crashes += 1;
            env.recordEvent('crash_and_recover', { crashNum: stats.crashes });
            env.crash();
            dbManager = await openSimulatedDbManager(env, cfg);

            // Re-sync tracked optional DDL flags from recovered catalog state
            const recoveredCtx = dbManager.getDatabase(DEFAULT_DATABASE);
            stats.hasBalanceIndex = Boolean(recoveredCtx.catalog.getIndex('idx_accounts_balance', 'public'));
            const scratchTable = recoveredCtx.catalog.getTable('ddl_scratch', 'public');
            stats.hasExtraCol = Boolean(scratchTable?.columns?.some((c) => c.name === 'extra'));

            await verifySqlInvariants(env, engine, dbManager, stats);
        };

        for (let step = 0; step < steps; step++) {
            const roll = env.rng.nextFloat();

            if (roll < 0.30) {
                // Concurrent balance transfers under SERIALIZABLE / REPEATABLE READ driven simultaneously
                const sA = createSession();
                const sB = createSession();
                const isoA = env.rng.pick(['SERIALIZABLE', 'REPEATABLE READ']);
                const isoB = env.rng.pick(['SERIALIZABLE', 'REPEATABLE READ']);
                const a1 = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                let b1 = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                if (b1 === a1) b1 = (a1 + 1) % NUM_ACCOUNTS;
                const a2 = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                let b2 = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                if (b2 === a2) b2 = (a2 + 1) % NUM_ACCOUNTS;
                const amt1 = env.rng.nextInt(1, 50);
                const amt2 = env.rng.nextInt(1, 50);
                const dA = [env.rng.nextInt(0, 2), env.rng.nextInt(0, 2), env.rng.nextInt(0, 2)];
                const dB = [env.rng.nextInt(0, 2), env.rng.nextInt(0, 2), env.rng.nextInt(0, 2)];

                env.recordEvent('concurrent_transfer', { step, isoA, isoB, a1, b1, a2, b2, amt1, amt2 });

                const runTransferTx = (session, iso, srcId, dstId, amt, delays) =>
                    runTxBlockRaw(engine, dbManager, session, async () => {
                        await runSqlRaw(engine, dbManager, session, 'BEGIN;');
                        await runSqlRaw(engine, dbManager, session, `SET TRANSACTION ISOLATION LEVEL ${iso};`);
                        await runSqlRaw(engine, dbManager, session, 'SET LOCAL lock_timeout = 50;');
                        if (delays[0] > 0) await env.clock.sleep(delays[0]);
                        await runSqlRaw(engine, dbManager, session, `SELECT balance FROM accounts WHERE id IN (${srcId}, ${dstId});`);
                        if (delays[1] > 0) await env.clock.sleep(delays[1]);
                        await runSqlRaw(engine, dbManager, session, `UPDATE accounts SET balance = balance - ${amt} WHERE id = ${srcId};`);
                        if (delays[2] > 0) await env.clock.sleep(delays[2]);
                        await runSqlRaw(engine, dbManager, session, `UPDATE accounts SET balance = balance + ${amt} WHERE id = ${dstId};`);
                        await runSqlRaw(engine, dbManager, session, 'COMMIT;');
                        stats.transfersCommitted += 1;
                    }, stats);

                await driveUntil(env, Promise.all([
                    runTransferTx(sA, isoA, a1, b1, amt1, dA),
                    runTransferTx(sB, isoB, a2, b2, amt2, dB)
                ]));
            } else if (roll < 0.45) {
                // Classic SSI Write-Skew check on paired guard rows (2*p, 2*p+1)
                const pair = env.rng.nextInt(0, NUM_GUARD_PAIRS - 1);
                const gLeft = pair * 2;
                const gRight = pair * 2 + 1;
                const setupSession = createSession();
                await execSql(env, engine, dbManager, setupSession, `UPDATE guards SET active = 1 WHERE id IN (${gLeft}, ${gRight});`);

                const s1 = createSession();
                const s2 = createSession();
                env.recordEvent('ssi_write_skew', { step, pair });

                // Synchronize both SSI transactions right after reading the pair so their SIREAD/write sets overlap.
                let readyCount = 0;
                let releaseBarrier;
                const bothRead = new Promise((resolve) => {
                    releaseBarrier = resolve;
                });

                const runSkewTx = (session, targetGuardId, staggerMs) =>
                    runTxBlockRaw(engine, dbManager, session, async () => {
                        await runSqlRaw(engine, dbManager, session, 'BEGIN;');
                        await runSqlRaw(engine, dbManager, session, 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;');
                        await runSqlRaw(engine, dbManager, session, `SELECT id, active FROM guards WHERE id IN (${gLeft}, ${gRight});`);
                        readyCount += 1;
                        if (readyCount === 2) {
                            releaseBarrier();
                        } else {
                            await bothRead;
                        }
                        if (staggerMs > 0) await env.clock.sleep(staggerMs);
                        await runSqlRaw(engine, dbManager, session, `UPDATE guards SET active = 0 WHERE id = ${targetGuardId};`);
                        await runSqlRaw(engine, dbManager, session, 'COMMIT;');
                    }, stats);

                const s1Stagger = env.rng.nextInt(0, 2);
                const s2Stagger = env.rng.nextInt(0, 2);
                await driveUntil(env, Promise.all([
                    runSkewTx(s1, gLeft, s1Stagger),
                    runSkewTx(s2, gRight, s2Stagger)
                ]));
            } else if (roll < 0.62) {
                // SELECT FOR UPDATE + SAVEPOINT / ROLLBACK TO SAVEPOINT
                const s = createSession();
                const a = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                let b = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                if (b === a) b = (a + 1) % NUM_ACCOUNTS;
                const amt = env.rng.nextInt(1, 30);
                const fullRollback = env.rng.chance(0.25);

                env.recordEvent('for_update_savepoint', { step, a, b, amt, fullRollback });
                const committed = await withRetryableTx(
                    env,
                    engine,
                    dbManager,
                    s,
                    async () => {
                        await runSqlRaw(engine, dbManager, s, 'BEGIN;');
                        await runSqlRaw(engine, dbManager, s, `SELECT balance FROM accounts WHERE id = ${a} FOR UPDATE;`);
                        await runSqlRaw(engine, dbManager, s, `UPDATE accounts SET balance = balance - ${amt} WHERE id = ${a};`);
                        await runSqlRaw(engine, dbManager, s, 'SAVEPOINT sp_poison;');
                        await runSqlRaw(engine, dbManager, s, `UPDATE accounts SET balance = balance + 9999 WHERE id = ${b};`);
                        await runSqlRaw(engine, dbManager, s, 'ROLLBACK TO SAVEPOINT sp_poison;');
                        await runSqlRaw(engine, dbManager, s, `UPDATE accounts SET balance = balance + ${amt} WHERE id = ${b};`);
                        if (fullRollback) {
                            await runSqlRaw(engine, dbManager, s, 'ROLLBACK;');
                        } else {
                            await runSqlRaw(engine, dbManager, s, 'COMMIT;');
                        }
                    },
                    stats
                );
                if (committed && !fullRollback) {
                    stats.transfersCommitted += 1;
                }
            } else if (roll < 0.77) {
                // Secondary-index mutation + UPSERT on audit_log
                const s = createSession();
                const id = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                const nextTag = env.rng.pick(TAGS);
                const auditKey = (stats.nextAuditId++ % 8) + 1;
                const amt = env.rng.nextInt(1, 100);
                env.recordEvent('upsert_and_retag', { step, id, nextTag, auditKey });

                await execSql(env, engine, dbManager, s, `UPDATE accounts SET tag = '${nextTag}' WHERE id = ${id};`);
                await execSql(
                    env,
                    engine,
                    dbManager,
                    s,
                    `INSERT INTO audit_log (id, from_id, to_id, amount) VALUES (${auditKey}, ${id}, ${(id + 1) % NUM_ACCOUNTS}, ${amt}) ` +
                    `ON CONFLICT (id) DO UPDATE SET from_id = EXCLUDED.from_id, to_id = EXCLUDED.to_id, amount = EXCLUDED.amount;`
                );
            } else if (roll < 0.88) {
                // Live DDL (CREATE/DROP INDEX or ALTER TABLE) + explicit WAL checkpoint
                const s = createSession();
                const ddlChoice = env.rng.nextInt(0, 2);
                if (ddlChoice === 0) {
                    if (stats.hasBalanceIndex) {
                        env.recordEvent('drop_index', { step });
                        await execSql(env, engine, dbManager, s, 'DROP INDEX idx_accounts_balance;');
                        stats.hasBalanceIndex = false;
                    } else {
                        env.recordEvent('create_index', { step });
                        await execSql(env, engine, dbManager, s, 'CREATE INDEX idx_accounts_balance ON accounts (balance);');
                        stats.hasBalanceIndex = true;
                    }
                } else if (ddlChoice === 1) {
                    if (stats.hasExtraCol) {
                        env.recordEvent('alter_drop_col', { step });
                        await execSql(env, engine, dbManager, s, 'ALTER TABLE ddl_scratch DROP COLUMN extra;');
                        stats.hasExtraCol = false;
                    } else {
                        env.recordEvent('alter_add_col', { step });
                        await execSql(env, engine, dbManager, s, 'ALTER TABLE ddl_scratch ADD COLUMN extra TEXT;');
                        stats.hasExtraCol = true;
                    }
                } else {
                    env.recordEvent('checkpoint_all', { step });
                    const dbCtx = dbManager.getDatabase(DEFAULT_DATABASE);
                    await driveUntil(env, dbCtx.unifiedWal.checkpointAll());
                }
            } else {
                // Simulated crash (either mid-flight during a transfer/DDL/checkpoint, or while idle)
                const crashKind = env.rng.nextInt(0, 2);
                const s = createSession();
                if (crashKind === 0) {
                    const a = env.rng.nextInt(0, NUM_ACCOUNTS - 1);
                    const b = (a + 1) % NUM_ACCOUNTS;
                    await execSql(env, engine, dbManager, s, 'BEGIN;');
                    await execSql(env, engine, dbManager, s, `UPDATE accounts SET balance = balance - 10 WHERE id = ${a};`);
                    await execSql(env, engine, dbManager, s, `UPDATE accounts SET balance = balance + 10 WHERE id = ${b};`);
                    const inflightCommit = runSqlRaw(engine, dbManager, s, 'COMMIT;');
                    await performCrashAndRecover(inflightCommit);
                } else if (crashKind === 1) {
                    const sql = stats.hasBalanceIndex
                        ? 'DROP INDEX idx_accounts_balance;'
                        : 'CREATE INDEX idx_accounts_balance ON accounts (balance);';
                    const inflightDdl = runSqlRaw(engine, dbManager, s, sql);
                    await performCrashAndRecover(inflightDdl);
                } else {
                    await performCrashAndRecover(null);
                }
            }

            if ((step + 1) % 10 === 0) {
                await verifySqlInvariants(env, engine, dbManager, stats);
            }
        }

        // Final verification & clean shutdown handle-leak check
        await verifySqlInvariants(env, engine, dbManager, stats);
        await driveUntil(env, dbManager.closeAll());
        assert.equal(env.fs.openHandleCount(), 0, `Leaked ${env.fs.openHandleCount()} open SimFS file handles on close`);

        return {
            ok: true,
            scenario: 'sql_acid',
            seed: `0x${normalizedSeed.toString(16)}`,
            steps,
            crashes: stats.crashes,
            transfersCommitted: stats.transfersCommitted,
            serializationRetries: stats.serializationRetries,
            buggifyConfig: cfg,
            stateHash: env.stateHash(),
            clockNow: env.clock.now(),
            trace: env.getTrace()
        };
    } catch (err) {
        if (err && typeof err === 'object') {
            err.dstTrace = env.getTrace();
            err.buggifyConfig = cfg;
        }
        throw err;
    }
}
