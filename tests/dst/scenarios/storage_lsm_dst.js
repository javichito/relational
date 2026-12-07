import assert from 'node:assert/strict';
import { LSMTree } from '../../../storage/lsm/LSMTree.js';
import { UnifiedWal } from '../../../storage/lsm/UnifiedWal.js';
import { fsyncDirectory } from '../../../storage/lsm/VersionSet.js';
import {
    encodeVersionedKey,
    decodeVersionedKey,
    MVCC_TOMBSTONE
} from '../../../storage/lsm/mvccUtils.js';
import { TransactionManager } from '../../../execution-engine/TransactionManager.js';
import Mutex from '../../../utils/Mutex.js';
import { SimEnv, parseSeed } from '../../../utils/env/index.js';

const KEYSPACE_SIZE = 16;

/**
 * Drive `env.scheduler` ticks until `promise` settles or `maxTicks` is exceeded.
 * @template T
 * @param {SimEnv} env - Active simulation environment
 * @param {Promise<T>} promise - Async operation running on `env`
 * @param {number} [maxTicks=100000] - Safety cap to detect deadlocks
 * @returns {Promise<T>}
 */
async function driveUntil(env, promise, maxTicks = 250000) {
    let settled = false;
    let result;
    let error;
    let failed = false;

    promise.then(
        (val) => {
            settled = true;
            result = val;
        },
        (err) => {
            settled = true;
            failed = true;
            error = err;
        }
    );

    let ticks = 0;
    while (!settled) {
        if (ticks++ >= maxTicks) {
            throw new Error(`Simulation stalled after ${maxTicks} ticks (pending=${env.scheduler.pendingCount()})`);
        }
        const ran = await env.scheduler.tick();
        if (!ran && !settled) {
            // Drain all V8 microtasks (e.g. uncontended async mutexes/memtable reads) before checking for stall.
            await new Promise((resolve) => setImmediate(resolve));
            if (!settled && env.scheduler.pendingCount() === 0) {
                throw new Error('Simulation stalled: promise remained pending with empty scheduler');
            }
        }
    }

    if (failed) {
        throw error;
    }
    return result;
}

/**
 * Normalize a value decoded by BinaryCodec (which uses null-prototype objects) into a standard object for deep equality.
 * @param {any} value
 * @returns {any}
 */
function normalizeDecodedValue(value) {
    if (value === null || typeof value !== 'object') {
        return value;
    }
    if (Array.isArray(value)) {
        return value.map(normalizeDecodedValue);
    }
    const out = {};
    for (const [k, v] of Object.entries(value)) {
        out[k] = normalizeDecodedValue(v);
    }
    return out;
}

/**
 * Format a secondary-index logical key uniquely binding tag and primary key.
 * @param {string} tag
 * @param {string} pk
 * @returns {string}
 */
function makeSecKey(tag, pk) {
    return `sec:${tag}|${pk}`;
}

/**
 * Select deterministic buggified LSM/WAL/TX/fault parameters for a given seed.
 * @param {SimEnv} env
 * @returns {Object}
 */
function buildBuggifyConfig(env) {
    const rng = env.rng;
    return {
        memtableSize: rng.pick([1024, 2048, 4096, 8192]),
        blockSize: rng.pick([1024, 2048, 4096]),
        l0CompactionTrigger: rng.nextInt(2, 4),
        maxOpenFiles: rng.nextInt(2, 8),
        enableValueSeparation: rng.chance(0.8),
        minBlobSize: rng.pick([64, 128, 256]),
        epochBlockSize: rng.nextInt(3, 12),
        walCheckpointBytes: rng.pick([0, 2048, 4096, 8192]),
        groupCommitDelayMs: rng.nextInt(0, 4),
        compression: rng.pick(['none', 'deflate']),
        tombstoneRetentionMs: rng.pick([0, 50, 200]),
        faultConfig: {
            ioDelayMs: { min: 0, max: rng.nextInt(1, 5) },
            shortWriteProb: rng.buggify(0.5) ? 0.25 : 0,
            tornWriteOnCrashProb: rng.buggify(0.4) ? 0.2 : 0,
            eioWriteProb: rng.buggify(0.3) ? 0.008 : 0,
            enospcProb: rng.buggify(0.2) ? 0.008 : 0,
            shuffleReaddir: rng.buggify(0.5)
        }
    };
}

/**
 * Open (or recover) `TransactionManager`, primary + secondary `LSMTree`, and `UnifiedWal` inside `SimEnv`.
 * @param {SimEnv} env
 * @param {Object} cfg
 * @returns {Promise<{ txManager: TransactionManager, primary: LSMTree, secondary: LSMTree, unifiedWal: UnifiedWal }>}
 */
async function openDatabaseStack(env, cfg) {
    const txManager = new TransactionManager('/sim_db', {
        epochBlockSize: cfg.epochBlockSize,
        env
    });
    await txManager.open();

    const getSafeGcTs = () => txManager.getSafeGcTs();
    const isCommitInvisible = (txId) => txManager.isCommitInvisible(txId);
    const isCommitAborted = (txId) => txManager.isCommitAborted(txId);
    const getAbortedCommitTs = () => txManager.getAbortedCommitTs();

    const sharedLsmOpts = {
        externalWal: true,
        env,
        memtableSize: cfg.memtableSize,
        blockSize: cfg.blockSize,
        l0CompactionTrigger: cfg.l0CompactionTrigger,
        maxOpenFiles: cfg.maxOpenFiles,
        enableValueSeparation: cfg.enableValueSeparation,
        minBlobSize: cfg.minBlobSize,
        compression: cfg.compression,
        tombstoneRetentionMs: cfg.tombstoneRetentionMs,
        getSafeGcTs,
        isCommitInvisible,
        isCommitAborted,
        getAbortedCommitTs
    };

    const primary = new LSMTree('/sim_db/primary', sharedLsmOpts);
    await primary.open();

    const secondary = new LSMTree('/sim_db/secondary', sharedLsmOpts);
    await secondary.open();

    const unifiedWal = new UnifiedWal('/sim_db', {
        env,
        maxWalSizeBytes: cfg.walCheckpointBytes,
        walGroupCommit: { delayMs: cfg.groupCommitDelayMs, maxBatchSize: 8 },
        isCommitAborted,
        getAbortedCommitTs,
        onStagedRollbackIncomplete: (txIds) => {
            for (const ts of txIds) {
                txManager.markAbortedInSstable(ts);
            }
        },
        onAfterCheckpoint: async (abortedBeforeCheckpoint) => {
            if (Array.isArray(abortedBeforeCheckpoint) && abortedBeforeCheckpoint.length > 0) {
                const prevSize = txManager.unreclaimedAbortedTs.size;
                txManager.reclaimWalAbortedCommits(abortedBeforeCheckpoint);
                if (txManager.unreclaimedAbortedTs.size !== prevSize) {
                    await txManager.persistAbortedCommits().catch(() => {});
                }
            }
        },
        onReplayEntry: (entry) => {
            const { txId, isVersioned } = decodeVersionedKey(entry.key);
            if (isVersioned) {
                txManager.observeReplayedTs(txId);
            }
        }
    });
    unifiedWal.register('primary', primary);
    unifiedWal.register('secondary', secondary);
    await unifiedWal.open();
    await txManager.finalizeRecovery();

    return { txManager, primary, secondary, unifiedWal };
}

/**
 * Reconstruct expected live primary and secondary maps from an ordered map of committed mutations.
 * @param {Map<number, { type: 'put'|'del', pk: string, value: Object|null, tag: string|null }>} commitLog
 * @returns {{ expectedPrimary: Map<string, { value: Object, txId: number }>, expectedSecondary: Map<string, { pk: string, txId: number }> }}
 */
function materializeOracleState(commitLog) {
    const expectedPrimary = new Map();
    const expectedSecondary = new Map();

    const sortedTs = Array.from(commitLog.keys()).sort((a, b) => a - b);
    for (const txId of sortedTs) {
        const op = commitLog.get(txId);
        const prev = expectedPrimary.get(op.pk);
        if (prev) {
            expectedSecondary.delete(makeSecKey(prev.value.tag, op.pk));
        }
        if (op.type === 'put') {
            expectedPrimary.set(op.pk, { value: op.value, txId });
            expectedSecondary.set(makeSecKey(op.tag, op.pk), { pk: op.pk, txId });
        } else {
            expectedPrimary.delete(op.pk);
        }
    }

    return { expectedPrimary, expectedSecondary };
}

/**
 * Verify all ACID, scan/get parity, multi-LSM atomicity, and MVCC invariants against the reference oracle.
 * @param {SimEnv} env
 * @param {{ txManager: TransactionManager, primary: LSMTree, secondary: LSMTree }} db
 * @param {Map<number, Object>} ackedLog
 * @param {Map<number, Object>} uncertainLog
 * @param {Set<number>} abortedTsSet
 * @param {number} lastAckedTs
 * @param {Array<{ readTs: number, expectedPrimary: Map<string, { value: Object, txId: number }> }>} pinnedSnapshots
 */
async function verifyInvariants(env, db, ackedLog, uncertainLog, abortedTsSet, lastAckedTs, pinnedSnapshots) {
    const { txManager, primary, secondary } = db;

    assert.ok(
        txManager.lastCommittedTs >= lastAckedTs,
        `TX timestamp regression: lastCommittedTs=${txManager.lastCommittedTs} < lastAckedTs=${lastAckedTs}`
    );

    const primaryTxIds = new Set();
    for await (const entry of primary.scanRaw(null, null, { resolveBlobs: false })) {
        const { txId, isVersioned } = decodeVersionedKey(entry.key);
        if (isVersioned) {
            if (abortedTsSet.has(txId)) {
                assert.equal(
                    txManager.isCommitAborted(txId),
                    true,
                    `Aborted txId=${txId} leaked into primary LSM without abortedCommitTs protection`
                );
            } else {
                primaryTxIds.add(txId);
            }
        }
    }

    const secondaryTxIds = new Set();
    for await (const entry of secondary.scanRaw(null, null, { resolveBlobs: false })) {
        const { txId, isVersioned } = decodeVersionedKey(entry.key);
        if (isVersioned) {
            if (abortedTsSet.has(txId)) {
                assert.equal(
                    txManager.isCommitAborted(txId),
                    true,
                    `Aborted txId=${txId} leaked into secondary LSM without abortedCommitTs protection`
                );
            } else {
                secondaryTxIds.add(txId);
            }
        }
    }

    // Any uncertain (un-acked before crash) commit that persisted must appear atomically in both LSMs
    // (or have a secondary entry iff the mutation had a secondary key change).
    const effectiveLog = new Map(ackedLog);
    for (const [txId, op] of uncertainLog) {
        const inPrimary = primaryTxIds.has(txId);
        const inSecondary = secondaryTxIds.has(txId);
        if (op.touchesSecondary) {
            assert.equal(
                inPrimary,
                inSecondary,
                `Multi-LSM atomicity violation for uncertain txId=${txId}: primary=${inPrimary}, secondary=${inSecondary}`
            );
        }
        if (inPrimary) {
            effectiveLog.set(txId, op);
        }
    }

    const { expectedPrimary, expectedSecondary } = materializeOracleState(effectiveLog);

    // Verify point lookups (`getVersioned`) and forward/reverse `scanVersioned` match oracle.
    const scannedForward = [];
    for await (const item of primary.scanVersioned(null, null, Infinity)) {
        scannedForward.push(item);
    }
    const scannedReverse = [];
    for await (const item of primary.scanVersioned(null, null, Infinity, { reverse: true })) {
        scannedReverse.push(item);
    }

    const normalizeScanItem = (item) => ({
        key: item.key,
        txId: item.txId,
        value: normalizeDecodedValue(item.value)
    });
    assert.equal(scannedForward.length, expectedPrimary.size, 'Primary forward scan count mismatch');
    assert.deepEqual(
        scannedReverse.slice().reverse().map(normalizeScanItem),
        scannedForward.map(normalizeScanItem),
        'Primary reverse scan does not match reversed forward scan'
    );

    for (const item of scannedForward) {
        assert.equal(abortedTsSet.has(item.txId), false, `Aborted txId=${item.txId} visible in primary scanVersioned`);
    }
    const scanMap = new Map(scannedForward.map((item) => [item.key, item]));
    for (let i = 0; i < KEYSPACE_SIZE; i++) {
        const pk = `k${String(i).padStart(2, '0')}`;
        const got = await primary.getVersioned(pk, Infinity);
        const expected = expectedPrimary.get(pk) ?? null;
        if (expected === null) {
            assert.equal(got, null, `Expected primary key ${pk} to be absent/deleted`);
            assert.equal(scanMap.has(pk), false, `Scan returned deleted primary key ${pk}`);
        } else {
            assert.deepEqual(normalizeDecodedValue(got), expected.value, `Primary getVersioned mismatch for ${pk}`);
            assert.deepEqual(normalizeDecodedValue(scanMap.get(pk)?.value), expected.value, `Primary scanVersioned mismatch for ${pk}`);
        }
    }

    // Verify secondary index parity.
    const secForward = [];
    for await (const item of secondary.scanVersioned(null, null, Infinity)) {
        secForward.push(item);
    }
    assert.equal(secForward.length, expectedSecondary.size, 'Secondary index entry count mismatch');
    for (const item of secForward) {
        const expSec = expectedSecondary.get(item.key);
        assert.ok(expSec, `Unexpected secondary key ${item.key}`);
        assert.equal(item.value, expSec.pk, `Secondary index value mismatch for ${item.key}`);
        const secGet = await secondary.getVersioned(item.key, Infinity);
        assert.equal(secGet, expSec.pk, `Secondary getVersioned mismatch for ${item.key}`);
    }

    // Verify pinned historical MVCC snapshots survived flushes/compactions intact.
    for (const snap of pinnedSnapshots) {
        const snapScan = [];
        for await (const item of primary.scanVersioned(null, null, snap.readTs)) {
            snapScan.push(item);
        }
        assert.equal(snapScan.length, snap.expectedPrimary.size, `Snapshot readTs=${snap.readTs} scan count mismatch`);
        for (const item of snapScan) {
            assert.deepEqual(
                normalizeDecodedValue(item.value),
                snap.expectedPrimary.get(item.key)?.value,
                `Snapshot readTs=${snap.readTs} mismatch for ${item.key}`
            );
        }
    }

    // Promote surviving uncertain commits into ackedLog after post-crash verification.
    for (const [txId, op] of uncertainLog) {
        if (primaryTxIds.has(txId)) {
            ackedLog.set(txId, op);
        }
    }
    uncertainLog.clear();

    env.recordEvent('verified', {
        liveKeys: expectedPrimary.size,
        ackedCount: ackedLog.size,
        lastCommittedTs: txManager.lastCommittedTs
    });
}

/**
 * Run the Tier 1 Storage-Engine Deterministic Simulation Test for a given 64-bit seed.
 * Exercises atomic multi-LSM writes, WiscKey blobs, WAL group commit, checkpoints,
 * leveled/major compaction, MVCC snapshots, fault injection, and power-loss crash recovery.
 * @param {bigint|number|string} seed - Deterministic 64-bit seed
 * @param {Object} [options={}]
 * @param {number} [options.steps=150] - Number of randomized workload steps
 * @returns {Promise<{ ok: true, scenario: string, seed: string, steps: number, crashes: number, buggifyConfig: Object, stateHash: string, clockNow: number, trace: Array<Object> }>}
 */
export async function runStorageLsmScenario(seed, options = {}) {
    const normalizedSeed = parseSeed(seed);
    const steps = Number.isSafeInteger(options.steps) && options.steps > 0 ? options.steps : 150;
    const env = new SimEnv(normalizedSeed, {
        buggifyEnabled: true,
        scheduler: { fuzzOrdering: true }
    });
    const cfg = buildBuggifyConfig(env);

    // Bootstrap durable directories before enabling random disk faults.
    await driveUntil(env, (async () => {
        await env.fs.mkdir('/sim_db', { recursive: true });
        await fsyncDirectory('/', env);
        await env.fs.mkdir('/sim_db/primary', { recursive: true });
        await env.fs.mkdir('/sim_db/secondary', { recursive: true });
        await fsyncDirectory('/sim_db', env);
    })());

    let db = await driveUntil(env, openDatabaseStack(env, cfg));
    env.setFaultConfig(cfg.faultConfig);

    const ackedLog = new Map();
    const uncertainLog = new Map();
    const abortedTsSet = new Set();
    let lastAckedTs = 0;
    let crashes = 0;
    let dbGeneration = 0;
    let commitMutex = new Mutex();
    let activeSnapshots = [];

    /**
     * Execute one atomic multi-LSM mutation (put or delete) with simulated group commit & fault handling.
     */
    const executeMutation = async (stepIdx) => {
        const myGen = dbGeneration;
        const myDb = db;
        const pk = `k${String(env.rng.nextInt(0, KEYSPACE_SIZE - 1)).padStart(2, '0')}`;
        const isDelete = env.rng.chance(0.28);
        const tag = `t${env.rng.nextInt(0, 7)}`;
        const largeBody = env.rng.chance(0.25)
            ? env.rng.randomBytes(cfg.minBlobSize + env.rng.nextInt(16, 128)).toString('hex')
            : `v_${stepIdx}_${env.rng.nextUint32()}`;
        const value = isDelete ? null : { seq: stepIdx, tag, body: largeBody };

        let commitTs = null;
        let durabilityPromise = null;
        let opRecord = null;

        await commitMutex.runExclusive(async () => {
            const { expectedPrimary } = materializeOracleState(ackedLog);
            const prev = expectedPrimary.get(pk);

            // If deleting a non-existent key with no previous secondary entry, still test MVCC tombstone write.
            const primaryEntries = [];
            const secondaryEntries = [];

            try {
                commitTs = await myDb.txManager.allocateCommitTs();
            } catch (err) {
                if (myGen !== dbGeneration) {
                    return;
                }
                env.recordEvent('alloc_fault', { code: err.code || err.message });
                return;
            }
            if (myGen !== dbGeneration) {
                return;
            }
            myDb.txManager.registerPendingCommit(commitTs);

            if (isDelete) {
                primaryEntries.push({
                    type: 'put',
                    key: encodeVersionedKey(pk, commitTs),
                    value: MVCC_TOMBSTONE
                });
                if (prev) {
                    secondaryEntries.push({
                        type: 'put',
                        key: encodeVersionedKey(makeSecKey(prev.value.tag, pk), commitTs),
                        value: MVCC_TOMBSTONE
                    });
                }
            } else {
                primaryEntries.push({
                    type: 'put',
                    key: encodeVersionedKey(pk, commitTs),
                    value
                });
                if (prev && prev.value.tag !== tag) {
                    secondaryEntries.push({
                        type: 'put',
                        key: encodeVersionedKey(makeSecKey(prev.value.tag, pk), commitTs),
                        value: MVCC_TOMBSTONE
                    });
                }
                secondaryEntries.push({
                    type: 'put',
                    key: encodeVersionedKey(makeSecKey(tag, pk), commitTs),
                    value: pk
                });
            }

            const batches = new Map([['primary', primaryEntries]]);
            if (secondaryEntries.length > 0) {
                batches.set('secondary', secondaryEntries);
            }

            opRecord = {
                type: isDelete ? 'del' : 'put',
                pk,
                value,
                tag,
                touchesSecondary: secondaryEntries.length > 0
            };
            uncertainLog.set(commitTs, opRecord);

            try {
                const res = await myDb.unifiedWal.stageMultiLSMBatch(batches);
                durabilityPromise = res.durabilityPromise;
            } catch (err) {
                if (myGen !== dbGeneration) {
                    return;
                }
                uncertainLog.delete(commitTs);
                myDb.txManager.abortPendingCommit(commitTs, { unreclaimed: true });
                abortedTsSet.add(commitTs);
                await myDb.txManager.persistAbortedCommits().catch(() => {});
                if (myGen !== dbGeneration) {
                    return;
                }
                env.recordEvent('stage_failed', { commitTs, code: err.code || err.message });
                return;
            }
            if (myGen !== dbGeneration) {
                return;
            }

            try {
                await durabilityPromise;
                if (myGen !== dbGeneration) {
                    return;
                }
                uncertainLog.delete(commitTs);
                ackedLog.set(commitTs, opRecord);
                myDb.txManager.publishCommitTs(commitTs);
                if (commitTs > lastAckedTs) {
                    lastAckedTs = commitTs;
                }
                env.recordEvent(opRecord.type, { commitTs, pk, tag });
            } catch (err) {
                if (myGen !== dbGeneration) {
                    return;
                }
                uncertainLog.delete(commitTs);
                myDb.txManager.abortPendingCommit(commitTs, { unreclaimed: true });
                abortedTsSet.add(commitTs);
                await myDb.txManager.persistAbortedCommits().catch(() => {});
                if (myGen !== dbGeneration) {
                    return;
                }
                env.recordEvent('wal_fault_abort', { commitTs, code: err.code || err.message });
            }
        });
    };

    /**
     * Trigger simulated power-loss crash, clear transient EIO/ENOSPC faults for reboot,
     * reopen the stack, and assert all invariants.
     */
    const performCrashAndRecover = async () => {
        crashes += 1;
        dbGeneration += 1;
        // Snapshots live only in volatile memory; discard them on crash.
        activeSnapshots = [];
        env.crash();
        env.setFaultConfig({
            ...cfg.faultConfig,
            eioReadProb: 0,
            eioWriteProb: 0,
            eioSyncProb: 0,
            enospcProb: 0
        });

        commitMutex = new Mutex();
        db = await driveUntil(env, openDatabaseStack(env, cfg));
        await driveUntil(env, verifyInvariants(env, db, ackedLog, uncertainLog, abortedTsSet, lastAckedTs, []));
        env.setFaultConfig(cfg.faultConfig);
    };

    try {
    for (let step = 0; step < steps; step++) {
        const roll = env.rng.nextFloat();

        if (roll < 0.56) {
            // Issue 1 or 2 concurrent writers (exercising group commit) with occasional mid-flight crash.
            const writerCount = env.rng.chance(0.35) ? 2 : 1;
            const opPromise = Promise.all(
                Array.from({ length: writerCount }, () => executeMutation(step))
            );
            if (env.rng.chance(0.1)) {
                const advanceTicks = env.rng.nextInt(1, 4);
                for (let t = 0; t < advanceTicks; t++) {
                    await env.scheduler.tick();
                }
                await performCrashAndRecover();
            } else {
                await driveUntil(env, opPromise);
            }
        } else if (roll < 0.7) {
            // Pin or release an MVCC snapshot to test compaction GC safety across versions.
            if (activeSnapshots.length < 3 && env.rng.chance(0.7)) {
                const snap = db.txManager.acquireSnapshot();
                const snapLog = new Map();
                for (const [ts, op] of ackedLog) {
                    if (ts <= snap.readTs) {
                        snapLog.set(ts, op);
                    }
                }
                const { expectedPrimary } = materializeOracleState(snapLog);
                activeSnapshots.push({ snap, readTs: snap.readTs, expectedPrimary });
                env.recordEvent('snap_acquire', { readTs: snap.readTs });
            } else if (activeSnapshots.length > 0) {
                const idx = env.rng.nextInt(0, activeSnapshots.length - 1);
                const [removed] = activeSnapshots.splice(idx, 1);
                db.txManager.releaseSnapshot(removed.snap);
                env.recordEvent('snap_release', { readTs: removed.readTs });
            }
        } else if (roll < 0.8) {
            // Trigger checkpoint (may hit simulated EIO/ENOSPC; WAL must stay intact if it fails).
            try {
                await driveUntil(env, db.unifiedWal.checkpointAll());
                env.recordEvent('checkpoint', { count: db.unifiedWal.checkpointCount });
            } catch (err) {
                env.recordEvent('checkpoint_fault', { code: err.code || err.message });
            }
        } else if (roll < 0.88) {
            // Trigger leveled or major compaction on primary or secondary.
            try {
                const target = env.rng.chance(0.5) ? db.primary : db.secondary;
                await driveUntil(env, target.compact({ leveled: env.rng.chance(0.5) }));
                env.recordEvent('compact', {});
            } catch (err) {
                env.recordEvent('compact_fault', { code: err.code || err.message });
            }
        } else if (roll < 0.94) {
            // Check all invariants mid-run while clearing transient read faults for clean verification.
            env.setFaultConfig({ ...cfg.faultConfig, eioReadProb: 0 });
            await driveUntil(
                env,
                verifyInvariants(env, db, ackedLog, uncertainLog, abortedTsSet, lastAckedTs, activeSnapshots)
            );
            env.setFaultConfig(cfg.faultConfig);
        } else {
            await performCrashAndRecover();
        }
    }

    // Final clean verification + graceful shutdown handle-leak check.
    env.setFaultConfig({
        ...cfg.faultConfig,
        eioReadProb: 0,
        eioWriteProb: 0,
        eioSyncProb: 0,
        enospcProb: 0
    });
    for (const s of activeSnapshots) {
        db.txManager.releaseSnapshot(s.snap);
    }
    activeSnapshots = [];

    await driveUntil(env, verifyInvariants(env, db, ackedLog, uncertainLog, abortedTsSet, lastAckedTs, []));
    await driveUntil(env, db.unifiedWal.close());
    await driveUntil(env, db.primary.close());
    await driveUntil(env, db.secondary.close());
    db.txManager.close();
    assert.equal(env.fs.openHandleCount(), 0, `Leaked ${env.fs.openHandleCount()} open SimFS file handles on close`);

    return {
        ok: true,
        scenario: 'storage_lsm',
        seed: `0x${normalizedSeed.toString(16)}`,
        steps,
        crashes,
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
