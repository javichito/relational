import { EventEmitter } from 'node:events';
import path from 'node:path';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import Mutex from '../../utils/Mutex.js';
import { defaultRealEnv } from '../../utils/env/index.js';
import { crc32, CorruptionError } from '../lsm/FormatVersion.js';
import { fsyncDirectory } from '../lsm/VersionSet.js';
import { formatLsn, parseLsn, ZERO_LSN } from './lsn.js';
import { ReplicationLog, REPL_FRAME_KIND } from './ReplicationLog.js';
import { ReplicaApplier } from './ReplicaApplier.js';
import { WalReceiver } from './WalReceiver.js';

export const VALID_SYNC_COMMIT_MODES = new Set(['off', 'local', 'remote_write', 'on', 'remote_apply']);
export const REPLICATION_SLOTS_FILENAME = 'REPL_SLOTS.json';
const VALID_SLOT_NAME_RE = /^[a-zA-Z0-9_]{1,63}$/;

/**
 * Coordinates physical WAL replication state across primary and standby roles:
 * assigns monotonic replication LSNs for UnifiedWal, Catalog, and Cluster edits on primary,
 * manages synchronous commit waiters, persistent physical replication slots,
 * exposes `pg_stat_replication` / `pg_stat_wal_receiver` / `pg_replication_slots`,
 * and orchestrates standby streaming receive (`WalReceiver` + `ReplicaApplier`) and promotion.
 */
export class ReplicationManager extends EventEmitter {
    /**
     * @param {Object} params
     * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager} params.databaseManager
     * @param {string} params.rootDataDir - Cluster root data directory
     * @param {Object} [params.config={}] - Replication configuration (`role`, `primaryConnInfo`, `synchronousCommit`, `synchronousStandbyNames`, `syncTimeoutMs`, `walGroupCommit`, `segmentMaxBytes`, `walKeepSizeBytes`, `maxReplLogBytes`)
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [params.env=defaultRealEnv]
     */
    constructor({ databaseManager, rootDataDir, config = {}, env = defaultRealEnv }) {
        super();
        this.databaseManager = databaseManager;
        this.rootDataDir = rootDataDir;
        this.config = config;
        this.env = env || defaultRealEnv;

        this.replicationLog = new ReplicationLog(rootDataDir, {
            env: this.env,
            groupCommitDelayMs: config.walGroupCommit?.delayMs ?? 0,
            groupCommitMaxBatchSize: config.walGroupCommit?.maxBatchSize ?? 64,
            segmentMaxBytes: config.segmentMaxBytes,
            walKeepSizeBytes: config.walKeepSizeBytes,
            maxReplLogBytes: config.maxReplLogBytes,
            getMinSlotRestartLsn: () => this.getMinSlotRestartLsn()
        });
        this.slotsPath = path.join(this.replicationLog.replDir, REPLICATION_SLOTS_FILENAME);
        /** @type {Map<string, { slotName: string, slotType: 'physical', restartLsn: bigint|null, active: boolean, activePid: number|null, createdAtMs: number }>} */
        this.slots = new Map();
        this._slotMutex = new Mutex();
        this._slotSaveDirty = false;
        this._slotSavePromise = null;

        this.role = config.role === 'standby' ? 'standby' : 'primary';
        this.primaryConnInfo = config.primaryConnInfo || null;
        this.synchronousCommit = VALID_SYNC_COMMIT_MODES.has(config.synchronousCommit)
            ? config.synchronousCommit
            : 'on';
        this.synchronousStandbyNames = this._parseStandbyNames(config.synchronousStandbyNames);
        this.syncTimeoutMs = Number.isSafeInteger(config.syncTimeoutMs) && config.syncTimeoutMs >= 0
            ? config.syncTimeoutMs
            : 30_000;

        /** @type {Map<string, Object>} Connected standbys keyed by standbyId */
        this.standbys = new Map();
        /** @type {Array<{ targetLsn: bigint, mode: string, resolve: Function, reject: Function, timer: any }>} */
        this._syncWaiters = [];

        this.applier = new ReplicaApplier({
            databaseManager,
            replicationLog: this.replicationLog,
            env: this.env
        });
        this.walReceiver = null;
        this.opened = false;
    }

    _parseStandbyNames(raw) {
        if (Array.isArray(raw)) {
            return raw.map(s => String(s).trim()).filter(Boolean);
        }
        if (typeof raw === 'string') {
            return raw.split(',').map(s => s.trim()).filter(Boolean);
        }
        return [];
    }

    /**
     * Opens the underlying `ReplicationLog`, loads persistent replication slots,
     * reconciles persisted role/config state, replays any locally flushed standby frames
     * not yet reflected in `replayedLsn`, and initiates `WalReceiver` if configured as standby.
     */
    async open() {
        if (this.opened) {
            return;
        }
        await this.replicationLog.open();
        try {
            await this._loadSlots();

            // Explicit configuration takes precedence; otherwise honor persisted REPL_STATE role across restarts.
            if (this.config.role === 'standby' || this.config.role === 'primary') {
                this.replicationLog.role = this.role;
            } else if (this.replicationLog.role === 'standby') {
                this.role = 'standby';
            }
            if (this.primaryConnInfo) {
                this.replicationLog.primaryConnInfo = this.primaryConnInfo;
            } else if (this.replicationLog.primaryConnInfo && this.role === 'standby') {
                this.primaryConnInfo = this.replicationLog.primaryConnInfo;
            }

            if (this.role === 'standby') {
                const replayed = await this.applier.replayPendingLocalFrames();
                if (replayed > 0) {
                    for (const ctx of this.databaseManager.databases.values()) {
                        // eslint-disable-next-line no-await-in-loop
                        await ctx.txManager.finalizeRecovery();
                    }
                }
            }

            await this.replicationLog.saveState();

            this.opened = true;
            if (this.role === 'standby' && this.primaryConnInfo?.host) {
                this.startStandbyReceiver();
            }
        } catch (err) {
            await this.replicationLog.close().catch(() => {});
            throw err;
        }
    }

    /** @returns {boolean} */
    isPrimary() {
        return this.role === 'primary';
    }

    /** @returns {boolean} */
    isStandby() {
        return this.role === 'standby';
    }

    /** @returns {boolean} */
    isInRecovery() {
        return this.role === 'standby';
    }

    /** @returns {string} */
    getSystemId() {
        return this.replicationLog.systemId;
    }

    /** @returns {number} */
    getTimeline() {
        return this.replicationLog.timeline;
    }

    /** @returns {bigint} */
    getCurrentLsn() {
        return this.replicationLog.currentLsn;
    }

    /** @returns {bigint} */
    getFlushedLsn() {
        return this.replicationLog.flushedLsn;
    }

    /** @returns {bigint} */
    getReplayedLsn() {
        return this.replicationLog.replayedLsn;
    }

    /**
     * Updates runtime `synchronous_standby_names` setting (triggered by superuser `SET`).
     * @param {string} rawNames
     */
    setSynchronousStandbyNames(rawNames) {
        this.synchronousStandbyNames = this._parseStandbyNames(rawNames);
        this._evaluateSyncWaiters();
    }

    /**
     * Updates default cluster `synchronous_commit` level.
     * @param {string} mode
     */
    setSynchronousCommit(mode) {
        const normalized = String(mode || '').trim().toLowerCase();
        if (VALID_SYNC_COMMIT_MODES.has(normalized)) {
            this.synchronousCommit = normalized;
            this._evaluateSyncWaiters();
        }
    }

    /**
     * Records a `WAL_BATCH` frame onto the primary replication stream.
     * Must be invoked while holding `UnifiedWal._writeMutex` so LSN order matches WAL order.
     * @param {string} dbName - Database name
     * @param {Map<string, Array>} lsmBatches - Batch map keyed by LSM name
     * @param {number} maxCommitTs - Highest MVCC commit timestamp in this batch
     * @returns {{ lsn: bigint, flushPromise: Promise<void> }|null}
     */
    recordWalBatch(dbName, lsmBatches, maxCommitTs = 0) {
        if (!this.opened || !this.isPrimary()) {
            return null;
        }
        const entriesByLsm = lsmBatches instanceof Map ? [...lsmBatches.entries()] : Object.entries(lsmBatches);
        if (entriesByLsm.length === 0) {
            return null;
        }
        return this.replicationLog.appendFrame(REPL_FRAME_KIND.WAL_BATCH, {
            dbName,
            maxCommitTs,
            entriesByLsm
        });
    }

    /**
     * Records a database catalog `MANIFEST` edit onto the primary replication stream.
     * @param {string} dbName - Database name
     * @param {Object} edit - Catalog edit object
     * @returns {{ lsn: bigint, flushPromise: Promise<void> }|null}
     */
    recordCatalogEdit(dbName, edit) {
        if (!this.opened || !this.isPrimary()) {
            return null;
        }
        return this.replicationLog.appendFrame(REPL_FRAME_KIND.CATALOG_EDIT, {
            dbName,
            edit
        });
    }

    /**
     * Records a cluster-wide `DATABASES_MANIFEST` edit onto the primary replication stream.
     * @param {Object} edit - Cluster manifest edit object
     * @returns {{ lsn: bigint, flushPromise: Promise<void> }|null}
     */
    recordClusterEdit(edit) {
        if (!this.opened || !this.isPrimary()) {
            return null;
        }
        return this.replicationLog.appendFrame(REPL_FRAME_KIND.CLUSTER_EDIT, { edit });
    }

    /**
     * Records an MVCC commit timestamp publication marker for DDL operations whose storage
     * mutation bypassed `UnifiedWal` (such as background `CREATE INDEX` backfill).
     * @param {string} dbName - Database name
     * @param {number} commitTs - Published MVCC timestamp
     * @returns {{ lsn: bigint, flushPromise: Promise<void> }|null}
     */
    recordCommitTs(dbName, commitTs) {
        if (!this.opened || !this.isPrimary()) {
            return null;
        }
        return this.replicationLog.appendFrame(REPL_FRAME_KIND.COMMIT_TS, {
            dbName,
            commitTs
        });
    }

    /**
     * Returns whether a transaction commit must wait for at least one matching synchronous standby.
     * @param {string|null|undefined} [sessionMode=null] - Per-session `synchronous_commit` GUC override
     * @returns {boolean}
     */
    requiresSyncWait(sessionMode = null) {
        if (!this.opened || !this.isPrimary() || this.synchronousStandbyNames.length === 0) {
            return false;
        }
        const effective = (sessionMode || this.synchronousCommit || 'on').toLowerCase();
        return effective === 'remote_write' || effective === 'on' || effective === 'remote_apply';
    }

    /**
     * Awaits acknowledgement from a qualifying synchronous standby that replication has reached `targetLsn`
     * at the requested durability level (`remote_write`, `on` = flush, or `remote_apply` = replay).
     * @param {bigint|string|number} targetLsn - LSN assigned to the local commit
     * @param {string|null|undefined} [sessionMode=null] - `synchronous_commit` level
     * @returns {Promise<void>}
     */
    async waitForSyncReplication(targetLsn, sessionMode = null) {
        if (!this.requiresSyncWait(sessionMode)) {
            return;
        }
        const lsn = BigInt(targetLsn);
        if (lsn <= ZERO_LSN) {
            return;
        }
        const mode = (sessionMode || this.synchronousCommit || 'on').toLowerCase();
        if (this._hasMatchingSyncStandbyAt(lsn, mode)) {
            return;
        }

        await new Promise((resolve, reject) => {
            const waiter = { targetLsn: lsn, mode, resolve, reject, timer: null };
            if (this.syncTimeoutMs > 0) {
                waiter.timer = this.env.clock.setTimeout(() => {
                    const idx = this._syncWaiters.indexOf(waiter);
                    if (idx !== -1) this._syncWaiters.splice(idx, 1);
                    reject(new ValidationError(
                        `Timed out waiting for synchronous standby acknowledgement at LSN ${formatLsn(lsn)}`,
                        '57P01'
                    ));
                }, this.syncTimeoutMs);
                waiter.timer.unref?.();
            }
            this._syncWaiters.push(waiter);
        });
    }

    _standbyMatchesSyncConfig(standby) {
        if (this.synchronousStandbyNames.length === 0) {
            return false;
        }
        if (this.synchronousStandbyNames.includes('*')) {
            return true;
        }
        return this.synchronousStandbyNames.includes(standby.applicationName);
    }

    _hasMatchingSyncStandbyAt(targetLsn, mode) {
        for (const sb of this.standbys.values()) {
            if (!this._standbyMatchesSyncConfig(sb)) {
                continue;
            }
            let acked = sb.flushLsn;
            if (mode === 'remote_write') acked = sb.writeLsn;
            else if (mode === 'remote_apply') acked = sb.replayLsn;

            if (acked >= targetLsn) {
                return true;
            }
        }
        return false;
    }

    _evaluateSyncWaiters() {
        for (let i = this._syncWaiters.length - 1; i >= 0; i--) {
            const w = this._syncWaiters[i];
            if (!this.requiresSyncWait(w.mode) || this._hasMatchingSyncStandbyAt(w.targetLsn, w.mode)) {
                this._syncWaiters.splice(i, 1);
                if (w.timer) this.env.clock.clearTimeout(w.timer);
                w.resolve();
            }
        }
    }

    /**
     * Loads persisted physical replication slots from `REPL_SLOTS.json` if present.
     * @private
     */
    async _loadSlots() {
        this.slots.clear();
        await this.env.fs.unlink(`${this.slotsPath}.tmp`).catch(() => {});
        try {
            const raw = await this.env.fs.readFile(this.slotsPath, 'utf8');
            if (!raw.trim()) {
                throw new CorruptionError(this.slotsPath, 0, null, null, 'repl_slots', `Empty ${REPLICATION_SLOTS_FILENAME} file`);
            }
            let parsed;
            try {
                parsed = JSON.parse(raw);
            } catch (parseErr) {
                throw new CorruptionError(
                    this.slotsPath,
                    0,
                    null,
                    null,
                    'repl_slots',
                    `Invalid JSON in ${REPLICATION_SLOTS_FILENAME}: ${parseErr.message}`
                );
            }
            if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed) || !Array.isArray(parsed.slots)) {
                throw new CorruptionError(this.slotsPath, 0, null, null, 'repl_slots', `Invalid ${REPLICATION_SLOTS_FILENAME} structure`);
            }
            if (parsed.crc32 !== undefined) {
                const expectedCrc = crc32(Buffer.from(JSON.stringify({ slots: parsed.slots }), 'utf8'));
                if (!Number.isSafeInteger(parsed.crc32) || parsed.crc32 !== expectedCrc) {
                    throw new CorruptionError(
                        this.slotsPath,
                        0,
                        Number.isSafeInteger(parsed.crc32) ? parsed.crc32 : null,
                        expectedCrc,
                        'repl_slots',
                        `${REPLICATION_SLOTS_FILENAME} CRC32 mismatch`
                    );
                }
            }
            for (const entry of parsed.slots) {
                if (!entry || typeof entry !== 'object' || typeof entry.slotName !== 'string' || !VALID_SLOT_NAME_RE.test(entry.slotName)) {
                    throw new CorruptionError(this.slotsPath, 0, null, null, 'repl_slots', `Invalid slot entry in ${REPLICATION_SLOTS_FILENAME}`);
                }
                let restartLsn = null;
                if (entry.restartLsn !== null && entry.restartLsn !== undefined) {
                    try {
                        restartLsn = parseLsn(entry.restartLsn);
                    } catch (lsnErr) {
                        throw new CorruptionError(
                            this.slotsPath,
                            0,
                            null,
                            null,
                            'repl_slots',
                            `Invalid restartLsn for slot "${entry.slotName}": ${lsnErr.message}`
                        );
                    }
                }
                this.slots.set(entry.slotName, {
                    slotName: entry.slotName,
                    slotType: 'physical',
                    restartLsn,
                    active: false,
                    activePid: null,
                    createdAtMs: Number.isSafeInteger(entry.createdAtMs) ? entry.createdAtMs : this.env.clock.now()
                });
            }
        } catch (err) {
            if (err.code !== 'ENOENT') {
                throw err;
            }
        }
    }

    /**
     * Atomically writes `REPL_SLOTS.json` using temp file + fsync + rename + dir fsync.
     * Caller should run inside `this._slotMutex`.
     * @private
     */
    async _saveSlotsUnlocked() {
        const tmpPath = `${this.slotsPath}.tmp`;
        const canonical = {
            slots: [...this.slots.values()].map((slot) => ({
                slotName: slot.slotName,
                slotType: slot.slotType,
                restartLsn: slot.restartLsn !== null ? formatLsn(slot.restartLsn) : null,
                createdAtMs: slot.createdAtMs
            }))
        };
        const crcValue = crc32(Buffer.from(JSON.stringify(canonical), 'utf8'));
        const payload = JSON.stringify({ ...canonical, crc32: crcValue }, null, 2) + '\n';

        let handle = null;
        try {
            handle = await this.env.fs.open(tmpPath, 'w');
            await handle.writeFile(payload, 'utf8');
            await handle.sync();
        } finally {
            if (handle) {
                await handle.close();
            }
        }
        await this.env.fs.rename(tmpPath, this.slotsPath);
        await fsyncDirectory(this.replicationLog.replDir, this.env);
    }

    /**
     * Persists slot state atomically under `_slotMutex`.
     * @returns {Promise<void>}
     */
    async saveSlots() {
        return this._slotMutex.runExclusive(() => this._saveSlotsUnlocked());
    }

    /**
     * Coalesces background slot persistence and segment pruning after standby feedback.
     * @private
     */
    _scheduleSlotSaveAndPrune() {
        this._slotSaveDirty = true;
        if (this._slotSavePromise) {
            return this._slotSavePromise;
        }
        this._slotSavePromise = (async () => {
            try {
                while (this._slotSaveDirty && this.opened) {
                    this._slotSaveDirty = false;
                    // eslint-disable-next-line no-await-in-loop
                    await this.saveSlots();
                    // eslint-disable-next-line no-await-in-loop
                    await this.replicationLog.pruneSegments(this.getMinSlotRestartLsn());
                }
            } finally {
                this._slotSavePromise = null;
            }
        })();
        return this._slotSavePromise;
    }

    /**
     * Waits for any coalesced background slot persistence to complete.
     * @returns {Promise<void>}
     */
    async flushSlotState() {
        if (this._slotSavePromise) {
            await this._slotSavePromise.catch(() => {});
        }
    }

    /**
     * Returns the minimum non-null `restartLsn` across all registered physical replication slots,
     * or `null` when no slot is pinning WAL segments.
     * @returns {bigint|null}
     */
    getMinSlotRestartLsn() {
        let minLsn = null;
        for (const slot of this.slots.values()) {
            if (slot.restartLsn === null || slot.restartLsn === undefined) {
                continue;
            }
            if (minLsn === null || slot.restartLsn < minLsn) {
                minLsn = slot.restartLsn;
            }
        }
        return minLsn;
    }

    /**
     * Creates a persistent physical replication slot (`CREATE_REPLICATION_SLOT <name> PHYSICAL`).
     * @param {string} slotName - Slot identifier
     * @param {Object} [options={}]
     * @param {boolean} [options.reserveWal=false] - Whether to reserve WAL at the current flushed LSN immediately
     * @param {boolean} [options.ifNotExists=false] - Return existing slot descriptor instead of throwing if present
     * @returns {Promise<{ slotName: string, consistentPoint: string, snapshotName: null, outputPlugin: null }>}
     */
    async createReplicationSlot(slotName, options = {}) {
        const clean = String(slotName || '').trim();
        if (!VALID_SLOT_NAME_RE.test(clean)) {
            throw new ValidationError(
                `replication slot name "${slotName}" contains invalid characters`,
                '42602'
            );
        }

        return this._slotMutex.runExclusive(async () => {
            const existing = this.slots.get(clean);
            if (existing) {
                if (options.ifNotExists) {
                    return {
                        slotName: existing.slotName,
                        consistentPoint: formatLsn(existing.restartLsn ?? this.getFlushedLsn()),
                        snapshotName: null,
                        outputPlugin: null
                    };
                }
                throw new ValidationError(`replication slot "${clean}" already exists`, '42710');
            }

            const flushed = this.getFlushedLsn();
            const restartLsn = options.reserveWal ? flushed : null;
            this.slots.set(clean, {
                slotName: clean,
                slotType: 'physical',
                restartLsn,
                active: false,
                activePid: null,
                createdAtMs: this.env.clock.now()
            });
            await this._saveSlotsUnlocked();
            return {
                slotName: clean,
                consistentPoint: formatLsn(flushed),
                snapshotName: null,
                outputPlugin: null
            };
        });
    }

    /**
     * Drops a persistent physical replication slot (`DROP_REPLICATION_SLOT <name>`) and prunes
     * any sealed segments no longer pinned by remaining slots.
     * @param {string} slotName - Slot identifier
     * @returns {Promise<void>}
     */
    async dropReplicationSlot(slotName) {
        const clean = String(slotName || '').trim();
        if (!VALID_SLOT_NAME_RE.test(clean)) {
            throw new ValidationError(
                `replication slot name "${slotName}" contains invalid characters`,
                '42602'
            );
        }

        await this._slotMutex.runExclusive(async () => {
            const slot = this.slots.get(clean);
            if (!slot) {
                throw new ValidationError(`replication slot "${clean}" does not exist`, '42704');
            }
            if (slot.active) {
                throw new ValidationError(
                    `replication slot "${clean}" is active for PID ${slot.activePid}`,
                    '55006'
                );
            }
            this.slots.delete(clean);
            await this._saveSlotsUnlocked();
        });
        await this.replicationLog.pruneSegments(this.getMinSlotRestartLsn());
    }

    /**
     * Marks a persistent physical replication slot active for a streaming `START_REPLICATION` session.
     * @param {string} slotName - Slot identifier
     * @param {number|null} activePid - Owning walsender backend PID
     * @param {bigint|null} [startLsn=null] - Initial streaming start LSN
     * @returns {Promise<Object>}
     */
    async acquireReplicationSlot(slotName, activePid, startLsn = null) {
        const clean = String(slotName || '').trim();
        return this._slotMutex.runExclusive(async () => {
            const slot = this.slots.get(clean);
            if (!slot) {
                throw new ValidationError(`replication slot "${clean}" does not exist`, '42704');
            }
            if (slot.active) {
                throw new ValidationError(
                    `replication slot "${clean}" is active for PID ${slot.activePid}`,
                    '55006'
                );
            }
            slot.active = true;
            slot.activePid = activePid ?? process.pid;
            if (startLsn !== null && startLsn !== undefined) {
                const startBig = BigInt(startLsn);
                if (slot.restartLsn === null || startBig < slot.restartLsn) {
                    slot.restartLsn = startBig;
                    await this._saveSlotsUnlocked();
                }
            }
            return slot;
        });
    }

    /**
     * Releases an active physical replication slot when the walsender session disconnects.
     * @param {string} slotName - Slot identifier
     */
    releaseReplicationSlot(slotName) {
        if (!slotName) return;
        const slot = this.slots.get(slotName);
        if (slot) {
            slot.active = false;
            slot.activePid = null;
        }
    }

    /**
     * Advances a slot's `restartLsn` monotonically from standby `'r'` status feedback,
     * persisting `REPL_SLOTS.json` and pruning obsolete WAL segments.
     * @param {string} slotName - Slot identifier
     * @param {bigint|number|string} flushLsn - Standby durable flush LSN
     * @param {boolean} [waitPersist=false] - Await durable save + prune completion before returning
     * @returns {Promise<void>}
     */
    async advanceReplicationSlot(slotName, flushLsn, waitPersist = false) {
        if (!slotName) return;
        const slot = this.slots.get(slotName);
        if (!slot) return;
        const target = BigInt(flushLsn);
        const primaryFlushed = this.getFlushedLsn();
        const bounded = target > primaryFlushed ? primaryFlushed : target;
        if (slot.restartLsn === null || bounded > slot.restartLsn) {
            slot.restartLsn = bounded;
            const p = this._scheduleSlotSaveAndPrune();
            if (waitPersist) {
                await p;
            }
        }
    }

    /**
     * Returns formatted rows for `pg_catalog.pg_replication_slots`.
     * @returns {Array<Object>}
     */
    getReplicationSlots() {
        const earliestAvailable = this.replicationLog.getEarliestAvailableLsn();
        return [...this.slots.values()].map((slot) => {
            let walStatus = 'unreserved';
            if (slot.restartLsn !== null) {
                walStatus = slot.restartLsn >= earliestAvailable ? 'reserved' : 'lost';
            }
            return {
                slot_name: slot.slotName,
                plugin: null,
                slot_type: slot.slotType,
                datoid: null,
                database: null,
                temporary: false,
                active: Boolean(slot.active),
                active_pid: slot.activePid,
                xmin: null,
                catalog_xmin: null,
                restart_lsn: slot.restartLsn !== null ? formatLsn(slot.restartLsn) : null,
                confirmed_flush_lsn: null,
                wal_status: walStatus
            };
        });
    }

    /**
     * Registers a newly connected streaming standby (`START_REPLICATION`).
     * @param {Object} info
     * @returns {Object} Mutable standby record
     */
    registerStandby({ standbyId, pid, usename, applicationName, clientAddr, clientPort = null, sentLsn = ZERO_LSN }) {
        const record = {
            standbyId,
            pid: pid ?? process.pid,
            usename: usename || 'postgres',
            applicationName: applicationName || '',
            clientAddr: clientAddr || null,
            clientPort: clientPort ?? null,
            state: 'streaming',
            sentLsn: BigInt(sentLsn),
            writeLsn: ZERO_LSN,
            flushLsn: ZERO_LSN,
            replayLsn: ZERO_LSN,
            lastStatusAtMs: this.env.clock.now(),
            backendStartMs: this.env.clock.now()
        };
        this.standbys.set(standbyId, record);
        return record;
    }

    /**
     * Updates primary's tracked progress for a standby from sent frames or `'r'` feedback.
     * @param {string} standbyId - Registered standby ID
     * @param {Object} progress - LSN updates (`sentLsn`, `writeLsn`, `flushLsn`, `replayLsn`, `state`)
     */
    updateStandbyProgress(standbyId, progress) {
        const sb = this.standbys.get(standbyId);
        if (!sb) return;
        if (progress.sentLsn !== undefined && BigInt(progress.sentLsn) > sb.sentLsn) {
            sb.sentLsn = BigInt(progress.sentLsn);
        }
        if (progress.writeLsn !== undefined && BigInt(progress.writeLsn) > sb.writeLsn) {
            sb.writeLsn = BigInt(progress.writeLsn);
        }
        if (progress.flushLsn !== undefined && BigInt(progress.flushLsn) > sb.flushLsn) {
            sb.flushLsn = BigInt(progress.flushLsn);
        }
        if (progress.replayLsn !== undefined && BigInt(progress.replayLsn) > sb.replayLsn) {
            sb.replayLsn = BigInt(progress.replayLsn);
        }
        if (progress.state) {
            sb.state = progress.state;
        }
        sb.lastStatusAtMs = this.env.clock.now();
        this._evaluateSyncWaiters();
    }

    /**
     * Removes a disconnected standby sender from tracking.
     * @param {string} standbyId
     */
    unregisterStandby(standbyId) {
        this.standbys.delete(standbyId);
    }

    /**
     * Starts or restarts the standby `WalReceiver` against `primaryConnInfo` (or `overrideConnInfo`).
     * @param {Object|null} [overrideConnInfo=null]
     * @returns {WalReceiver}
     */
    startStandbyReceiver(overrideConnInfo = null) {
        if (overrideConnInfo) {
            this.primaryConnInfo = overrideConnInfo;
        }
        if (!this.isStandby()) {
            throw new ValidationError('Cannot start WAL receiver on a primary server', '55000');
        }
        if (!this.primaryConnInfo?.host || !this.primaryConnInfo?.port) {
            throw new ValidationError('Standby primaryConnInfo requires host and port', '22023');
        }
        if (this.walReceiver) {
            return this.walReceiver;
        }
        this.walReceiver = new WalReceiver({
            replicationManager: this,
            applier: this.applier,
            connInfo: this.primaryConnInfo,
            env: this.env
        });
        this.walReceiver.start();
        return this.walReceiver;
    }

    /**
     * Stops the standby `WalReceiver` cleanly if running.
     */
    async stopStandbyReceiver() {
        if (this.walReceiver) {
            await this.walReceiver.stop();
            this.walReceiver = null;
        }
    }

    /**
     * Promotes a read-only standby replica into a writable primary on a new timeline.
     * Replays any locally flushed frames in `(replayedLsn, flushedLsn]` before finalizing
     * recovery so buffered unpersisted frames are never dropped during promotion.
     * Returns `{ promoted: false }` if already a primary, matching PostgreSQL `pg_promote()`.
     * @returns {Promise<{ promoted: boolean, timeline: number, promotedLsn: string }>}
     */
    async promote() {
        if (!this.isStandby()) {
            return {
                promoted: false,
                timeline: this.replicationLog.timeline,
                promotedLsn: formatLsn(this.replicationLog.currentLsn)
            };
        }

        await this.stopStandbyReceiver();
        await this.applier.waitIdle();
        await this.applier.replayPendingLocalFrames();

        for (const ctx of this.databaseManager.databases.values()) {
            // eslint-disable-next-line no-await-in-loop
            await ctx.txManager.finalizeRecovery();
        }

        this.replicationLog.timeline += 1;
        this.replicationLog.role = 'primary';
        this.replicationLog.primaryConnInfo = null;
        this.role = 'primary';
        this.primaryConnInfo = null;
        await this.replicationLog.saveState();

        this.emit('promoted', {
            timeline: this.replicationLog.timeline,
            promotedLsn: formatLsn(this.replicationLog.currentLsn)
        });

        return {
            promoted: true,
            timeline: this.replicationLog.timeline,
            promotedLsn: formatLsn(this.replicationLog.currentLsn)
        };
    }

    /**
     * Returns formatted rows for `pg_catalog.pg_stat_replication`.
     * @returns {Array<Object>}
     */
    getStandbyStats() {
        return [...this.standbys.values()].map((sb) => ({
            pid: sb.pid,
            usesysid: 10,
            usename: sb.usename,
            application_name: sb.applicationName,
            client_addr: sb.clientAddr,
            client_hostname: null,
            client_port: sb.clientPort ?? null,
            backend_start: new Date(sb.backendStartMs).toISOString(),
            backend_xmin: null,
            state: sb.state,
            sent_lsn: formatLsn(sb.sentLsn),
            write_lsn: formatLsn(sb.writeLsn),
            flush_lsn: formatLsn(sb.flushLsn),
            replay_lsn: formatLsn(sb.replayLsn),
            write_lag: null,
            flush_lag: null,
            replay_lag: null,
            sync_priority: this._standbyMatchesSyncConfig(sb) ? 1 : 0,
            sync_state: this._standbyMatchesSyncConfig(sb) ? 'sync' : 'async',
            reply_time: new Date(sb.lastStatusAtMs).toISOString()
        }));
    }

    /**
     * Returns formatted row(s) for `pg_catalog.pg_stat_wal_receiver`.
     * @returns {Array<Object>}
     */
    getWalReceiverStats() {
        const stats = this.walReceiver?.getStats();
        return stats ? [stats] : [];
    }

    /**
     * Closes standby receivers, flushes slot state, fails any pending sync waiters, and closes `ReplicationLog`.
     */
    async close() {
        await this.stopStandbyReceiver();
        await this.flushSlotState();
        while (this._syncWaiters.length > 0) {
            const w = this._syncWaiters.shift();
            if (w.timer) this.env.clock.clearTimeout(w.timer);
            w.reject(new Error('ReplicationManager closing'));
        }
        await this.replicationLog.close();
        this.standbys.clear();
        this.opened = false;
    }
}
