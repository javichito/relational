import { EventEmitter } from 'node:events';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { formatLsn, ZERO_LSN } from './lsn.js';
import { ReplicationLog, REPL_FRAME_KIND } from './ReplicationLog.js';
import { ReplicaApplier } from './ReplicaApplier.js';
import { WalReceiver } from './WalReceiver.js';

export const VALID_SYNC_COMMIT_MODES = new Set(['off', 'local', 'remote_write', 'on', 'remote_apply']);

/**
 * Coordinates physical WAL replication state across primary and standby roles:
 * assigns monotonic replication LSNs for UnifiedWal, Catalog, and Cluster edits on primary,
 * manages synchronous commit waiters, exposes `pg_stat_replication` / `pg_stat_wal_receiver`,
 * and orchestrates standby streaming receive (`WalReceiver` + `ReplicaApplier`) and promotion.
 */
export class ReplicationManager extends EventEmitter {
    /**
     * @param {Object} params
     * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager} params.databaseManager
     * @param {string} params.rootDataDir - Cluster root data directory
     * @param {Object} [params.config={}] - Replication configuration (`role`, `primaryConnInfo`, `synchronousCommit`, `synchronousStandbyNames`, `syncTimeoutMs`, `walGroupCommit`)
     */
    constructor({ databaseManager, rootDataDir, config = {} }) {
        super();
        this.databaseManager = databaseManager;
        this.rootDataDir = rootDataDir;
        this.config = config;

        this.replicationLog = new ReplicationLog(rootDataDir, {
            groupCommitDelayMs: config.walGroupCommit?.delayMs ?? 0,
            groupCommitMaxBatchSize: config.walGroupCommit?.maxBatchSize ?? 64
        });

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
            replicationLog: this.replicationLog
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
     * Opens the underlying `ReplicationLog`, reconciles persisted role/config state,
     * and initiates `WalReceiver` if configured as a standby with `primaryConnInfo`.
     */
    async open() {
        if (this.opened) {
            return;
        }
        await this.replicationLog.open();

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
        await this.replicationLog.saveState();

        this.opened = true;
        if (this.role === 'standby' && this.primaryConnInfo?.host) {
            this.startStandbyReceiver();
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
                waiter.timer = setTimeout(() => {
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
                if (w.timer) clearTimeout(w.timer);
                w.resolve();
            }
        }
    }

    /**
     * Registers a newly connected streaming standby (`START_REPLICATION`).
     * @param {Object} info
     * @returns {Object} Mutable standby record
     */
    registerStandby({ standbyId, pid, usename, applicationName, clientAddr, sentLsn = ZERO_LSN }) {
        const record = {
            standbyId,
            pid: pid ?? process.pid,
            usename: usename || 'postgres',
            applicationName: applicationName || '',
            clientAddr: clientAddr || null,
            state: 'streaming',
            sentLsn: BigInt(sentLsn),
            writeLsn: ZERO_LSN,
            flushLsn: ZERO_LSN,
            replayLsn: ZERO_LSN,
            lastStatusAtMs: Date.now(),
            backendStartMs: Date.now()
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
        sb.lastStatusAtMs = Date.now();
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
            connInfo: this.primaryConnInfo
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
            client_port: null,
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
     * Closes standby receivers, fails any pending sync waiters, and closes `ReplicationLog`.
     */
    async close() {
        await this.stopStandbyReceiver();
        while (this._syncWaiters.length > 0) {
            const w = this._syncWaiters.shift();
            if (w.timer) clearTimeout(w.timer);
            w.reject(new Error('ReplicationManager closing'));
        }
        await this.replicationLog.close();
        this.standbys.clear();
        this.opened = false;
    }
}
