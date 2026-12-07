import Mutex from '../../utils/Mutex.js';
import { defaultRealEnv } from '../../utils/env/index.js';
import { REPL_FRAME_KIND } from './ReplicationLog.js';
import { ZERO_LSN } from './lsn.js';

/**
 * Applies decoded primary replication frames sequentially on a standby instance,
 * persisting each frame to the standby's local `ReplicationLog` before mutating
 * LSM, Catalog, Cluster, and MVCC visibility state in strict LSN order.
 */
export class ReplicaApplier {
    /**
     * @param {Object} params
     * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager} params.databaseManager
     * @param {import('./ReplicationLog.js').ReplicationLog} params.replicationLog
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [params.env]
     */
    constructor({ databaseManager, replicationLog, env = null }) {
        this.databaseManager = databaseManager;
        this.replicationLog = replicationLog;
        this.env = env || databaseManager?.env || replicationLog?.env || defaultRealEnv;
        this._applyMutex = new Mutex();
        this.appliedCount = 0;
        this.lastAppliedAtMs = null;
    }

    /**
     * Applies a single raw replication frame received from the primary idempotently.
     * Persists the frame to standby `repl.log` first so crash recovery never skips synced WAL.
     * @param {Buffer} rawFrame - CRC32-protected binary frame sent over XLogData
     * @returns {Promise<{ skipped: boolean, lsn: bigint, flushedLsn: bigint, replayedLsn: bigint }>}
     */
    async applyRawFrame(rawFrame) {
        return this._applyMutex.runExclusive(async () => {
            const decoded = await this.replicationLog.appendRawFrame(rawFrame);

            if (decoded.lsn <= this.replicationLog.replayedLsn) {
                return {
                    skipped: true,
                    lsn: decoded.lsn,
                    flushedLsn: this.replicationLog.flushedLsn,
                    replayedLsn: this.replicationLog.replayedLsn
                };
            }

            await this._applyDecodedFrame(decoded);

            this.replicationLog.replayedLsn = decoded.lsn;
            this.appliedCount += 1;
            this.lastAppliedAtMs = this.env.clock.now();
            if ((this.appliedCount & 31) === 0) {
                await this.replicationLog.saveState();
            }

            return {
                skipped: false,
                lsn: decoded.lsn,
                flushedLsn: this.replicationLog.flushedLsn,
                replayedLsn: this.replicationLog.replayedLsn
            };
        });
    }

    /**
     * Waits for any currently queued applier work to drain cleanly (used during `PROMOTE`).
     * @returns {Promise<void>}
     */
    async waitIdle() {
        await this._applyMutex.runExclusive(async () => {});
    }

    /**
     * Replays any locally flushed frames in `(replayedLsn, flushedLsn]` from `ReplicationLog`
     * so unpersisted `replayedLsn` checkpoints never drop frames across crash recovery or `promote()`.
     * @returns {Promise<number>} Number of locally recovered frames replayed
     */
    async replayPendingLocalFrames() {
        return this._applyMutex.runExclusive(async () => {
            await this.replicationLog.flushPending();
            if (this.replicationLog.flushedLsn <= this.replicationLog.replayedLsn) {
                return 0;
            }
            let replayed = 0;
            for await (const frame of this.replicationLog.readFrom(this.replicationLog.replayedLsn)) {
                if (frame.lsn <= this.replicationLog.replayedLsn) {
                    continue;
                }
                await this._applyDecodedFrame(frame);
                this.replicationLog.replayedLsn = frame.lsn;
                this.appliedCount += 1;
                this.lastAppliedAtMs = this.env.clock.now();
                replayed += 1;
            }
            if (replayed > 0) {
                await this.replicationLog.saveState();
            }
            return replayed;
        });
    }

    /**
     * Dispatches a decoded frame to cluster manifest, database catalog, LSM, or MVCC state.
     * @param {Object} frame - Decoded replication frame
     * @private
     */
    async _applyDecodedFrame(frame) {
        const { kind, payload } = frame;

        switch (kind) {
            case REPL_FRAME_KIND.CLUSTER_EDIT: {
                await this.databaseManager.applyClusterEditFromReplication(payload.edit, frame.lsn);
                break;
            }
            case REPL_FRAME_KIND.CATALOG_EDIT: {
                await this._applyCatalogEdit(payload.dbName, payload.edit, frame);
                break;
            }
            case REPL_FRAME_KIND.WAL_BATCH: {
                await this._applyWalBatch(payload.dbName, payload.entriesByLsm, payload.maxCommitTs);
                break;
            }
            case REPL_FRAME_KIND.COMMIT_TS: {
                const ctx = this.databaseManager.getDatabase(payload.dbName);
                if (ctx && payload.commitTs > 0) {
                    ctx.txManager.observeReplayedTs(payload.commitTs);
                    ctx.txManager.publishCommitTs(payload.commitTs);
                }
                break;
            }
            default:
                throw new Error(`ReplicaApplier: unknown replication frame kind ${kind}`);
        }
    }

    /**
     * Applies a replicated database-local `MANIFEST` edit and synchronizes secondary index LSMs.
     * @param {string} dbName - Target database name
     * @param {Object} edit - Catalog manifest edit object
     * @param {Object} [frame=null] - Enclosing replication frame metadata
     * @private
     */
    async _applyCatalogEdit(dbName, edit, frame = null) {
        const ctx = this.databaseManager.getDatabase(dbName);
        if (!ctx) {
            throw new Error(`ReplicaApplier: database "${dbName}" not found for catalog edit ${edit?.type}`);
        }

        if (edit.type === 'CREATE_INDEX') {
            const schemaName = edit.schema ?? edit.index?.schema ?? 'public';
            const qualifiedName = `${schemaName}.${edit.index.name}`;
            if (!ctx.indexManager.getIndex(edit.index.name, schemaName)) {
                const table = ctx.catalog.resolveTable(schemaName, edit.index.tableName);
                if (table) {
                    const readTs = ctx.txManager.lastCommittedTs;
                    const commitTs = Number.isSafeInteger(edit.commitTs) && edit.commitTs > 0
                        ? edit.commitTs
                        : (Number.isSafeInteger(frame?.commitTs) && frame.commitTs > 0
                            ? frame.commitTs
                            : await ctx.txManager.allocateCommitTs());
                    const createdIndex = await ctx.indexManager.createIndex(
                        { ...edit.index, schema: schemaName },
                        table,
                        ctx.lsm,
                        { readTs, commitTs }
                    );
                    ctx.unifiedWal.register(`idx:${qualifiedName}`, createdIndex.lsm);
                    if (commitTs > 0) {
                        ctx.txManager.observeReplayedTs(commitTs);
                        ctx.txManager.publishCommitTs(commitTs);
                    }
                }
            }
        } else if (edit.type === 'DROP_INDEX') {
            const schemaName = edit.schema ?? 'public';
            ctx.unifiedWal.unregister(`idx:${schemaName}.${edit.name}`);
            await ctx.indexManager.dropIndex(edit.name, true, schemaName);
        } else if (edit.type === 'DROP_TABLE') {
            const schemaName = edit.schema ?? 'public';
            const table = ctx.catalog.resolveTable(schemaName, edit.name);
            if (table) {
                for (const idx of ctx.catalog.getIndexesForTable(edit.name, schemaName)) {
                    ctx.unifiedWal.unregister(`idx:${schemaName}.${idx.name}`);
                    // eslint-disable-next-line no-await-in-loop
                    await ctx.indexManager.dropIndex(idx.name, true, schemaName);
                }
            }
        } else if (edit.type === 'DROP_SCHEMA') {
            const schema = ctx.catalog.getSchema(edit.name);
            if (schema) {
                for (const table of schema.tables.values()) {
                    for (const idxName of table.indexes.keys()) {
                        ctx.unifiedWal.unregister(`idx:${edit.name}.${idxName}`);
                        // eslint-disable-next-line no-await-in-loop
                        await ctx.indexManager.dropIndex(idxName, true, edit.name);
                    }
                }
            }
        } else if (edit.type === 'ALTER_RENAME_TABLE') {
            const schemaName = edit.schema ?? 'public';
            ctx.indexManager.renameTable(schemaName, edit.oldName, edit.newName);
        } else if (edit.type === 'ALTER_RENAME_COLUMN') {
            const schemaName = edit.schema ?? 'public';
            ctx.indexManager.renameColumn(schemaName, edit.name, edit.oldColumnName, edit.newColumnName);
        }

        await ctx.catalog.applyReplicatedEdit(edit, frame?.lsn ?? null);
    }

    /**
     * Applies a replicated multi-LSM MVCC batch and advances standby commit visibility atomically.
     * @param {string} dbName - Target database name
     * @param {Array<[string, Array]>} entriesByLsm - Pairs of `[lsmName, entries]`
     * @param {number} maxCommitTs - Highest commit timestamp in the batch
     * @private
     */
    async _applyWalBatch(dbName, entriesByLsm, maxCommitTs) {
        const ctx = this.databaseManager.getDatabase(dbName);
        if (!ctx) {
            throw new Error(`ReplicaApplier: database "${dbName}" not found for WAL batch`);
        }

        const lsmBatches = new Map();
        for (const [lsmName, entries] of entriesByLsm || []) {
            if (!ctx.unifiedWal.lsmRegistry.has(lsmName) && lsmName.startsWith('idx:')) {
                const qualified = lsmName.slice(4);
                const dotIdx = qualified.indexOf('.');
                const schemaName = dotIdx !== -1 ? qualified.slice(0, dotIdx) : 'public';
                const idxName = dotIdx !== -1 ? qualified.slice(dotIdx + 1) : qualified;
                const existingIdx = ctx.indexManager.getIndex(idxName, schemaName);
                if (existingIdx) {
                    ctx.unifiedWal.register(lsmName, existingIdx.lsm);
                }
            }
            if (ctx.unifiedWal.lsmRegistry.has(lsmName)) {
                lsmBatches.set(lsmName, entries);
            }
        }

        if (lsmBatches.size > 0) {
            await ctx.unifiedWal.multiLSMBatch(lsmBatches, { skipReplication: true });
        }

        if (Number.isSafeInteger(maxCommitTs) && maxCommitTs > ZERO_LSN) {
            ctx.txManager.observeReplayedTs(maxCommitTs);
            ctx.txManager.publishCommitTs(maxCommitTs);
        }
    }
}
