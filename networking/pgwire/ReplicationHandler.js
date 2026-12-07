import crypto from 'node:crypto';
import {
    buildLsmSnapshotManifestBuffer,
    captureDatabaseSnapshot,
    readOptionalFileBuffer,
    releaseDatabasePins
} from '../../storage/lsm/BackupManager.js';
import { formatBlobFilename } from '../../storage/lsm/BlobFile.js';
import { UNIFIED_WAL_FILENAME } from '../../storage/lsm/UnifiedWal.js';
import { formatSstFilename } from '../../storage/lsm/VersionSet.js';
import { computeFileSha256 } from '../../storage/lsm/WalArchive.js';
import { TX_EPOCH_FILENAME } from '../../execution-engine/TransactionManager.js';
import { formatLsn, parseLsn, ZERO_LSN } from '../../storage/replication/lsn.js';
import { getLogger } from '../../utils/Logger.js';
import { defaultRealEnv } from '../../utils/env/index.js';
import { MessageBuilder } from './MessageBuilder.js';

const PG_EPOCH_OFFSET_US = 946684800000000n;
const BACKUP_CHUNK_BYTES = 256 * 1024;
const KEEPALIVE_INTERVAL_MS = 5000;
export const DEFAULT_MAX_CATCHUP_BUFFER_FRAMES = 4096;
export const DEFAULT_MAX_CATCHUP_BUFFER_BYTES = 64 * 1024 * 1024;

/**
 * Strips optional surrounding double quotes from a PostgreSQL replication identifier.
 * @param {string} rawIdent
 * @returns {string}
 */
function unquoteIdent(rawIdent) {
    const trimmed = String(rawIdent || '').trim();
    if (trimmed.length >= 2 && trimmed.startsWith('"') && trimmed.endsWith('"')) {
        return trimmed.slice(1, -1).replace(/""/g, '"');
    }
    return trimmed;
}

/**
 * Returns the current wall-clock time encoded as microseconds since PostgreSQL's 2000-01-01 epoch.
 * @returns {bigint}
 */
function nowPgMicros(env = defaultRealEnv) {
    return (BigInt(env.clock.now()) * 1000n) + PG_EPOCH_OFFSET_US;
}

/**
 * Handles PostgreSQL physical streaming replication protocol commands (`IDENTIFY_SYSTEM`,
 * `BASE_BACKUP`, `START_REPLICATION ... PHYSICAL ...`) on a `replication=true` PgWire connection.
 */
export class ReplicationHandler {
    /**
     * @param {Object} params
     * @param {import('net').Socket} params.socket - Client socket
     * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager} params.databaseManager
     * @param {(socket: import('net').Socket, buf: Buffer) => Promise<void>} params.writeWithBackpressure
     * @param {number|null} [params.backendPid=null]
     * @param {string} [params.usename='postgres']
     * @param {string} [params.applicationName='standby']
     * @param {string|null} [params.clientAddr=null]
     */
    constructor({
        socket,
        databaseManager,
        writeWithBackpressure,
        backendPid = null,
        usename = 'postgres',
        applicationName = 'standby',
        clientAddr = null,
        maxCatchupBufferFrames = DEFAULT_MAX_CATCHUP_BUFFER_FRAMES,
        maxCatchupBufferBytes = DEFAULT_MAX_CATCHUP_BUFFER_BYTES
    }) {
        this.socket = socket;
        this.databaseManager = databaseManager;
        this.env = databaseManager?.env || defaultRealEnv;
        this.writeWithBackpressure = writeWithBackpressure;
        this.backendPid = backendPid;
        this.usename = usename || 'postgres';
        this.applicationName = applicationName || 'standby';
        this.clientAddr = clientAddr;
        this.maxCatchupBufferFrames = maxCatchupBufferFrames;
        this.maxCatchupBufferBytes = maxCatchupBufferBytes;
        this.logger = getLogger().child({ component: 'replication' });

        this.standbyId = this.env.rng.randomUUID();
        this.slotName = null;
        this.clientPort = socket?.remotePort ?? null;
        this.streaming = false;
        this.stopped = false;
        this._unsubscribe = null;
        this._keepaliveTimer = null;
        this._sendQueue = Promise.resolve();
        this._lastSentLsn = ZERO_LSN;
    }

    /**
     * Executes a single replication command received as a Simple Query (`'Q'`) message.
     * @param {string} rawSql - Replication command string
     */
    async handleQuery(rawSql) {
        const sql = String(rawSql || '').trim().replace(/;+\s*$/, '');
        try {
            if (/^IDENTIFY_SYSTEM\b/i.test(sql)) {
                await this._handleIdentifySystem();
                return;
            }
            if (/^BASE_BACKUP\b/i.test(sql)) {
                await this._handleBaseBackup();
                return;
            }
            const createSlotMatch = /^CREATE_REPLICATION_SLOT\s+("?[a-zA-Z0-9_]+"?)\s+PHYSICAL(?:\s+\(?\s*(RESERVE_WAL)\s*\)?)?$/i.exec(sql);
            if (createSlotMatch) {
                await this._handleCreateReplicationSlot(unquoteIdent(createSlotMatch[1]), Boolean(createSlotMatch[2]));
                return;
            }
            const dropSlotMatch = /^DROP_REPLICATION_SLOT\s+("?[a-zA-Z0-9_]+"?)(?:\s+WAIT)?$/i.exec(sql);
            if (dropSlotMatch) {
                await this._handleDropReplicationSlot(unquoteIdent(dropSlotMatch[1]));
                return;
            }
            const startMatch = /^START_REPLICATION(?:\s+SLOT\s+("?[a-zA-Z0-9_]+"?))?\s+PHYSICAL\s+(\S+)(?:\s+TIMELINE\s+(\S+))?$/i.exec(sql);
            if (startMatch) {
                const slotName = startMatch[1] ? unquoteIdent(startMatch[1]) : null;
                const requestedLsn = parseLsn(startMatch[2]);
                let requestedTimeline = null;
                if (startMatch[3] !== undefined) {
                    if (!/^\d+$/.test(startMatch[3]) || Number(startMatch[3]) < 1 || !Number.isSafeInteger(Number(startMatch[3]))) {
                        await this._sendError('42601', `invalid TIMELINE "${startMatch[3]}" in START_REPLICATION`);
                        return;
                    }
                    requestedTimeline = Number(startMatch[3]);
                }
                await this._handleStartReplication(requestedLsn, slotName, requestedTimeline);
                return;
            }

            await this._sendError('42601', `unsupported replication command: "${sql}"`);
        } catch (err) {
            await this._sendError(err.sqlState || err.code || 'XX000', err.message);
        }
    }

    async _sendError(sqlState, message) {
        if (this.socket && !this.socket.destroyed) {
            await this.writeWithBackpressure(
                this.socket,
                MessageBuilder.errorResponse('ERROR', sqlState, message)
            );
            await this.writeWithBackpressure(this.socket, MessageBuilder.readyForQuery('I'));
        }
    }

    /**
     * Processes inbound `'d'` (StandbyStatusUpdate `'r'`) or `'c'` (`CopyDone`) messages
     * while `CopyBoth` WAL streaming is active.
     * @param {string} type - Wire frame type character
     * @param {Buffer} payload - Wire frame payload bytes
     */
    handleCopyMessage(type, payload) {
        if (!this.streaming || this.stopped) {
            return;
        }
        const replMgr = this.databaseManager?.replicationManager;
        if (!replMgr) {
            return;
        }

        if (type === 'd' && payload.length >= 34 && payload[0] === 0x72) {
            const writeLsn = payload.readBigUInt64BE(1);
            const flushLsn = payload.readBigUInt64BE(9);
            const replayLsn = payload.readBigUInt64BE(17);
            const replyRequested = payload.readUInt8(33) === 1;
            replMgr.updateStandbyProgress(this.standbyId, {
                writeLsn,
                flushLsn,
                replayLsn,
                state: 'streaming'
            });
            let slotPromise = null;
            if (this.slotName) {
                slotPromise = replMgr.advanceReplicationSlot(this.slotName, flushLsn, replyRequested);
            }
            if (replyRequested) {
                this._enqueueSend(async () => {
                    if (slotPromise) {
                        await slotPromise;
                    }
                    await this._writeKeepalive(false);
                });
            }
            return;
        }

        if (type === 'c') {
            this.stop();
            if (this.socket && !this.socket.destroyed) {
                this._enqueueSend(async () => {
                    await this.writeWithBackpressure(this.socket, MessageBuilder.copyDone());
                    await this.writeWithBackpressure(this.socket, MessageBuilder.commandComplete('COPY 0'));
                    await this.writeWithBackpressure(this.socket, MessageBuilder.readyForQuery('I'));
                });
            }
        }
    }

    /**
     * Stops active WAL streaming, detaches `ReplicationLog` listeners, releases any acquired
     * replication slot, and unregisters standby telemetry.
     */
    stop() {
        this.stopped = true;
        this.streaming = false;
        if (this._keepaliveTimer) {
            this.env.clock.clearInterval(this._keepaliveTimer);
            this._keepaliveTimer = null;
        }
        if (this._unsubscribe) {
            this._unsubscribe();
            this._unsubscribe = null;
        }
        if (this.slotName) {
            this.databaseManager?.replicationManager?.releaseReplicationSlot(this.slotName);
            this.slotName = null;
        }
        this.databaseManager?.replicationManager?.unregisterStandby(this.standbyId);
    }

    async _handleIdentifySystem() {
        const replMgr = this.databaseManager.replicationManager;
        const fields = [
            { name: 'systemid', typeOid: 25, typeLen: -1, typeMod: -1 },
            { name: 'timeline', typeOid: 23, typeLen: 4, typeMod: -1 },
            { name: 'xlogpos', typeOid: 25, typeLen: -1, typeMod: -1 },
            { name: 'dbname', typeOid: 25, typeLen: -1, typeMod: -1 }
        ];
        const row = [
            replMgr.getSystemId(),
            String(replMgr.getTimeline()),
            formatLsn(replMgr.getFlushedLsn()),
            null
        ];
        await this.writeWithBackpressure(this.socket, Buffer.concat([
            MessageBuilder.rowDescription(fields),
            MessageBuilder.dataRow(row),
            MessageBuilder.commandComplete('SELECT'),
            MessageBuilder.readyForQuery('I')
        ]));
    }

    async _handleCreateReplicationSlot(slotName, reserveWal) {
        const replMgr = this.databaseManager.replicationManager;
        const result = await replMgr.createReplicationSlot(slotName, { reserveWal });
        const fields = [
            { name: 'slot_name', typeOid: 25, typeLen: -1, typeMod: -1 },
            { name: 'consistent_point', typeOid: 25, typeLen: -1, typeMod: -1 },
            { name: 'snapshot_name', typeOid: 25, typeLen: -1, typeMod: -1 },
            { name: 'output_plugin', typeOid: 25, typeLen: -1, typeMod: -1 }
        ];
        const row = [result.slotName, result.consistentPoint, null, null];
        await this.writeWithBackpressure(this.socket, Buffer.concat([
            MessageBuilder.rowDescription(fields),
            MessageBuilder.dataRow(row),
            MessageBuilder.commandComplete('SELECT'),
            MessageBuilder.readyForQuery('I')
        ]));
    }

    async _handleDropReplicationSlot(slotName) {
        const replMgr = this.databaseManager.replicationManager;
        await replMgr.dropReplicationSlot(slotName);
        await this.writeWithBackpressure(this.socket, Buffer.concat([
            MessageBuilder.commandComplete('DROP_REPLICATION_SLOT'),
            MessageBuilder.readyForQuery('I')
        ]));
    }

    async _streamBackupHeader(relPath, sizeBytes, sha256) {
        const pathBuf = Buffer.from(relPath, 'utf8');
        const hdr = Buffer.allocUnsafe(1 + 2 + pathBuf.length + 8 + 64);
        hdr.writeUInt8(1, 0);
        hdr.writeUInt16BE(pathBuf.length, 1);
        pathBuf.copy(hdr, 3);
        hdr.writeBigUInt64BE(BigInt(sizeBytes), 3 + pathBuf.length);
        Buffer.from(sha256, 'utf8').copy(hdr, 11 + pathBuf.length);
        await this.writeWithBackpressure(this.socket, MessageBuilder.copyData(hdr));
    }

    async _streamBackupBuffer(relPath, buf) {
        const sha256 = crypto.createHash('sha256').update(buf).digest('hex');
        await this._streamBackupHeader(relPath, buf.length, sha256);
        for (let off = 0; off < buf.length; off += BACKUP_CHUNK_BYTES) {
            const end = Math.min(buf.length, off + BACKUP_CHUNK_BYTES);
            const chunkLen = end - off;
            const chunkFrame = Buffer.allocUnsafe(1 + chunkLen);
            chunkFrame.writeUInt8(2, 0);
            buf.copy(chunkFrame, 1, off, end);
            // eslint-disable-next-line no-await-in-loop
            await this.writeWithBackpressure(this.socket, MessageBuilder.copyData(chunkFrame));
        }
    }

    async _streamBackupFile(relPath, filePath) {
        const { sha256, sizeBytes } = await computeFileSha256(filePath, this.env);
        await this._streamBackupHeader(relPath, sizeBytes, sha256);
        const fh = await this.env.fs.open(filePath, 'r');
        try {
            const readBuf = Buffer.allocUnsafe(BACKUP_CHUNK_BYTES);
            let pos = 0;
            while (true) {
                // eslint-disable-next-line no-await-in-loop
                const { bytesRead } = await fh.read(readBuf, 0, BACKUP_CHUNK_BYTES, pos);
                if (bytesRead <= 0) break;
                pos += bytesRead;
                const chunkFrame = Buffer.allocUnsafe(1 + bytesRead);
                chunkFrame.writeUInt8(2, 0);
                readBuf.copy(chunkFrame, 1, 0, bytesRead);
                // eslint-disable-next-line no-await-in-loop
                await this.writeWithBackpressure(this.socket, MessageBuilder.copyData(chunkFrame));
            }
        } finally {
            await fh.close();
        }
    }

    async _streamPinnedLsm(relPrefix, pin) {
        await this._streamBackupBuffer(`${relPrefix}LSM_MANIFEST`, buildLsmSnapshotManifestBuffer(pin));
        for (const sst of pin.sstables) {
            // eslint-disable-next-line no-await-in-loop
            await this._streamBackupFile(`${relPrefix}${formatSstFilename(sst.id)}`, sst.filePath);
        }
        for (const blob of pin.blobSnapshot.values()) {
            // eslint-disable-next-line no-await-in-loop
            await this._streamBackupFile(`${relPrefix}${formatBlobFilename(blob.id)}`, blob.filePath);
        }
    }

    async _handleBaseBackup() {
        const replMgr = this.databaseManager.replicationManager;
        const dbSnapshots = [];

        try {
            // Phase 1: Flush catalog stats and checkpoint WALs outside commit locks before pinning.
            const initialDbNames = this.databaseManager.listDatabases();
            for (const dbName of initialDbNames) {
                const ctx = this.databaseManager.getDatabase(dbName);
                if (!ctx) continue;
                // eslint-disable-next-line no-await-in-loop
                await ctx.catalog.flushStats();
                // eslint-disable-next-line no-await-in-loop
                await ctx.unifiedWal.checkpointAll();
            }

            // Phase 2: Capture consistent start LSN, database list, cluster manifest, and ref-counted LSM pins
            // without copying files into a temporary directory on disk.
            let startLsn = ZERO_LSN;
            let timeline = 1;
            let dbNames = [];
            let clusterManifestBytes = null;
            await this.databaseManager._ddlMutex.runExclusive(async () => {
                await replMgr.replicationLog.flushPending();
                startLsn = replMgr.getFlushedLsn();
                timeline = replMgr.getTimeline();
                dbNames = this.databaseManager.listDatabases();
                clusterManifestBytes = await this.databaseManager._manifestMutex.runExclusive(async () => {
                    return await readOptionalFileBuffer(this.databaseManager.manifestPath, this.env);
                });

                for (const dbName of dbNames) {
                    const ctx = this.databaseManager.getDatabase(dbName);
                    if (!ctx) continue;
                    if (!initialDbNames.includes(dbName)) {
                        // eslint-disable-next-line no-await-in-loop
                        await ctx.catalog.flushStats();
                        // eslint-disable-next-line no-await-in-loop
                        await ctx.unifiedWal.checkpointAll();
                    }
                    // eslint-disable-next-line no-await-in-loop
                    const snapshot = await captureDatabaseSnapshot(ctx);
                    dbSnapshots.push({ dbName, snapshot });
                }
            });

            const fields = [
                { name: 'lsn', typeOid: 25, typeLen: -1, typeMod: -1 },
                { name: 'timeline', typeOid: 23, typeLen: 4, typeMod: -1 }
            ];
            await this.writeWithBackpressure(this.socket, Buffer.concat([
                MessageBuilder.rowDescription(fields),
                MessageBuilder.dataRow([formatLsn(startLsn), String(timeline)]),
                MessageBuilder.copyOutResponse(1, 1)
            ]));

            for (const { dbName, snapshot } of dbSnapshots) {
                const relPrefix = dbName === 'relational' ? '' : `databases/${dbName}/`;
                if (snapshot.catalogManifestBytes !== null) {
                    // eslint-disable-next-line no-await-in-loop
                    await this._streamBackupBuffer(`${relPrefix}MANIFEST`, snapshot.catalogManifestBytes);
                }
                // eslint-disable-next-line no-await-in-loop
                await this._streamBackupBuffer(`${relPrefix}${TX_EPOCH_FILENAME}`, snapshot.epochBytes);
                if (snapshot.walDeltaBytes && snapshot.walDeltaBytes.length > 0) {
                    // eslint-disable-next-line no-await-in-loop
                    await this._streamBackupBuffer(`${relPrefix}${UNIFIED_WAL_FILENAME}`, snapshot.walDeltaBytes);
                }
                // eslint-disable-next-line no-await-in-loop
                await this._streamPinnedLsm(relPrefix, snapshot.primaryPin);
                for (const idxEntry of snapshot.indexPins) {
                    // eslint-disable-next-line no-await-in-loop
                    await this._streamPinnedLsm(`${relPrefix}indexes/${idxEntry.dirBasename}/`, idxEntry.pin);
                }
            }

            if (clusterManifestBytes !== null) {
                await this._streamBackupBuffer('DATABASES_MANIFEST', clusterManifestBytes);
            }

            await this.writeWithBackpressure(this.socket, Buffer.concat([
                MessageBuilder.copyDone(),
                MessageBuilder.commandComplete('SELECT'),
                MessageBuilder.readyForQuery('I')
            ]));
        } finally {
            for (const item of dbSnapshots) {
                releaseDatabasePins(item.snapshot);
            }
        }
    }

    async _handleStartReplication(startLsn, slotName = null, requestedTimeline = null) {
        const replMgr = this.databaseManager.replicationManager;
        const replLog = replMgr.replicationLog;

        const currentTimeline = replMgr.getTimeline();
        if (requestedTimeline !== null && requestedTimeline !== currentTimeline) {
            await this._sendError(
                '55000',
                `requested timeline ${requestedTimeline} does not match current timeline ${currentTimeline}`
            );
            return;
        }

        const earliestAvailable = replLog.getEarliestAvailableLsn();
        if (startLsn < earliestAvailable) {
            await this._sendError(
                '58P01',
                `requested WAL segment starting at ${formatLsn(startLsn)} has already been removed (earliest available: ${formatLsn(earliestAvailable)})`
            );
            return;
        }

        const flushedLsn = replMgr.getFlushedLsn();
        if (startLsn > flushedLsn) {
            await this._sendError(
                '58P01',
                `requested starting point ${formatLsn(startLsn)} is ahead of flushed LSN ${formatLsn(flushedLsn)}`
            );
            return;
        }

        if (slotName) {
            await replMgr.acquireReplicationSlot(slotName, this.backendPid, startLsn);
            this.slotName = slotName;
        }

        await this.writeWithBackpressure(this.socket, MessageBuilder.copyBothResponse(0, 0));

        this.streaming = true;
        this._lastSentLsn = startLsn;
        replMgr.registerStandby({
            standbyId: this.standbyId,
            pid: this.backendPid,
            usename: this.usename,
            applicationName: this.applicationName,
            clientAddr: this.clientAddr,
            clientPort: this.clientPort,
            sentLsn: startLsn
        });

        let catchingUp = true;
        const bufferedLive = [];
        let bufferedLiveBytes = 0;
        // Subscribe BEFORE historical read so concurrent primary commits between catch-up and live handoff cannot drop.
        this._unsubscribe = replLog.subscribe((frameMeta) => {
            if (this.stopped || !this.streaming) return;
            if (catchingUp) {
                const frameBytes = frameMeta?.rawFrame?.length || 0;
                if (
                    bufferedLive.length >= this.maxCatchupBufferFrames ||
                    (bufferedLiveBytes + frameBytes) > this.maxCatchupBufferBytes
                ) {
                    this.logger.error('Replication catch-up buffer limit exceeded; closing standby stream', {
                        standby_id: this.standbyId,
                        buffered_frames: bufferedLive.length,
                        buffered_bytes: bufferedLiveBytes,
                        max_frames: this.maxCatchupBufferFrames,
                        max_bytes: this.maxCatchupBufferBytes
                    });
                    bufferedLive.length = 0;
                    bufferedLiveBytes = 0;
                    this.stop();
                    if (this.socket && !this.socket.destroyed) {
                        try {
                            this.socket.write(
                                MessageBuilder.errorResponse('ERROR', '53300', 'replication catch-up buffer exceeded maximum capacity')
                            );
                        } catch {
                            // Ignore write errors before destroying slow standby socket
                        }
                        this.socket.destroy();
                    }
                    return;
                }
                bufferedLive.push(frameMeta);
                bufferedLiveBytes += frameBytes;
            } else {
                this._enqueueSend(() => this._sendXLogFrame(frameMeta));
            }
        });

        try {
            for await (const histFrame of replLog.readFrom(startLsn)) {
                if (this.stopped || !this.streaming) return;
                await this._enqueueSend(() => this._sendXLogFrame(histFrame));
            }
            // Enqueue all buffered live frames synchronously before clearing `catchingUp`
            // so newly arriving listener frames always follow buffered frames in strict LSN order.
            for (let i = 0; i < bufferedLive.length; i++) {
                if (this.stopped || !this.streaming) {
                    bufferedLive.length = 0;
                    bufferedLiveBytes = 0;
                    return;
                }
                const queuedFrame = bufferedLive[i];
                bufferedLive[i] = null;
                this._enqueueSend(() => this._sendXLogFrame(queuedFrame));
            }
            bufferedLive.length = 0;
            bufferedLiveBytes = 0;
            catchingUp = false;
            await this._sendQueue;
        } catch (err) {
            if (!this.stopped) {
                this.logger.error('ReplicationHandler catch-up error', {
                    error: err.message,
                    standby_id: this.standbyId
                });
            }
            this.stop();
            return;
        }

        if (this.stopped || !this.streaming) {
            return;
        }

        this._keepaliveTimer = this.env.clock.setInterval(() => {
            if (this.stopped || !this.streaming || !this.socket || this.socket.destroyed) {
                return;
            }
            this._enqueueSend(() => this._writeKeepalive(false));
        }, KEEPALIVE_INTERVAL_MS);
        this._keepaliveTimer.unref?.();
    }

    _enqueueSend(fn) {
        this._sendQueue = this._sendQueue
            .then(() => {
                if (this.stopped || !this.socket || this.socket.destroyed) {
                    return null;
                }
                return fn();
            })
            .catch(() => {
                this.stop();
            });
        return this._sendQueue;
    }

    async _sendXLogFrame(frameMeta) {
        if (frameMeta.lsn <= this._lastSentLsn) {
            return;
        }
        const raw = frameMeta.rawFrame;
        const msg = Buffer.allocUnsafe(25 + raw.length);
        msg.writeUInt8(0x77, 0); // 'w'
        msg.writeBigUInt64BE(frameMeta.lsn, 1);
        msg.writeBigUInt64BE(frameMeta.lsn, 9);
        msg.writeBigInt64BE(nowPgMicros(this.env), 17);
        raw.copy(msg, 25);

        await this.writeWithBackpressure(this.socket, MessageBuilder.copyData(msg));
        this._lastSentLsn = frameMeta.lsn;
        this.databaseManager?.replicationManager?.updateStandbyProgress(this.standbyId, {
            sentLsn: frameMeta.lsn
        });
    }

    async _writeKeepalive(replyRequested) {
        const walEnd = this.databaseManager?.replicationManager?.getFlushedLsn() ?? ZERO_LSN;
        const msg = Buffer.allocUnsafe(18);
        msg.writeUInt8(0x6B, 0); // 'k'
        msg.writeBigUInt64BE(walEnd, 1);
        msg.writeBigInt64BE(nowPgMicros(this.env), 9);
        msg.writeUInt8(replyRequested ? 1 : 0, 17);
        await this.writeWithBackpressure(this.socket, MessageBuilder.copyData(msg));
    }
}
