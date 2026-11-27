import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { createBackup, BACKUP_META_FILENAME } from '../../storage/lsm/BackupManager.js';
import { formatLsn, parseLsn, ZERO_LSN } from '../../storage/replication/lsn.js';
import { MessageBuilder } from './MessageBuilder.js';

const PG_EPOCH_OFFSET_US = 946684800000000n;
const BACKUP_CHUNK_BYTES = 256 * 1024;
const KEEPALIVE_INTERVAL_MS = 5000;

/**
 * Returns the current wall-clock time encoded as microseconds since PostgreSQL's 2000-01-01 epoch.
 * @returns {bigint}
 */
function nowPgMicros() {
    return (BigInt(Date.now()) * 1000n) + PG_EPOCH_OFFSET_US;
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
        clientAddr = null
    }) {
        this.socket = socket;
        this.databaseManager = databaseManager;
        this.writeWithBackpressure = writeWithBackpressure;
        this.backendPid = backendPid;
        this.usename = usename || 'postgres';
        this.applicationName = applicationName || 'standby';
        this.clientAddr = clientAddr;

        this.standbyId = crypto.randomUUID();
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
        if (/^IDENTIFY_SYSTEM\b/i.test(sql)) {
            await this._handleIdentifySystem();
            return;
        }
        if (/^BASE_BACKUP\b/i.test(sql)) {
            await this._handleBaseBackup();
            return;
        }
        const startMatch = /^START_REPLICATION(?:\s+SLOT\s+\S+)?\s+PHYSICAL\s+(\S+)(?:\s+TIMELINE\s+(\d+))?/i.exec(sql);
        if (startMatch) {
            const requestedLsn = parseLsn(startMatch[1]);
            await this._handleStartReplication(requestedLsn);
            return;
        }

        if (this.socket && !this.socket.destroyed) {
            await this.writeWithBackpressure(
                this.socket,
                MessageBuilder.errorResponse('ERROR', '42601', `unsupported replication command: "${sql}"`)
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
            if (replyRequested) {
                this._enqueueSend(() => this._writeKeepalive(false));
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
     * Stops active WAL streaming, detaches `ReplicationLog` listeners, and unregisters standby telemetry.
     */
    stop() {
        this.stopped = true;
        this.streaming = false;
        if (this._keepaliveTimer) {
            clearInterval(this._keepaliveTimer);
            this._keepaliveTimer = null;
        }
        if (this._unsubscribe) {
            this._unsubscribe();
            this._unsubscribe = null;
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

    async _handleBaseBackup() {
        const replMgr = this.databaseManager.replicationManager;
        const tmpDir = path.join(
            os.tmpdir(),
            `rel_repl_backup_${Date.now()}_${crypto.randomUUID()}`
        );

        try {
            // Capture start LSN before snapshotting databases so any concurrent commit landing
            // during hot backup is guaranteed to be included when START_REPLICATION resumes here.
            await replMgr.replicationLog.flushPending();
            const startLsn = replMgr.getFlushedLsn();
            const timeline = replMgr.getTimeline();

            await createBackup(this.databaseManager, tmpDir, { scope: 'cluster', overwrite: true });
            const metaRaw = await fs.readFile(path.join(tmpDir, BACKUP_META_FILENAME), 'utf8');
            const backupMeta = JSON.parse(metaRaw);

            const fields = [
                { name: 'lsn', typeOid: 25, typeLen: -1, typeMod: -1 },
                { name: 'timeline', typeOid: 23, typeLen: 4, typeMod: -1 }
            ];
            await this.writeWithBackpressure(this.socket, Buffer.concat([
                MessageBuilder.rowDescription(fields),
                MessageBuilder.dataRow([formatLsn(startLsn), String(timeline)]),
                MessageBuilder.copyOutResponse(1, 1)
            ]));

            for (const fileEntry of backupMeta.files || []) {
                const pathBuf = Buffer.from(fileEntry.path, 'utf8');
                const hdr = Buffer.allocUnsafe(1 + 2 + pathBuf.length + 8 + 64);
                hdr.writeUInt8(1, 0);
                hdr.writeUInt16BE(pathBuf.length, 1);
                pathBuf.copy(hdr, 3);
                hdr.writeBigUInt64BE(BigInt(fileEntry.sizeBytes), 3 + pathBuf.length);
                Buffer.from(fileEntry.sha256, 'utf8').copy(hdr, 11 + pathBuf.length);
                // eslint-disable-next-line no-await-in-loop
                await this.writeWithBackpressure(this.socket, MessageBuilder.copyData(hdr));

                const fullPath = path.join(tmpDir, ...fileEntry.path.split('/'));
                // eslint-disable-next-line no-await-in-loop
                const fh = await fs.open(fullPath, 'r');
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
                    // eslint-disable-next-line no-await-in-loop
                    await fh.close();
                }
            }

            await this.writeWithBackpressure(this.socket, Buffer.concat([
                MessageBuilder.copyDone(),
                MessageBuilder.commandComplete('SELECT'),
                MessageBuilder.readyForQuery('I')
            ]));
        } finally {
            await fs.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
        }
    }

    async _handleStartReplication(startLsn) {
        const replMgr = this.databaseManager.replicationManager;
        const replLog = replMgr.replicationLog;

        await this.writeWithBackpressure(this.socket, MessageBuilder.copyBothResponse(0, 0));

        this.streaming = true;
        this._lastSentLsn = startLsn;
        replMgr.registerStandby({
            standbyId: this.standbyId,
            pid: this.backendPid,
            usename: this.usename,
            applicationName: this.applicationName,
            clientAddr: this.clientAddr,
            sentLsn: startLsn
        });

        let catchingUp = true;
        const bufferedLive = [];
        // Subscribe BEFORE historical read so concurrent primary commits between catch-up and live handoff cannot drop.
        this._unsubscribe = replLog.subscribe((frameMeta) => {
            if (this.stopped || !this.streaming) return;
            if (catchingUp) {
                bufferedLive.push(frameMeta);
            } else {
                this._enqueueSend(() => this._sendXLogFrame(frameMeta));
            }
        });

        try {
            for await (const histFrame of replLog.readFrom(startLsn)) {
                if (this.stopped || !this.streaming) return;
                await this._enqueueSend(() => this._sendXLogFrame(histFrame));
            }
            catchingUp = false;
            for (const queuedFrame of bufferedLive) {
                if (this.stopped || !this.streaming) return;
                // eslint-disable-next-line no-await-in-loop
                await this._enqueueSend(() => this._sendXLogFrame(queuedFrame));
            }
        } catch (err) {
            if (!this.stopped) {
                console.error('ReplicationHandler catch-up error:', err.message);
            }
            this.stop();
            return;
        }

        if (this.stopped || !this.streaming) {
            return;
        }

        this._keepaliveTimer = setInterval(() => {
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
        msg.writeBigInt64BE(nowPgMicros(), 17);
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
        msg.writeBigInt64BE(nowPgMicros(), 9);
        msg.writeUInt8(replyRequested ? 1 : 0, 17);
        await this.writeWithBackpressure(this.socket, MessageBuilder.copyData(msg));
    }
}
