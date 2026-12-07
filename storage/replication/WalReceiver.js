import crypto from 'node:crypto';
import path from 'node:path';
import tls from 'node:tls';
import { defaultRealEnv } from '../../utils/env/index.js';
import { formatLsn, parseLsn, ZERO_LSN } from './lsn.js';

const PG_PROTOCOL_VERSION = 196608;
// Microseconds between Unix epoch (1970-01-01) and PostgreSQL epoch (2000-01-01)
const PG_EPOCH_OFFSET_US = 946684800000000n;
const BASE_RECONNECT_MS = 200;
const MAX_RECONNECT_MS = 5000;

/**
 * Returns the current wall-clock time encoded as microseconds since PostgreSQL's 2000-01-01 epoch.
 * @returns {bigint}
 */
function nowPgMicros(env = defaultRealEnv) {
    return (BigInt(env.clock.now()) * 1000n) + PG_EPOCH_OFFSET_US;
}

/**
 * Validates and resolves a relative backup file path safely inside `stagingRoot`,
 * rejecting any path traversal attempts from an untrusted network peer.
 * @param {string} stagingRoot - Base temporary directory
 * @param {string} relPosixPath - POSIX relative path received during `BASE_BACKUP`
 * @returns {string}
 */
function resolveSafeStagingPath(stagingRoot, relPosixPath) {
    if (typeof relPosixPath !== 'string' || relPosixPath.length === 0 || relPosixPath.startsWith('/')) {
        throw new Error(`Invalid BASE_BACKUP relative path "${relPosixPath}"`);
    }
    const parts = relPosixPath.split('/').filter(Boolean);
    if (parts.length === 0 || parts.some(p => p === '.' || p === '..' || p.includes('\0'))) {
        throw new Error(`Unsafe BASE_BACKUP path "${relPosixPath}"`);
    }
    const target = path.resolve(stagingRoot, ...parts);
    const resolvedRoot = path.resolve(stagingRoot);
    if (!target.startsWith(`${resolvedRoot}${path.sep}`)) {
        throw new Error(`BASE_BACKUP path escaped staging root: "${relPosixPath}"`);
    }
    return target;
}

/**
 * Computes PostgreSQL SCRAM-SHA-256 `client-first-message` / `client-final-message` state
 * for authenticating a standby's replication connection against a SCRAM-enabled primary.
 */
class ScramClientAuth {
    /**
     * @param {string} password - Password secret
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [env=defaultRealEnv]
     */
    constructor(password, env = defaultRealEnv) {
        this.password = password;
        this.clientNonce = (env || defaultRealEnv).rng.randomBytes(18).toString('base64');
        this.gs2Header = 'n,,';
        this.clientFirstBare = `n=,r=${this.clientNonce}`;
        this.serverSignature = null;
        this.serverVerified = false;
    }

    /** @returns {Buffer} PgWire `SASLInitialResponse` body */
    buildInitialResponse() {
        const msg = `${this.gs2Header}${this.clientFirstBare}`;
        const mechBuf = Buffer.from('SCRAM-SHA-256\0', 'utf8');
        const msgBuf = Buffer.from(msg, 'utf8');
        const lenBuf = Buffer.allocUnsafe(4);
        lenBuf.writeInt32BE(msgBuf.length, 0);
        return Buffer.concat([mechBuf, lenBuf, msgBuf]);
    }

    /**
     * Processes `server-first-message` and builds `client-final-message`.
     * @param {string} serverFirst - `r=...,s=...,i=...` payload
     * @returns {Buffer}
     */
    buildFinalResponse(serverFirst) {
        const attrs = Object.create(null);
        for (const part of serverFirst.split(',')) {
            const idx = part.indexOf('=');
            if (idx > 0) attrs[part.slice(0, idx)] = part.slice(idx + 1);
        }
        const combinedNonce = attrs.r;
        const salt = Buffer.from(attrs.s || '', 'base64');
        const iterations = Number(attrs.i || '4096');
        if (!combinedNonce || !combinedNonce.startsWith(this.clientNonce) || salt.length === 0 || !Number.isSafeInteger(iterations) || iterations < 1) {
            throw new Error('WalReceiver: invalid SCRAM server-first-message');
        }

        const channelBinding = Buffer.from(this.gs2Header, 'utf8').toString('base64');
        const clientFinalWithoutProof = `c=${channelBinding},r=${combinedNonce}`;
        const authMessage = `${this.clientFirstBare},${serverFirst},${clientFinalWithoutProof}`;

        const saltedPassword = crypto.pbkdf2Sync(this.password, salt, iterations, 32, 'sha256');
        const clientKey = crypto.createHmac('sha256', saltedPassword).update('Client Key').digest();
        const storedKey = crypto.createHash('sha256').update(clientKey).digest();
        const clientSignature = crypto.createHmac('sha256', storedKey).update(authMessage).digest();
        const proof = Buffer.allocUnsafe(32);
        for (let i = 0; i < 32; i++) {
            proof[i] = clientKey[i] ^ clientSignature[i];
        }
        const serverKey = crypto.createHmac('sha256', saltedPassword).update('Server Key').digest();
        this.serverSignature = crypto.createHmac('sha256', serverKey).update(authMessage).digest();

        return Buffer.from(`${clientFinalWithoutProof},p=${proof.toString('base64')}`, 'utf8');
    }

    /**
     * Verifies `AuthenticationSASLFinal` (`v=<ServerSignature>`) in constant time.
     * Fails closed if the signature is missing, malformed, or does not match `this.serverSignature`.
     * @param {string} serverFinal - `v=...` payload
     */
    verifyServerFinal(serverFinal) {
        if (!this.serverSignature) {
            throw new Error('WalReceiver: SCRAM server-final-message received before server signature was derived');
        }
        const attrs = Object.create(null);
        for (const part of String(serverFinal || '').split(',')) {
            const idx = part.indexOf('=');
            if (idx > 0) attrs[part.slice(0, idx)] = part.slice(idx + 1);
        }
        if (attrs.e) {
            throw new Error(`WalReceiver: SCRAM server rejected authentication: ${attrs.e}`);
        }
        if (!attrs.v) {
            throw new Error('WalReceiver: missing server signature (v=) in SCRAM AuthenticationSASLFinal');
        }
        const providedSig = Buffer.from(attrs.v, 'base64');
        if (providedSig.length !== this.serverSignature.length || !crypto.timingSafeEqual(providedSig, this.serverSignature)) {
            throw new Error('WalReceiver: SCRAM server signature verification failed');
        }
        this.serverVerified = true;
    }
}

/**
 * PgWire replication client (`WalReceiver`) running on a standby node.
 * Connects to the primary using PostgreSQL streaming replication protocol (`replication=true`),
 * optionally bootstraps the initial data directory via `BASE_BACKUP`, then streams physical
 * WAL records over `START_REPLICATION` + `CopyBoth` and sends continuous standby feedback (`'r'`).
 */
export class WalReceiver {
    /**
     * @param {Object} params
     * @param {import('./ReplicationManager.js').ReplicationManager} params.replicationManager
     * @param {import('./ReplicaApplier.js').ReplicaApplier} params.applier
     * @param {{ host: string, port: number, user?: string, password?: string, applicationName?: string, tls?: Object|null }} params.connInfo
     * @param {import('../../utils/env/RealEnv.js').RealEnv|import('../../utils/env/SimEnv.js').SimEnv} [params.env]
     */
    constructor({ replicationManager, applier, connInfo, env = null }) {
        this.replicationManager = replicationManager;
        this.applier = applier;
        this.connInfo = connInfo;
        this.env = env || replicationManager?.env || defaultRealEnv;

        this.running = false;
        this.stopping = false;
        this.status = 'stopped';
        this.socket = null;
        this._buffer = Buffer.alloc(0);
        this._msgQueue = [];
        this._msgWaiters = [];
        this._reconnectTimer = null;
        this._wakeReconnect = null;
        this._loopPromise = null;
        this._closeError = null;
        this._senderStartTimeMs = this.env.clock.now();
        this.lastMsgReceiptTimeMs = null;
        this.receivedLsn = ZERO_LSN;
        this.writtenLsn = ZERO_LSN;
        this.flushedLsn = ZERO_LSN;
        this.replayedLsn = ZERO_LSN;
        this.lastError = null;
    }

    /**
     * Starts the background streaming replication loop. Returns immediately once initiated.
     */
    start() {
        if (this.running) {
            return;
        }
        this.stopping = false;
        this.running = true;
        this.status = 'starting';
        this._loopPromise = this._runLoop();
    }

    /**
     * Stops the WAL receiver, cancels any reconnect timer, and waits for socket cleanup.
     */
    async stop() {
        this.stopping = true;
        this.running = false;
        if (this._reconnectTimer) {
            this.env.clock.clearTimeout(this._reconnectTimer);
            this._reconnectTimer = null;
        }
        if (this._wakeReconnect) {
            this._wakeReconnect();
            this._wakeReconnect = null;
        }
        if (this.socket && !this.socket.destroyed) {
            try {
                // Polite PgWire Terminate ('X') when idle, followed by socket destruction
                const term = Buffer.alloc(5);
                term.write('X', 0);
                term.writeUInt32BE(4, 1);
                this.socket.write(term);
            } catch {
                // Ignore socket errors during shutdown
            }
            this.socket.destroy();
        }
        this._failWaiters(new Error('WalReceiver stopped'));
        if (this._loopPromise) {
            await this._loopPromise.catch(() => {});
            this._loopPromise = null;
        }
        this.status = 'stopped';
    }

    /**
     * Waits until this receiver is actively streaming and caught up to at least `targetLsn`.
     * @param {bigint|string|number} [targetLsn=0n]
     * @param {number} [timeoutMs=10000]
     * @returns {Promise<void>}
     */
    async waitForReplay(targetLsn = ZERO_LSN, timeoutMs = 10000) {
        const want = parseLsn(targetLsn);
        const deadline = this.env.clock.now() + timeoutMs;
        while (!this.stopping) {
            if (this.replicationManager.getReplayedLsn() >= want && this.status === 'streaming') {
                return;
            }
            if (this.replicationManager.getReplayedLsn() >= want && want > ZERO_LSN) {
                return;
            }
            if (this.env.clock.now() >= deadline) {
                throw new Error(
                    `Timed out waiting for standby replay to reach ${formatLsn(want)} ` +
                    `(replayed=${formatLsn(this.replicationManager.getReplayedLsn())}, status=${this.status}, lastError=${this.lastError})`
                );
            }
            // eslint-disable-next-line no-await-in-loop
            await this.env.clock.sleep(25);
        }
    }

    /**
     * Snapshot telemetry formatted for `pg_catalog.pg_stat_wal_receiver`.
     * @returns {Object|null}
     */
    getStats() {
        if (!this.running && this.status === 'stopped') {
            return null;
        }
        return {
            pid: process.pid,
            status: this.status,
            receive_start_lsn: formatLsn(this.replicationManager.replicationLog.earliestLsn),
            receive_start_tli: this.replicationManager.getTimeline(),
            written_lsn: formatLsn(this.writtenLsn),
            flushed_lsn: formatLsn(this.flushedLsn),
            received_tli: this.replicationManager.getTimeline(),
            last_msg_send_time: new Date(this._senderStartTimeMs).toISOString(),
            last_msg_receipt_time: this.lastMsgReceiptTimeMs ? new Date(this.lastMsgReceiptTimeMs).toISOString() : null,
            latest_end_lsn: formatLsn(this.receivedLsn),
            latest_end_time: this.lastMsgReceiptTimeMs ? new Date(this.lastMsgReceiptTimeMs).toISOString() : null,
            slot_name: this.connInfo.slotName || null,
            sender_host: this.connInfo.host,
            sender_port: this.connInfo.port,
            conninfo: `host=${this.connInfo.host} port=${this.connInfo.port} user=${this.connInfo.user || 'postgres'}`
        };
    }

    async _runLoop() {
        let backoffMs = BASE_RECONNECT_MS;
        while (!this.stopping && this.replicationManager.isStandby()) {
            try {
                // eslint-disable-next-line no-await-in-loop
                await this._connectAndStreamOnce();
                backoffMs = BASE_RECONNECT_MS;
            } catch (err) {
                this.lastError = err.message;
                if (this.stopping || !this.replicationManager.isStandby()) {
                    break;
                }
                this.status = 'connecting';
                // eslint-disable-next-line no-await-in-loop
                await new Promise((resolve) => {
                    this._wakeReconnect = () => {
                        this._wakeReconnect = null;
                        resolve();
                    };
                    this._reconnectTimer = this.env.clock.setTimeout(() => {
                        this._reconnectTimer = null;
                        if (this._wakeReconnect) {
                            this._wakeReconnect();
                        }
                    }, backoffMs);
                    this._reconnectTimer.unref?.();
                });
                backoffMs = Math.min(MAX_RECONNECT_MS, Math.floor(backoffMs * 2));
            }
        }
    }

    async _connectAndStreamOnce() {
        this._buffer = Buffer.alloc(0);
        this._msgQueue = [];
        this._msgWaiters = [];
        this._closeError = null;
        this.status = 'connecting';

        this.socket = await this._openSocket();
        this._attachSocketHandlers(this.socket);

        try {
            await this._performStartupAndAuth();

            const sysInfo = await this._runIdentifySystem();
            const localReplayed = this.replicationManager.getReplayedLsn();
            const primaryXlog = parseLsn(sysInfo.xlogpos);
            const primaryTimeline = Number(sysInfo.timeline) || 1;

            // Bootstrap empty/behind-baseline standby from primary using BASE_BACKUP when local
            // cluster has never replayed any WAL frame (`localReplayed === 0n`) and primary has data.
            if (localReplayed === ZERO_LSN && primaryXlog > ZERO_LSN) {
                this.status = 'catchingup';
                await this._performBaseBackup(sysInfo.systemid);
            } else if (localReplayed > ZERO_LSN) {
                if (sysInfo.systemid !== this.replicationManager.getSystemId()) {
                    throw new Error(
                        `Replication system identifier mismatch: primary=${sysInfo.systemid}, ` +
                        `standby=${this.replicationManager.getSystemId()}`
                    );
                }
                if (primaryTimeline !== this.replicationManager.getTimeline()) {
                    throw new Error(
                        `Replication timeline mismatch: primary=${primaryTimeline}, ` +
                        `standby=${this.replicationManager.getTimeline()}`
                    );
                }
            }

            if (this.connInfo.slotName && this.connInfo.createSlot) {
                await this._ensureReplicationSlot(this.connInfo.slotName);
            }

            const startLsn = this.replicationManager.getReplayedLsn();
            this.receivedLsn = startLsn;
            this.writtenLsn = startLsn;
            this.flushedLsn = this.replicationManager.getFlushedLsn();
            this.replayedLsn = startLsn;

            await this._runStreamingLoop(startLsn, this.replicationManager.getTimeline(), this.connInfo.slotName || null);
        } finally {
            if (this.socket && !this.socket.destroyed) {
                this.socket.destroy();
            }
            this.socket = null;
            this._failWaiters(new Error('Replication connection closed'));
        }
    }

    async _openSocket() {
        const port = Number(this.connInfo.port);
        const host = this.connInfo.host || '127.0.0.1';

        const rawSock = await new Promise((resolve, reject) => {
            const sock = this.env.net.connect({ host, port }, onConnect);
            function onConnect() {
                sock.off('error', onErr);
                sock.setNoDelay(true);
                resolve(sock);
            }
            function onErr(err) {
                sock.off('connect', onConnect);
                reject(err);
            }
            sock.once('error', onErr);
        });

        const tlsCfg = this.connInfo.tls;
        if (!tlsCfg || tlsCfg.mode === 'disable') {
            return rawSock;
        }

        const requireTls = tlsCfg.requireTls !== undefined
            ? Boolean(tlsCfg.requireTls)
            : (tlsCfg.mode ? ['require', 'verify-ca', 'verify-full'].includes(tlsCfg.mode) : true);

        // PostgreSQL PgWire starts as plaintext TCP and negotiates TLS via SSLRequest (80877103).
        const sslReply = await new Promise((resolve, reject) => {
            const cleanup = () => {
                rawSock.off('data', onByte);
                rawSock.off('error', onErr);
                rawSock.off('close', onClose);
            };
            const onByte = (chunk) => {
                if (!chunk || chunk.length === 0) return;
                cleanup();
                resolve(chunk);
            };
            const onErr = (err) => {
                cleanup();
                reject(err);
            };
            const onClose = () => {
                cleanup();
                reject(new Error('Primary closed socket during SSLRequest negotiation'));
            };
            rawSock.on('data', onByte);
            rawSock.once('error', onErr);
            rawSock.once('close', onClose);

            const sslReq = Buffer.allocUnsafe(8);
            sslReq.writeUInt32BE(8, 0);
            sslReq.writeUInt32BE(80877103, 4);
            rawSock.write(sslReq);
        }).catch((err) => {
            rawSock.destroy();
            throw err;
        });

        const replyChar = String.fromCharCode(sslReply[0]);
        if (replyChar === 'N') {
            if (requireTls) {
                rawSock.destroy();
                throw new Error('Primary server denied SSLRequest while replication TLS is required');
            }
            return rawSock;
        }
        if (replyChar !== 'S') {
            rawSock.destroy();
            throw new Error(`Unexpected response '${replyChar}' to PostgreSQL SSLRequest`);
        }

        return new Promise((resolve, reject) => {
            const connectOpts = {
                socket: rawSock,
                host,
                minVersion: tlsCfg.minVersion || 'TLSv1.2',
                rejectUnauthorized: tlsCfg.rejectUnauthorized ?? true
            };
            if (tlsCfg.ca !== undefined) connectOpts.ca = tlsCfg.ca;
            if (tlsCfg.cert !== undefined) connectOpts.cert = tlsCfg.cert;
            if (tlsCfg.key !== undefined) connectOpts.key = tlsCfg.key;
            if (tlsCfg.servername) {
                connectOpts.servername = tlsCfg.servername;
            } else if (!this.env.net.isIP(host)) {
                connectOpts.servername = host;
            }
            if (tlsCfg.mode === 'verify-ca' && !tlsCfg.checkServerIdentity) {
                connectOpts.checkServerIdentity = () => undefined;
            } else if (typeof tlsCfg.checkServerIdentity === 'function') {
                connectOpts.checkServerIdentity = tlsCfg.checkServerIdentity;
            }

            const tlsSock = tls.connect(connectOpts, () => {
                tlsSock.off('error', onTlsErr);
                tlsSock.setNoDelay(true);
                resolve(tlsSock);
            });
            function onTlsErr(err) {
                tlsSock.destroy();
                rawSock.destroy();
                reject(err);
            }
            tlsSock.once('error', onTlsErr);
        });
    }

    _attachSocketHandlers(socket) {
        socket.on('data', (chunk) => {
            this._buffer = Buffer.concat([this._buffer, chunk]);
            this._drainFrames();
        });
        socket.on('close', () => {
            this._failWaiters(this._closeError || new Error('Primary connection closed'));
        });
        socket.on('error', (err) => {
            this._closeError = err;
            this._failWaiters(err);
        });
    }

    _drainFrames() {
        while (this._buffer.length >= 5) {
            const type = String.fromCharCode(this._buffer[0]);
            const len = this._buffer.readInt32BE(1);
            if (len < 4 || this._buffer.length < 1 + len) {
                break;
            }
            const payload = Buffer.from(this._buffer.subarray(5, 1 + len));
            this._buffer = this._buffer.subarray(1 + len);

            const msg = { type, payload };
            if (this._msgWaiters.length > 0) {
                const waiter = this._msgWaiters.shift();
                waiter.resolve(msg);
            } else {
                this._msgQueue.push(msg);
            }
        }
    }

    _nextMessage() {
        if (this._msgQueue.length > 0) {
            return Promise.resolve(this._msgQueue.shift());
        }
        if (!this.socket || this.socket.destroyed) {
            return Promise.reject(this._closeError || new Error('Replication socket closed'));
        }
        return new Promise((resolve, reject) => {
            this._msgWaiters.push({ resolve, reject });
        });
    }

    _failWaiters(err) {
        while (this._msgWaiters.length > 0) {
            const waiter = this._msgWaiters.shift();
            waiter.reject(err);
        }
    }

    _sendFramed(typeChar, payload) {
        if (!this.socket || this.socket.destroyed) {
            throw new Error('Cannot send replication frame on closed socket');
        }
        const buf = Buffer.allocUnsafe(5 + payload.length);
        buf.write(typeChar, 0, 'ascii');
        buf.writeUInt32BE(4 + payload.length, 1);
        if (payload.length > 0) {
            payload.copy(buf, 5);
        }
        this.socket.write(buf);
    }

    _sendSimpleQuery(sql) {
        this._sendFramed('Q', Buffer.from(`${sql}\0`, 'utf8'));
    }

    async _performStartupAndAuth() {
        const user = this.connInfo.user || 'postgres';
        const appName = this.connInfo.applicationName || 'standby';
        const kvParts = [
            `user\0${user}\0`,
            `database\0relational\0`,
            `replication\0true\0`,
            `application_name\0${appName}\0`,
            '\0'
        ];
        const kvBuf = Buffer.from(kvParts.join(''), 'utf8');
        const startup = Buffer.allocUnsafe(8 + kvBuf.length);
        startup.writeUInt32BE(8 + kvBuf.length, 0);
        startup.writeUInt32BE(PG_PROTOCOL_VERSION, 4);
        kvBuf.copy(startup, 8);
        this.socket.write(startup);

        let scram = null;
        while (true) {
            // eslint-disable-next-line no-await-in-loop
            const msg = await this._nextMessage();
            if (msg.type === 'E') {
                throw new Error(`Primary rejected replication connection: ${this._parseErrorMessage(msg.payload)}`);
            }
            if (msg.type === 'R') {
                const authType = msg.payload.readInt32BE(0);
                if (authType === 0) {
                    if (scram && !scram.serverVerified) {
                        throw new Error('WalReceiver: server sent AuthenticationOk without completing SCRAM mutual authentication');
                    }
                    continue;
                }
                if (authType === 5) {
                    const salt = msg.payload.subarray(4, 8);
                    const pass = this.connInfo.password || '';
                    const inner = crypto.createHash('md5').update(pass + user).digest('hex');
                    const outer = 'md5' + crypto
                        .createHash('md5')
                        .update(Buffer.concat([Buffer.from(inner, 'utf8'), salt]))
                        .digest('hex');
                    this._sendFramed('p', Buffer.from(`${outer}\0`, 'utf8'));
                    continue;
                }
                if (authType === 10) {
                    const mechList = msg.payload.subarray(4).toString('utf8').split('\0').filter(Boolean);
                    if (!mechList.includes('SCRAM-SHA-256')) {
                        throw new Error(`Unsupported SASL mechanisms advertised by primary: ${mechList.join(', ')}`);
                    }
                    scram = new ScramClientAuth(this.connInfo.password || '', this.env);
                    this._sendFramed('p', scram.buildInitialResponse());
                    continue;
                }
                if (authType === 11 && scram) {
                    const serverFirst = msg.payload.subarray(4).toString('utf8');
                    this._sendFramed('p', scram.buildFinalResponse(serverFirst));
                    continue;
                }
                if (authType === 12) {
                    if (!scram) {
                        throw new Error('WalReceiver: unexpected AuthenticationSASLFinal without active SCRAM session');
                    }
                    const serverFinal = msg.payload.subarray(4).toString('utf8');
                    scram.verifyServerFinal(serverFinal);
                    continue;
                }
                throw new Error(`Unsupported authentication method ${authType} for replication`);
            }
            if (msg.type === 'Z') {
                if (scram && !scram.serverVerified) {
                    throw new Error('WalReceiver: server sent ReadyForQuery without completing SCRAM mutual authentication');
                }
                return;
            }
        }
    }

    async _runSimpleCommandExpectRows(sql) {
        this._sendSimpleQuery(sql);
        const columns = [];
        const rows = [];
        while (true) {
            // eslint-disable-next-line no-await-in-loop
            const msg = await this._nextMessage();
            if (msg.type === 'E') {
                throw new Error(this._parseErrorMessage(msg.payload));
            }
            if (msg.type === 'T') {
                const count = msg.payload.readInt16BE(0);
                let off = 2;
                for (let i = 0; i < count; i++) {
                    const nul = msg.payload.indexOf(0, off);
                    columns.push(msg.payload.toString('utf8', off, nul));
                    off = nul + 1 + 18;
                }
            } else if (msg.type === 'D') {
                const count = msg.payload.readInt16BE(0);
                let off = 2;
                const row = [];
                for (let i = 0; i < count; i++) {
                    const colLen = msg.payload.readInt32BE(off);
                    off += 4;
                    if (colLen === -1) {
                        row.push(null);
                    } else {
                        row.push(msg.payload.subarray(off, off + colLen).toString('utf8'));
                        off += colLen;
                    }
                }
                rows.push(row);
            } else if (msg.type === 'Z') {
                return { columns, rows };
            }
        }
    }

    async _runIdentifySystem() {
        const { columns, rows } = await this._runSimpleCommandExpectRows('IDENTIFY_SYSTEM');
        if (rows.length === 0) {
            throw new Error('IDENTIFY_SYSTEM returned no rows');
        }
        const obj = {};
        for (let i = 0; i < columns.length; i++) {
            obj[columns[i]] = rows[0][i];
        }
        return obj;
    }

    async _performBaseBackup(expectedSystemId) {
        this._sendSimpleQuery('BASE_BACKUP');
        const dbManager = this.replicationManager.databaseManager;
        const stagingDir = path.join(dbManager.rootDataDir, 'replication', `.base_backup_${this.env.clock.now()}`);
        await this.env.fs.rm(stagingDir, { recursive: true, force: true });
        await this.env.fs.mkdir(stagingDir, { recursive: true });

        let backupStartLsn = ZERO_LSN;
        let backupTimeline = 1;
        let currentFile = null;
        let inCopyOut = false;

        try {
            while (true) {
                // eslint-disable-next-line no-await-in-loop
                const msg = await this._nextMessage();
                if (msg.type === 'E') {
                    throw new Error(`BASE_BACKUP failed: ${this._parseErrorMessage(msg.payload)}`);
                }
                if (msg.type === 'D' && !inCopyOut) {
                    const count = msg.payload.readInt16BE(0);
                    let off = 2;
                    const vals = [];
                    for (let i = 0; i < count; i++) {
                        const colLen = msg.payload.readInt32BE(off);
                        off += 4;
                        vals.push(colLen === -1 ? null : msg.payload.subarray(off, off + colLen).toString('utf8'));
                        if (colLen > 0) off += colLen;
                    }
                    if (vals[0]) backupStartLsn = parseLsn(vals[0]);
                    if (vals[1]) backupTimeline = Number(vals[1]) || 1;
                } else if (msg.type === 'H') {
                    inCopyOut = true;
                } else if (msg.type === 'd' && inCopyOut) {
                    const kind = msg.payload.readUInt8(0);
                    if (kind === 1) {
                        if (currentFile) {
                            // eslint-disable-next-line no-await-in-loop
                            await this._finalizeStagedFile(currentFile);
                            currentFile = null;
                        }
                        const pathLen = msg.payload.readUInt16BE(1);
                        const relPath = msg.payload.subarray(3, 3 + pathLen).toString('utf8');
                        const expectedSize = Number(msg.payload.readBigUInt64BE(3 + pathLen));
                        const expectedSha256 = msg.payload.subarray(11 + pathLen, 75 + pathLen).toString('utf8');
                        const destPath = resolveSafeStagingPath(stagingDir, relPath);
                        // eslint-disable-next-line no-await-in-loop
                        await this.env.fs.mkdir(path.dirname(destPath), { recursive: true });
                        // eslint-disable-next-line no-await-in-loop
                        const fd = await this.env.fs.open(destPath, 'w');
                        currentFile = {
                            relPath,
                            fd,
                            expectedSize,
                            expectedSha256,
                            actualSize: 0,
                            hasher: crypto.createHash('sha256')
                        };
                    } else if (kind === 2 && currentFile) {
                        const chunk = msg.payload.subarray(1);
                        currentFile.hasher.update(chunk);
                        currentFile.actualSize += chunk.length;
                        // eslint-disable-next-line no-await-in-loop
                        await currentFile.fd.write(chunk);
                    }
                } else if (msg.type === 'c') {
                    if (currentFile) {
                        // eslint-disable-next-line no-await-in-loop
                        await this._finalizeStagedFile(currentFile);
                        currentFile = null;
                    }
                    inCopyOut = false;
                } else if (msg.type === 'Z') {
                    break;
                }
            }

            await dbManager.reloadFromStagingDir(stagingDir);
            await this.replicationManager.replicationLog.resetToBaseLsn({
                systemId: expectedSystemId,
                timeline: backupTimeline,
                baseLsn: backupStartLsn,
                role: 'standby'
            });
        } finally {
            if (currentFile?.fd) {
                await currentFile.fd.close().catch(() => {});
            }
            await this.env.fs.rm(stagingDir, { recursive: true, force: true }).catch(() => {});
        }
    }

    async _finalizeStagedFile(fileState) {
        try {
            await fileState.fd.sync();
        } finally {
            await fileState.fd.close();
        }
        const actualSha256 = fileState.hasher.digest('hex');
        if (fileState.actualSize !== fileState.expectedSize || actualSha256 !== fileState.expectedSha256) {
            throw new Error(
                `BASE_BACKUP integrity mismatch for ${fileState.relPath}: ` +
                `size ${fileState.actualSize}/${fileState.expectedSize}, sha256 ${actualSha256}/${fileState.expectedSha256}`
            );
        }
    }

    async _ensureReplicationSlot(slotName) {
        try {
            await this._runSimpleCommandExpectRows(`CREATE_REPLICATION_SLOT ${slotName} PHYSICAL`);
        } catch (err) {
            if (!/already exists/i.test(err.message)) {
                throw err;
            }
        }
    }

    async _runStreamingLoop(startLsn, timeline, slotName = null) {
        const slotClause = slotName ? `SLOT ${slotName} ` : '';
        this._sendSimpleQuery(`START_REPLICATION ${slotClause}PHYSICAL ${formatLsn(startLsn)} TIMELINE ${timeline}`);

        while (!this.stopping && this.replicationManager.isStandby()) {
            // eslint-disable-next-line no-await-in-loop
            const msg = await this._nextMessage();
            if (msg.type === 'E') {
                throw new Error(`START_REPLICATION failed: ${this._parseErrorMessage(msg.payload)}`);
            }
            if (msg.type === 'W') {
                this.status = 'streaming';
                this.sendStatusUpdate(false);
                continue;
            }
            if (msg.type === 'c' || msg.type === 'Z') {
                return;
            }
            if (msg.type !== 'd' || msg.payload.length === 0) {
                continue;
            }

            const copyKind = msg.payload[0];
            if (copyKind === 0x77) {
                // 'w' = XLogData: [0x77:1][walStart:8][walEnd:8][sendTime:8][frame...]
                if (msg.payload.length < 25) {
                    throw new Error('WalReceiver: truncated XLogData header');
                }
                const walStart = msg.payload.readBigUInt64BE(1);
                const walEnd = msg.payload.readBigUInt64BE(9);
                this.lastMsgReceiptTimeMs = this.env.clock.now();
                if (walEnd > this.receivedLsn) this.receivedLsn = walEnd;
                if (walStart > this.writtenLsn) this.writtenLsn = walStart;

                const rawFrame = msg.payload.subarray(25);
                // eslint-disable-next-line no-await-in-loop
                const res = await this.applier.applyRawFrame(rawFrame);
                this.writtenLsn = res.lsn > this.writtenLsn ? res.lsn : this.writtenLsn;
                this.flushedLsn = res.flushedLsn;
                this.replayedLsn = res.replayedLsn;
                this.sendStatusUpdate(false);
            } else if (copyKind === 0x6B) {
                // 'k' = PrimaryKeepalive: [0x6B:1][walEnd:8][serverTime:8][replyRequested:1]
                if (msg.payload.length < 18) {
                    continue;
                }
                const walEnd = msg.payload.readBigUInt64BE(1);
                const replyRequested = msg.payload.readUInt8(17) === 1;
                this.lastMsgReceiptTimeMs = this.env.clock.now();
                if (walEnd > this.receivedLsn) {
                    this.receivedLsn = walEnd;
                }
                if (replyRequested) {
                    this.sendStatusUpdate(false);
                }
            }
        }
    }

    /**
     * Sends a 34-byte PostgreSQL Standby Status Update (`'r'`) CopyData message to the primary.
     * @param {boolean} [replyRequested=false] - Whether primary should respond immediately
     */
    sendStatusUpdate(replyRequested = false) {
        if (!this.socket || this.socket.destroyed) {
            return;
        }
        const buf = Buffer.allocUnsafe(34);
        buf.writeUInt8(0x72, 0); // 'r'
        buf.writeBigUInt64BE(this.writtenLsn, 1);
        buf.writeBigUInt64BE(this.flushedLsn, 9);
        buf.writeBigUInt64BE(this.replayedLsn, 17);
        buf.writeBigInt64BE(nowPgMicros(this.env), 25);
        buf.writeUInt8(replyRequested ? 1 : 0, 33);
        this._sendFramed('d', buf);
    }

    _parseErrorMessage(payload) {
        const fields = {};
        let off = 0;
        while (off < payload.length) {
            const code = String.fromCharCode(payload[off]);
            off += 1;
            if (code === '\0') break;
            const nul = payload.indexOf(0, off);
            const val = nul === -1 ? payload.toString('utf8', off) : payload.toString('utf8', off, nul);
            fields[code] = val;
            off = nul === -1 ? payload.length : nul + 1;
        }
        return fields.M || fields.C || 'Unknown error';
    }
}
