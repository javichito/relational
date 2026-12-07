import { createRequire } from 'node:module';
import tls from 'node:tls';
import { defaultRealEnv } from '../../utils/env/index.js';
import { MessageBuilder } from './MessageBuilder.js';
import { resolveFieldDescriptor, oidToInternalType } from './PgTypeOids.js';
import { readBinaryParam } from './BinaryParamReader.js';
import { QueryProxy, classifySqlState, isPgWireDebugEnabled } from './QueryProxy.js';
import { ReplicationHandler } from './ReplicationHandler.js';
import { ScramSha256Session } from './Authenticator.js';
import { GucRegistry } from '../../execution-engine/GucRegistry.js';
import { parseLockTimeoutMs } from '../../execution-engine/LockManager.js';
import executeSql, { getDatabaseManager, runWithDatabaseManager, cleanupSession, markTransactionAborted } from '../../execution-engine/index.js';
import {
    hasDatabasePrivilege,
    syncSessionRoleState
} from '../../execution-engine/AccessControl.js';
import { getMetricsRegistry } from '../../utils/MetricsRegistry.js';
import { getLogger } from '../../utils/Logger.js';

export { isPgWireDebugEnabled };

export const COPY_IN_HIGH_WATER_FRAMES = 256;
export const COPY_IN_HIGH_WATER_BYTES = 4 * 1024 * 1024;
export const COPY_IN_LOW_WATER_FRAMES = 64;
export const COPY_IN_LOW_WATER_BYTES = 1 * 1024 * 1024;
export const MAX_PREPARED_STATEMENTS = 1024;
export const MAX_PORTALS = 1024;

const TRACKED_PARAMETER_STATUS = Object.freeze([
    { wireName: 'client_encoding', gucName: 'client_encoding' },
    { wireName: 'DateStyle', gucName: 'DateStyle' },
    { wireName: 'TimeZone', gucName: 'TimeZone' },
    { wireName: 'IntervalStyle', gucName: 'intervalstyle' },
    { wireName: 'application_name', gucName: 'application_name' },
    { wireName: 'session_authorization', gucName: 'session_authorization' },
    { wireName: 'is_superuser', gucName: 'is_superuser' },
    { wireName: 'default_transaction_read_only', gucName: 'default_transaction_read_only' },
    { wireName: 'standard_conforming_strings', gucName: 'standard_conforming_strings' },
    { wireName: 'in_hot_standby', gucName: null }
]);

/**
 * Extracts optional PostgreSQL ErrorResponse diagnostic fields from a thrown Error.
 * @param {Error|Object|null|undefined} err
 * @returns {Object|null}
 */
function extractErrorDetails(err) {
    if (!err || typeof err !== 'object') {
        return null;
    }
    const details = {};
    let hasAny = false;
    for (const key of ['detail', 'hint', 'position', 'schemaName', 'tableName', 'columnName', 'constraintName']) {
        if (err[key] !== undefined && err[key] !== null && err[key] !== '') {
            details[key] = err[key];
            hasAny = true;
        }
    }
    return hasAny ? details : null;
}

/**
 * Normalizes a completed portal's CommandComplete tag for subsequent zero-row re-executions.
 * @param {string|null|undefined} tag - Original CommandComplete tag from portal completion
 * @returns {string}
 */
function toExhaustedPortalTag(tag) {
    if (!tag) return 'SELECT 0';
    if (/^SELECT \d+$/i.test(tag)) return 'SELECT 0';
    if (/^INSERT \d+ \d+$/i.test(tag)) return 'INSERT 0 0';
    if (/^UPDATE \d+$/i.test(tag)) return 'UPDATE 0';
    if (/^DELETE \d+$/i.test(tag)) return 'DELETE 0';
    if (/^FETCH \d+$/i.test(tag)) return 'FETCH 0';
    if (/^MOVE \d+$/i.test(tag)) return 'MOVE 0';
    if (/^COPY \d+$/i.test(tag)) return 'COPY 0';
    return tag;
}

/**
 * Returns true if a SQL statement begins with an explicit transaction start (`BEGIN` or
 * `START TRANSACTION`), ignoring leading whitespace and SQL comments.
 * @param {string} sql
 * @returns {boolean}
 */
function startsWithExplicitTxStart(sql) {
    if (!sql || typeof sql !== 'string') return false;
    let i = 0;
    const len = sql.length;
    while (i < len) {
        if (/\s/.test(sql[i])) {
            i++;
            continue;
        }
        if (sql[i] === '-' && sql[i + 1] === '-') {
            i += 2;
            while (i < len && sql[i] !== '\n') i++;
            continue;
        }
        if (sql[i] === '/' && sql[i + 1] === '*') {
            i += 2;
            let depth = 1;
            while (i < len && depth > 0) {
                if (sql[i] === '/' && sql[i + 1] === '*') {
                    depth++;
                    i += 2;
                } else if (sql[i] === '*' && sql[i + 1] === '/') {
                    depth--;
                    i += 2;
                } else {
                    i++;
                }
            }
            continue;
        }
        break;
    }
    return /^(?:BEGIN|START\s+TRANSACTION)\b/i.test(sql.slice(i));
}

const pgwireLogger = getLogger().child({ component: 'pgwire' });

/**
 * Writes a buffer to a Net/TLS socket while respecting Node.js stream backpressure.
 * When `socket.write()` returns `false`, waits until `'drain'` before resolving so large
 * SELECT streams do not buffer unbounded memory on slow clients. Rejects on socket close/error
 * or `AbortSignal` cancellation and detaches all listeners deterministically.
 *
 * @param {import('net').Socket} socket - Active client socket
 * @param {Buffer} buf - Wire frame buffer to write
 * @param {AbortSignal|null} [signal=null] - Optional query cancellation signal
 * @returns {Promise<void>}
 */
export function writeWithBackpressure(socket, buf, signal = null) {
    if (!socket || socket.destroyed) {
        return Promise.reject(new Error('Client socket closed during result delivery'));
    }
    if (signal?.aborted) {
        return Promise.reject(signal.reason || new Error('canceling statement due to user request'));
    }

    const ok = socket.write(buf);
    if (ok !== false) {
        return Promise.resolve();
    }

    return new Promise((resolve, reject) => {
        const cleanup = () => {
            socket.off('drain', onDrain);
            socket.off('close', onClose);
            socket.off('error', onError);
            if (signal) {
                signal.removeEventListener('abort', onAbort);
            }
        };

        const onDrain = () => {
            cleanup();
            resolve();
        };
        const onClose = () => {
            cleanup();
            reject(new Error('Client socket closed during result delivery'));
        };
        const onError = (err) => {
            cleanup();
            reject(err);
        };
        const onAbort = () => {
            cleanup();
            reject(signal.reason || new Error('canceling statement due to user request'));
        };

        socket.on('drain', onDrain);
        socket.on('close', onClose);
        socket.on('error', onError);
        if (signal) {
            signal.addEventListener('abort', onAbort, { once: true });
        }
    });
}

/**
 * Splits a Simple Query (`'Q'`) SQL string on top-level semicolons while ignoring
 * semicolons inside single-quoted strings, double-quoted identifiers, single-line
 * `--` comments, and nested `/* ... *\/` block comments.
 * @param {string} sql - Raw SQL query string
 * @returns {string[]} Non-empty trimmed SQL statements
 */
export function splitSimpleQueryStatements(sql) {
    if (!sql || typeof sql !== 'string') {
        return [];
    }

    const statements = [];
    let start = 0;
    let i = 0;
    const len = sql.length;
    let inSingleQuote = false;
    let inDoubleQuote = false;
    let inLineComment = false;
    let blockCommentDepth = 0;

    while (i < len) {
        const ch = sql[i];
        const next = i + 1 < len ? sql[i + 1] : '';

        if (inLineComment) {
            if (ch === '\n') {
                inLineComment = false;
            }
            i++;
            continue;
        }

        if (blockCommentDepth > 0) {
            if (ch === '/' && next === '*') {
                blockCommentDepth++;
                i += 2;
                continue;
            }
            if (ch === '*' && next === '/') {
                blockCommentDepth--;
                i += 2;
                continue;
            }
            i++;
            continue;
        }

        if (inSingleQuote) {
            if (ch === "'") {
                if (next === "'") {
                    i += 2;
                    continue;
                }
                inSingleQuote = false;
            }
            i++;
            continue;
        }

        if (inDoubleQuote) {
            if (ch === '"') {
                if (next === '"') {
                    i += 2;
                    continue;
                }
                inDoubleQuote = false;
            }
            i++;
            continue;
        }

        if (ch === '-' && next === '-') {
            inLineComment = true;
            i += 2;
            continue;
        }
        if (ch === '/' && next === '*') {
            blockCommentDepth = 1;
            i += 2;
            continue;
        }
        if (ch === "'") {
            inSingleQuote = true;
            i++;
            continue;
        }
        if (ch === '"') {
            inDoubleQuote = true;
            i++;
            continue;
        }

        if (ch === ';') {
            const stmt = sql.slice(start, i).trim();
            if (stmt.length > 0) {
                statements.push(stmt);
            }
            start = i + 1;
        }
        i++;
    }

    const tail = sql.slice(start).trim();
    if (tail.length > 0) {
        statements.push(tail);
    }

    return statements;
}

const require = createRequire(import.meta.url);
const { version: RELATIONAL_VERSION } = require('../../package.json');

const STATE_STARTUP = 0;
const STATE_AWAITING_AUTH = 1;
const STATE_AUTHENTICATED = 2;
const STATE_READY = 3;
const STATE_AWAITING_SASL_INITIAL = 4;
const STATE_AWAITING_SASL_FINAL = 5;

/**
 * Resolves the format code for a specific parameter or result column index
 * according to PostgreSQL Bind message semantics:
 *   0 codes → all text (format 0)
 *   1 code  → that code applies to every item
 *   N codes → one code per item
 * @param {number[]} formatCodes - Format codes from the Bind message
 * @param {number} index - Zero-based parameter or column index
 * @returns {number} 0 for text, 1 for binary
 */
function resolveFormatCode(formatCodes, index) {
    if (!formatCodes || formatCodes.length === 0) return 0;
    if (formatCodes.length === 1) return formatCodes[0];
    return formatCodes[index] ?? 0;
}

/**
 * Emits a PgWire diagnostic log only when PG_WIRE_DEBUG=true is configured.
 * @param {string} message
 */
function debugLog(message) {
    if (isPgWireDebugEnabled()) {
        pgwireLogger.info(message);
    }
}

export class ProtocolHandler {
    /**
     * @param {import('net').Socket} socket
     * @param {(query: string, proxyCallback: (err, result) => void, options?: { params?: Array<*>, paramOids?: number[] }) => void} onQueryHandler
     * @param {{ transaction: object|null, searchPath?: string[] }} session - Shared session state for this connection
     * @param {import('./Authenticator.js').Authenticator|null} authenticator - Null for trust mode
     * @param {object|null} [tlsConfig=null] - Optional TLS configuration for SSLRequest upgrade
     * @param {object} [options={}] - Connection protection options (maxRecvBufferBytes, handshakeTimeoutMs, authRateLimiter, remoteAddress, acquireRoleSlot)
     */
    constructor(socket, onQueryHandler, session, authenticator = null, tlsConfig = null, options = {}) {
        this.socket = socket;
        this.onQueryHandler = onQueryHandler;
        this.session = session;
        if (this.session) {
            if (!Array.isArray(this.session.searchPath)) {
                this.session.searchPath = ['public'];
            }
            if (this.session.trackFailedTransaction === undefined) {
                this.session.trackFailedTransaction = true;
            }
        }
        this.authenticator = authenticator;
        this.tlsConfig = tlsConfig;
        this.maxRecvBufferBytes = options.maxRecvBufferBytes ?? 64 * 1024 * 1024;
        this.handshakeTimeoutMs = options.handshakeTimeoutMs ?? 0;
        this.authRateLimiter = options.authRateLimiter || null;
        this.remoteAddress = options.remoteAddress || socket?.remoteAddress || 'unknown';
        this.acquireRoleSlot = typeof options.acquireRoleSlot === 'function' ? options.acquireRoleSlot : null;
        this.backendPid = options.backendPid ?? process.pid;
        if (this.session && this.session.backendPid === undefined) {
            this.session.backendPid = this.backendPid;
        }
        this.databaseManager = options.databaseManager || null;
        this.env = options.env || this.databaseManager?.env || defaultRealEnv;
        this.secretKey = options.secretKey ?? this.env.rng.nextInt(1, 0x7fffffff);
        this.onRegisterBackend = typeof options.onRegisterBackend === 'function' ? options.onRegisterBackend : null;
        this.onCancelRequest = typeof options.onCancelRequest === 'function' ? options.onCancelRequest : null;
        this.isReplicationSession = false;
        this.replicationHandler = null;
        this.isTlsUpgraded = false;
        this.state = STATE_STARTUP;
        this.buffer = Buffer.alloc(0);
        this.startupParams = {};
        this.authSalt = null;
        this._pendingMd5Hash = null;
        this._pendingScramVerifier = null;
        this.scramSession = null;
        this._handshakeTimer = null;
        this._idleInTxTimer = null;

        this.maxPreparedStatements = options.maxPreparedStatements ?? MAX_PREPARED_STATEMENTS;
        this.maxPortals = options.maxPortals ?? MAX_PORTALS;
        if (this.session) {
            if (!(this.session.preparedStatements instanceof Map)) {
                this.session.preparedStatements = new Map();
            }
            /** @type {Map<string, Object>} */
            this.preparedStatements = this.session.preparedStatements;
            this.session.clearPreparedStatements = () => {
                this._closeAllPortals();
                this.preparedStatements.clear();
            };
            this.session.closeNonHoldablePortals = () => {
                this._closeAllPortals();
            };
        } else {
            /** @type {Map<string, Object>} */
            this.preparedStatements = new Map();
        }
        /** @type {Map<string, Object>} */
        this.portals = new Map();
        /** @type {Map<string, string>} */
        this._reportedParams = new Map();
        /** @type {Buffer[]} */
        this._pendingNotifications = [];
        this.discardUntilSync = false;
        this.pendingExecute = false;
        this._activeCopyIn = null;
        this.isShuttingDown = false;
        this._terminatedForShutdown = false;
        this._shutdownController = new AbortController();
        this._socketPaused = false;
        if (this.session) {
            this.session._onNotification = ({ pid, channel, payload }) => {
                if (!this.socket || this.socket.destroyed || this._terminatedForShutdown) {
                    return;
                }
                const frame = MessageBuilder.notificationResponse(pid, channel, payload);
                if (this.pendingExecute || this.state !== STATE_READY) {
                    this._pendingNotifications.push(frame);
                } else {
                    this.socket.write(frame);
                }
            };
        }
        this._copyInHighWaterFrames = options.copyInHighWaterFrames ?? COPY_IN_HIGH_WATER_FRAMES;
        this._copyInHighWaterBytes = options.copyInHighWaterBytes ?? COPY_IN_HIGH_WATER_BYTES;
        this._copyInLowWaterFrames = options.copyInLowWaterFrames ?? Math.max(1, Math.floor(this._copyInHighWaterFrames / 4));
        this._copyInLowWaterBytes = options.copyInLowWaterBytes ?? Math.max(1024, Math.floor(this._copyInHighWaterBytes / 4));
        this.logger = pgwireLogger;
        this._idleWaiters = [];
        // Prevents recursive re-entry when a query callback fires synchronously inside handleData
        this._draining = false;
        this._onDataBound = this.handleData.bind(this);
        this._onSocketData = (chunk) => runWithDatabaseManager(this.databaseManager, () => this._onDataBound(chunk));

        if (this.handshakeTimeoutMs > 0) {
            this._handshakeTimer = this.env.clock.setTimeout(() => {
                if (this.state !== STATE_READY && this.socket && !this.socket.destroyed) {
                    this.logger.error('PgWire handshake timed out', {
                        timeout_ms: this.handshakeTimeoutMs,
                        remote: this.remoteAddress
                    });
                    try {
                        this.socket.write(MessageBuilder.errorResponse('FATAL', '08006', 'authentication handshake timeout'));
                    } catch {
                        // Ignore write errors on closing sockets
                    }
                    cleanupSession(this.session);
                    this.socket.destroy();
                }
            }, this.handshakeTimeoutMs);
            if (typeof this._handshakeTimer.unref === 'function') {
                this._handshakeTimer.unref();
            }
        }

        this.socket.on('data', this._onSocketData);
        this.socket.on('close', () => {
            this._socketPaused = false;
            this._closeAllPortals();
            this.replicationHandler?.stop();
            this._abortActiveCopyIn(new Error('Client socket closed during COPY IN'));
            this._clearHandshakeTimer();
            this._clearIdleInTxTimer();
            this._resolveIdleWaiters();
        });
        this.socket.on('error', (err) => {
            this._socketPaused = false;
            this._closeAllPortals();
            this.replicationHandler?.stop();
            this._abortActiveCopyIn(err);
            this._clearHandshakeTimer();
            this._clearIdleInTxTimer();
            this._resolveIdleWaiters();
            this.logger.error('Socket error from pgwire handler', { error: err.message });
        });
    }

    /**
     * Releases any active streaming cursor held by `portal` without removing the portal entry.
     * @param {Object|null|undefined} portal
     * @private
     */
    _closePortalCursor(portal) {
        if (!portal?.cursor) return;
        const cursor = portal.cursor;
        portal.cursor = null;
        portal.cursorFields = null;
        if (typeof cursor.close === 'function') {
            Promise.resolve(cursor.close()).catch(() => {});
        }
    }

    /**
     * Closes a single portal by name, unwinding its streaming cursor and releasing
     * any pinned MVCC snapshot or ephemeral table locks.
     * @param {string} name
     * @private
     */
    _closePortal(name) {
        const portal = this.portals.get(name);
        if (!portal) return;
        this.portals.delete(name);
        this._closePortalCursor(portal);
        portal.pendingRows = null;
        portal.pendingTag = null;
        portal.pendingFields = null;
    }

    /**
     * Closes all open portals on this connection (invoked on COMMIT, ROLLBACK,
     * DISCARD ALL, Terminate, shutdown, and socket close/error).
     * @private
     */
    _closeAllPortals() {
        for (const portal of this.portals.values()) {
            this._closePortalCursor(portal);
            portal.pendingRows = null;
            portal.pendingTag = null;
            portal.pendingFields = null;
        }
        this.portals.clear();
    }

    /**
     * Computes the current wire value of a tracked runtime `ParameterStatus` entry.
     * @param {{ wireName: string, gucName: string|null }} entry
     * @param {GucRegistry} gucs
     * @param {boolean} isStandby
     * @returns {string}
     * @private
     */
    _resolveTrackedParamValue(entry, gucs, isStandby) {
        if (entry.wireName === 'in_hot_standby') {
            return isStandby ? 'on' : 'off';
        }
        if (entry.wireName === 'default_transaction_read_only' && isStandby) {
            return 'on';
        }
        return gucs.get(entry.gucName);
    }

    /**
     * Collects `ParameterStatus` (`'S'`) buffers for any tracked session parameters whose
     * values changed since the last wire report (startup or previous statement).
     * @returns {Buffer[]}
     * @private
     */
    _collectChangedParameterStatusBuffers() {
        if (!this.session || this._reportedParams.size === 0) {
            return [];
        }
        const gucs = GucRegistry.ensureSession(this.session);
        const dbManager = this.databaseManager || getDatabaseManager();
        const isStandby = Boolean(dbManager?.isStandby?.());
        const frames = [];
        for (const entry of TRACKED_PARAMETER_STATUS) {
            const currentVal = this._resolveTrackedParamValue(entry, gucs, isStandby);
            if (this._reportedParams.get(entry.wireName) !== currentVal) {
                this._reportedParams.set(entry.wireName, currentVal);
                frames.push(MessageBuilder.parameterStatus(entry.wireName, currentVal));
            }
        }
        return frames;
    }

    /**
     * Flushes any queued `NotificationResponse` (`'A'`) frames immediately before `ReadyForQuery`.
     * @param {AbortSignal|null} signal
     * @returns {Promise<void>}
     * @private
     */
    async _flushPendingNotifications(signal) {
        if (!this._pendingNotifications || this._pendingNotifications.length === 0) return;
        if (!this.socket || this.socket.destroyed || this._terminatedForShutdown) {
            this._pendingNotifications.length = 0;
            return;
        }
        const frames = this._pendingNotifications.splice(0, this._pendingNotifications.length);
        for (const frame of frames) {
            // eslint-disable-next-line no-await-in-loop
            await writeWithBackpressure(this.socket, frame, signal);
        }
    }

    /**
     * Synchronously drains queued `NotificationResponse` frames before synchronous `ReadyForQuery`.
     * @private
     */
    _flushPendingNotificationsSync() {
        if (!this._pendingNotifications || this._pendingNotifications.length === 0) return;
        if (!this.socket || this.socket.destroyed || this._terminatedForShutdown) {
            this._pendingNotifications.length = 0;
            return;
        }
        const frames = this._pendingNotifications.splice(0, this._pendingNotifications.length);
        for (const frame of frames) {
            this.socket.write(frame);
        }
    }

    /**
     * Emits `ParameterStatus` (`'S'`) messages for any tracked parameters that changed.
     * @param {AbortSignal|null} signal
     * @returns {Promise<void>}
     * @private
     */
    async _emitChangedParameterStatuses(signal) {
        if (!this.socket || this.socket.destroyed || this._terminatedForShutdown) {
            return;
        }
        const frames = this._collectChangedParameterStatusBuffers();
        for (const frame of frames) {
            // eslint-disable-next-line no-await-in-loop
            await writeWithBackpressure(this.socket, frame, signal);
        }
    }

    /**
     * Ensures a prepared statement entry (which may have been created via SQL `PREPARE`)
     * has PgWire OIDs and field descriptors populated before `Bind` or `Describe`.
     * @param {Object} stmt
     * @returns {Object}
     * @private
     */
    _ensureWireStmtMetadata(stmt) {
        if (!Array.isArray(stmt.clientParamOids)) {
            const declared = Array.isArray(stmt.clientParamTypes) ? stmt.clientParamTypes : [];
            stmt.clientParamOids = declared.map(t => (t ? resolveFieldDescriptor(t).typeOid : 0));
        }
        if (!Array.isArray(stmt.paramOids) || stmt.resultFields === undefined) {
            const metadata = QueryProxy.describeStatement(stmt.sql || '', this.session, stmt.clientParamOids);
            stmt.paramOids = metadata.paramOids;
            stmt.inferredParamTypes = metadata.inferredParamTypes;
            stmt.resultFields = metadata.resultFields;
            stmt.isEmpty = metadata.isEmpty;
        }
        return stmt;
    }

    /**
     * Pauses socket reads to apply TCP backpressure while a query is executing
     * or while inbound COPY IN buffers exceed high-water marks.
     * @private
     */
    _pauseSocketForFlowControl() {
        if (!this._socketPaused && this.socket && !this.socket.destroyed && typeof this.socket.pause === 'function') {
            this._socketPaused = true;
            this.socket.pause();
        }
    }

    /**
     * Resumes socket reads when backpressure clears.
     * @private
     */
    _resumeSocketIfNeeded() {
        if (this._socketPaused && this.socket && !this.socket.destroyed && typeof this.socket.resume === 'function') {
            this._socketPaused = false;
            this.socket.resume();
        }
    }

    /**
     * Returns whether the active COPY IN queue has reached its high-water threshold.
     * @param {{ queue: Buffer[], queuedBytes: number }} copyState
     * @returns {boolean}
     * @private
     */
    _isCopyInOverHighWater(copyState) {
        return copyState.queue.length >= this._copyInHighWaterFrames ||
            copyState.queuedBytes >= this._copyInHighWaterBytes;
    }

    /**
     * Returns whether the active COPY IN queue has drained to or below its low-water threshold.
     * @param {{ queue: Buffer[], queuedBytes: number }} copyState
     * @returns {boolean}
     * @private
     */
    _isCopyInAtOrBelowLowWater(copyState) {
        return copyState.queue.length <= this._copyInLowWaterFrames &&
            copyState.queuedBytes <= this._copyInLowWaterBytes;
    }

    /**
     * Returns an AbortSignal combining per-query cancellation and server shutdown abort.
     * @returns {AbortSignal}
     * @private
     */
    _getWriteSignal() {
        const querySignal = this.session?.activeQueryController?.signal;
        if (!querySignal) {
            return this._shutdownController.signal;
        }
        if (typeof AbortSignal.any === 'function') {
            return AbortSignal.any([querySignal, this._shutdownController.signal]);
        }
        return querySignal;
    }

    /**
     * Clears the authentication handshake timeout once startup completes or the socket closes.
     * @private
     */
    _clearHandshakeTimer() {
        if (this._handshakeTimer) {
            this.env.clock.clearTimeout(this._handshakeTimer);
            this._handshakeTimer = null;
        }
    }

    /**
     * Notifies any graceful-shutdown waiters once no query is in flight (or socket closes).
     * @private
     */
    _resolveIdleWaiters() {
        if (this.pendingExecute || this._idleWaiters.length === 0) {
            return;
        }
        const waiters = this._idleWaiters.splice(0);
        for (const resolve of waiters) {
            resolve();
        }
    }

    /**
     * Reports whether a query or portal execution is currently in flight on this connection.
     * @returns {boolean}
     */
    isBusy() {
        return this.pendingExecute;
    }

    /**
     * Resolves immediately if idle or disconnected, otherwise once the current execution finishes.
     * @returns {Promise<void>}
     */
    waitUntilIdle() {
        if (!this.pendingExecute || !this.socket || this.socket.destroyed) {
            return Promise.resolve();
        }
        return new Promise((resolve) => {
            this._idleWaiters.push(resolve);
        });
    }

    /**
     * Clears the idle-in-transaction session timeout when a message begins or connection ends.
     * @private
     */
    _clearIdleInTxTimer() {
        if (this._idleInTxTimer) {
            this.env.clock.clearTimeout(this._idleInTxTimer);
            this._idleInTxTimer = null;
        }
    }

    /**
     * Arms the `idle_in_transaction_session_timeout` timer when entering ReadyForQuery
     * inside an open transaction block.
     * @private
     */
    _armIdleInTxTimer() {
        this._clearIdleInTxTimer();
        if (this.isShuttingDown || this.pendingExecute || !this.session?.transaction || !this.socket || this.socket.destroyed) {
            return;
        }
        const timeoutMs = parseLockTimeoutMs(
            GucRegistry.ensureSession(this.session).getOrNull('idle_in_transaction_session_timeout')
        );
        if (timeoutMs <= 0) {
            return;
        }
        this._idleInTxTimer = this.env.clock.setTimeout(() => {
            this._idleInTxTimer = null;
            if (this.isShuttingDown || this.pendingExecute || !this.session?.transaction || !this.socket || this.socket.destroyed) {
                return;
            }
            cleanupSession(this.session);
            try {
                this.socket.write(
                    MessageBuilder.errorResponse('FATAL', '25P03', 'terminating connection due to idle-in-transaction timeout')
                );
                this.socket.end();
            } catch {
                this.socket.destroy();
            }
            this._resolveIdleWaiters();
        }, timeoutMs);
        if (typeof this._idleInTxTimer.unref === 'function') {
            this._idleInTxTimer.unref();
        }
    }

    /**
     * Marks this connection as draining so new queries and incomplete startups are rejected.
     */
    beginShutdown() {
        this.isShuttingDown = true;
        this._clearHandshakeTimer();
        this._clearIdleInTxTimer();
    }

    /**
     * Sends PostgreSQL FATAL 57P01 shutdown notice and closes or destroys the underlying socket.
     * @param {boolean} [forceDestroy=false] - True when grace period elapsed and socket must be destroyed immediately
     */
    terminateForShutdown(forceDestroy = false) {
        this.beginShutdown();
        this._terminatedForShutdown = true;
        this._clearIdleInTxTimer();
        this._closeAllPortals();
        this.replicationHandler?.stop();
        const shutdownErr = new Error('terminating connection due to administrator command');
        shutdownErr.sqlState = '57P01';
        this._abortActiveCopyIn(shutdownErr);
        if (this.socket && !this.socket.destroyed) {
            try {
                if (!this.socket.writableEnded) {
                    this.socket.write(
                        MessageBuilder.errorResponse('FATAL', '57P01', 'terminating connection due to administrator command')
                    );
                }
                if (forceDestroy) {
                    this.socket.destroy();
                } else if (!this.socket.writableEnded) {
                    this.socket.end();
                }
            } catch {
                this.socket.destroy();
            }
        }
        if (!this._shutdownController.signal.aborted) {
            this._shutdownController.abort(shutdownErr);
        }
        if (forceDestroy) {
            const controller = this.session?.activeQueryController;
            if (controller && !controller.signal.aborted) {
                controller.abort(shutdownErr);
            }
        }
        cleanupSession(this.session);
        this.pendingExecute = false;
        this._resolveIdleWaiters();
    }

    /**
     * Terminates this client backend connection on administrator request (`pg_terminate_backend`),
     * sending FATAL 57P01, aborting any active query, releasing session resources, and closing the socket.
     */
    terminateConnection() {
        this.beginShutdown();
        this._terminatedForShutdown = true;
        this._clearIdleInTxTimer();
        this._closeAllPortals();
        this.replicationHandler?.stop();
        const termErr = new Error('terminating connection due to administrator command');
        termErr.sqlState = '57P01';
        this._abortActiveCopyIn(termErr);
        const controller = this.session?.activeQueryController;
        if (controller && !controller.signal.aborted) {
            controller.abort(termErr);
        }
        if (this.socket && !this.socket.destroyed) {
            try {
                if (!this.socket.writableEnded) {
                    this.socket.write(
                        MessageBuilder.errorResponse('FATAL', '57P01', 'terminating connection due to administrator command')
                    );
                    this.socket.end();
                } else {
                    this.socket.destroy();
                }
            } catch {
                this.socket.destroy();
            }
        }
        if (!this._shutdownController.signal.aborted) {
            this._shutdownController.abort(termErr);
        }
        cleanupSession(this.session);
        this.pendingExecute = false;
        this._resolveIdleWaiters();
    }

    /**
     * Derives the ReadyForQuery status byte from current session state.
     * 'I' = idle (no transaction), 'T' = in transaction, 'E' = failed transaction.
     * @returns {string}
     */
    getTransactionStatus() {
        if (!this.session || !this.session.transaction) return 'I';
        if (this.session.transaction.failed) return 'E';
        return 'T';
    }

    /**
     * Marks an active transaction as failed so ReadyForQuery reports 'E'
     * until the client ends the transaction block.
     */
    markTransactionFailed() {
        if (this.session?.transaction) {
            markTransactionAborted(this.session.transaction);
        }
    }

    /**
     * Parses null-terminated key-value pairs from a StartupMessage payload.
     * The pairs start after the 8-byte header (length + protocol version).
     * @param {Buffer} payload - The full startup message including length and version
     * @returns {Object<string, string>} Parsed parameters (e.g. { user: 'postgres', database: 'test' })
     */
    parseStartupParams(payload) {
        const params = {};
        let offset = 8;
        while (offset < payload.length) {
            const keyEnd = payload.indexOf(0, offset);
            if (keyEnd === -1 || keyEnd === offset) break;
            const key = payload.toString('utf8', offset, keyEnd);
            offset = keyEnd + 1;

            const valEnd = payload.indexOf(0, offset);
            if (valEnd === -1) break;
            const value = payload.toString('utf8', offset, valEnd);
            offset = valEnd + 1;

            params[key] = value;
        }
        return params;
    }

    handleData(data) {
        if (this._terminatedForShutdown) {
            return;
        }
        if (data && data.length > 0) {
            if (this.maxRecvBufferBytes > 0 && (this.buffer.length + data.length) > this.maxRecvBufferBytes) {
                this.buffer = Buffer.alloc(0);
                this._clearHandshakeTimer();
                this.logger.error('PgWire receive buffer exceeded maximum size', {
                    max_recv_buffer_bytes: this.maxRecvBufferBytes,
                    remote: this.remoteAddress
                });
                try {
                    this.socket.write(
                        MessageBuilder.errorResponse('FATAL', '08P01', 'client protocol buffer exceeded maximum allowed size')
                    );
                } catch {
                    // Ignore write errors on destroyed sockets
                }
                cleanupSession(this.session);
                this.socket.destroy();
                return;
            }
            this.buffer = Buffer.concat([this.buffer, data]);
        }

        if (this._draining) return;
        this._draining = true;

        try {
            while (true) {
                try {
                    if (this.state === STATE_STARTUP) {
                        if (this.buffer.length < 4) return;

                        const length = this.buffer.readUInt32BE(0);
                        // Deny bounds attacks: Length cannot be smaller than 8 (4 for length + 4 for protocol version)
                        if (length < 8) {
                            this.logger.error('PgWire client specified invalid startup length', { length });
                            this.socket.end();
                            return;
                        }
                        if (length > 16 * 1024 * 1024) { // Max 16MB frame
                            this.logger.error('PgWire startup payload exceeds max bounds', { length });
                            this.socket.end();
                            return;
                        }

                        if (this.buffer.length < length) return; // Wait for more data

                        const payload = this.buffer.subarray(0, length);
                        this.buffer = this.buffer.subarray(length);

                        const protocolVersion = payload.readUInt32BE(4);

                        // GSSENCRequest (1234 in high 16 bits, 5680 in low 16 bits -> 80877104)
                        if (protocolVersion === 80877104) {
                            debugLog('PGWire: GSSAPI encryption requested, denying.');
                            this.socket.write(Buffer.from('N'));
                            // Stay in startup state so client proceeds with SSLRequest or StartupMessage
                            continue;
                        }

                        // SSL Request (1234 in high 16 bits, 5679 in low 16 bits -> 80877103)
                        if (protocolVersion === 80877103) {
                            if (this.isTlsUpgraded) {
                                this.socket.write(
                                    MessageBuilder.errorResponse('FATAL', '08P01', 'SSL already active on this connection')
                                );
                                this.socket.end();
                                return;
                            }
                            if (!this.tlsConfig) {
                                debugLog('PGWire: SSL connection requested, denying.');
                                this.socket.write(Buffer.from('N')); // Deny SSL
                                // Stay in startup state to handle subsequent actual startup message
                                continue;
                            }
                            debugLog('PGWire: SSL connection requested, upgrading socket to TLS.');
                            this._upgradeSocketToTls();
                            return;
                        }

                        // Cancel Request (1234 in high 16 bits, 5678 in low 16 bits -> 80877102)
                        if (protocolVersion === 80877102) {
                            this._clearHandshakeTimer();
                            if (length === 16 && this.onCancelRequest) {
                                const targetPid = payload.readInt32BE(8);
                                const targetSecretKey = payload.readInt32BE(12);
                                this.onCancelRequest(targetPid, targetSecretKey);
                            }
                            this.socket.end();
                            return;
                        }

                        if (this.tlsConfig?.requireTls && !this.isTlsUpgraded) {
                            this.socket.write(
                                MessageBuilder.errorResponse('FATAL', '28000', 'SSL/TLS connection is required by server policy')
                            );
                            this.socket.end();
                            return;
                        }

                        this.startupParams = this.parseStartupParams(payload);
                        debugLog(`PGWire: StartupMessage received (Protocol version: ${protocolVersion})`);

                        const username = this.startupParams.user || 'postgres';
                        const roleRecord = getDatabaseManager().getRole(username);
                        const strategy = this.authenticator
                            ? this.authenticator.resolveAuthStrategy(username, roleRecord)
                            : { action: 'trust' };

                        if (strategy.action === 'deny') {
                            this._clearHandshakeTimer();
                            this.socket.write(
                                MessageBuilder.errorResponse('FATAL', strategy.code || '28000', strategy.message)
                            );
                            this.socket.end();
                            return;
                        }

                        if ((strategy.action === 'md5' || strategy.action === 'scram-sha-256') &&
                            this.authRateLimiter?.isBlocked(this.remoteAddress, username)) {
                            this._clearHandshakeTimer();
                            this.socket.write(
                                MessageBuilder.errorResponse('FATAL', '28000', 'too many failed authentication attempts; try again later')
                            );
                            this.socket.end();
                            return;
                        }

                        if (strategy.action === 'md5') {
                            this._pendingMd5Hash = strategy.md5Hash || null;
                            this.authSalt = this.authenticator.generateSalt();
                            this.socket.write(this.authenticator.buildMD5Challenge(this.authSalt));
                            this.state = STATE_AWAITING_AUTH;
                        } else if (strategy.action === 'scram-sha-256') {
                            this._pendingScramVerifier = strategy.verifier || null;
                            this.scramSession = new ScramSha256Session();
                            this.socket.write(MessageBuilder.authenticationSASL(['SCRAM-SHA-256']));
                            this.state = STATE_AWAITING_SASL_INITIAL;
                        } else {
                            // Trust mode — no authentication required
                            if (!this.completeStartup()) {
                                return;
                            }
                        }
                    } else if (this.state === STATE_AWAITING_AUTH) {
                        const payload = this._readAuthMessageFrame('PasswordMessage');
                        if (payload === null) return;
                        if (payload === 'ABORT') return;

                        // Password payload is a null-terminated string
                        const clientHash = payload.toString('utf8', 0, payload.length - 1);
                        const username = this.startupParams.user || 'postgres';
                        const ok = this._pendingMd5Hash
                            ? this.authenticator.verifyMD5Hash(this.authSalt, this._pendingMd5Hash, clientHash)
                            : this.authenticator.verifyMD5Response(this.authSalt, username, clientHash);

                        if (ok) {
                            this.authRateLimiter?.recordSuccess(this.remoteAddress, username);
                            debugLog('PGWire: MD5 authentication successful.');
                            if (!this.completeStartup()) {
                                return;
                            }
                        } else {
                            this.authRateLimiter?.recordFailure(this.remoteAddress, username);
                            getMetricsRegistry().recordConnectionRejected('auth_failed');
                            this._clearHandshakeTimer();
                            this.logger.error('PgWire MD5 authentication failed', { user: username });
                            this.socket.write(MessageBuilder.errorResponse('FATAL', '28P01', 'password authentication failed for user "' + username + '"'));
                            this.socket.end();
                            return;
                        }
                    } else if (this.state === STATE_AWAITING_SASL_INITIAL) {
                        const payload = this._readAuthMessageFrame('SASLInitialResponse');
                        if (payload === null) return;
                        if (payload === 'ABORT') return;

                        let serverFirstMessage;
                        try {
                            ({ serverFirstMessage } = this.scramSession.handleClientFirst(
                                payload,
                                this._pendingScramVerifier
                            ));
                        } catch (saslErr) {
                            getMetricsRegistry().recordConnectionRejected('auth_failed');
                            this._clearHandshakeTimer();
                            this.socket.write(
                                MessageBuilder.errorResponse('FATAL', saslErr.code || '28000', saslErr.message)
                            );
                            this.socket.end();
                            return;
                        }

                        this.socket.write(MessageBuilder.authenticationSASLContinue(serverFirstMessage));
                        this.state = STATE_AWAITING_SASL_FINAL;
                    } else if (this.state === STATE_AWAITING_SASL_FINAL) {
                        const payload = this._readAuthMessageFrame('SASLResponse');
                        if (payload === null) return;
                        if (payload === 'ABORT') return;

                        const username = this.startupParams.user || 'postgres';
                        const result = this.scramSession.handleClientFinal(payload);
                        if (result.ok) {
                            this.authRateLimiter?.recordSuccess(this.remoteAddress, username);
                            debugLog('PGWire: SCRAM-SHA-256 authentication successful.');
                            this.socket.write(MessageBuilder.authenticationSASLFinal(result.serverFinalMessage));
                            if (!this.completeStartup()) {
                                return;
                            }
                        } else {
                            this.authRateLimiter?.recordFailure(this.remoteAddress, username);
                            getMetricsRegistry().recordConnectionRejected('auth_failed');
                            this._clearHandshakeTimer();
                            this.logger.error('PgWire SCRAM-SHA-256 authentication failed', { user: username });
                            this.socket.write(
                                MessageBuilder.errorResponse('FATAL', '28P01', `password authentication failed for user "${username}"`)
                            );
                            this.socket.end();
                            return;
                        }
                    } else {
                        // Serialize in-flight Simple Query ('Q') and Execute ('E') operations strictly in wire order,
                        // while allowing COPY IN frames ('d', 'c', 'f') or streaming replication feedback ('d', 'c') to flow.
                        if (this.pendingExecute && !this._activeCopyIn && !this.replicationHandler?.streaming) {
                            this._pauseSocketForFlowControl();
                            return;
                        }
                        if (this._activeCopyIn && this._isCopyInOverHighWater(this._activeCopyIn)) {
                            this._pauseSocketForFlowControl();
                            return;
                        }

                        // In Ready state, we read standard messages (Type: 1 byte, Length: 4 bytes)
                        if (this.buffer.length < 5) return;

                        const type = String.fromCharCode(this.buffer[0]);
                        const length = this.buffer.readUInt32BE(1);
                        if (length < 4 || length > 32 * 1024 * 1024) {
                            this.logger.error('PgWire client specified invalid message length', { length });
                            this.socket.end();
                            return;
                        }

                        if (this.buffer.length < 1 + length) return;

                        const payload = this.buffer.subarray(5, 1 + length);
                        this.buffer = this.buffer.subarray(1 + length);

                        if (this._activeCopyIn) {
                            if (type === 'd' || type === 'c' || type === 'f' || type === 'X') {
                                this._handleCopyInFrame(type, payload);
                            } else {
                                const protoErr = new Error(`Unexpected message type '${type}' during COPY FROM STDIN`);
                                protoErr.code = '08P01';
                                this._abortActiveCopyIn(protoErr);
                            }
                            continue;
                        }

                        if (this.replicationHandler?.streaming && (type === 'd' || type === 'c')) {
                            this.replicationHandler.handleCopyMessage(type, payload);
                            continue;
                        }

                        this.handleMessage(type, payload);
                    }
                } catch (err) {
                    this.logger.error('PgWire frame evaluation fault', { error: err.message });
                    this.socket.end();
                    return;
                }
            }
        } finally {
            this._draining = false;
        }
    }

    /**
     * Reads and validates a single `'p'`-framed authentication payload (PasswordMessage,
     * SASLInitialResponse, or SASLResponse) from the receive buffer.
     * @param {string} expectedLabel - Human-readable message label for diagnostic logs
     * @returns {Buffer|null|'ABORT'} Complete payload buffer, `null` when more bytes are needed, or `'ABORT'` on protocol error
     * @private
     */
    _readAuthMessageFrame(expectedLabel) {
        if (this.buffer.length < 5) return null;

        const type = String.fromCharCode(this.buffer[0]);
        const length = this.buffer.readUInt32BE(1);

        if (type !== 'p') {
            this.logger.error(`PgWire expected ${expectedLabel} ('p') during auth`, { got: type });
            this.socket.write(MessageBuilder.errorResponse('FATAL', '08P01', 'Expected password response'));
            this.socket.end();
            return 'ABORT';
        }

        if (length < 4 || length > 16 * 1024 * 1024) {
            this.logger.error(`PgWire invalid ${expectedLabel} length`, { length });
            this.socket.end();
            return 'ABORT';
        }

        if (this.buffer.length < 1 + length) return null;

        const payload = this.buffer.subarray(5, 1 + length);
        this.buffer = this.buffer.subarray(1 + length);
        return payload;
    }

    /**
     * Validates and resolves the target database from StartupMessage parameters.
     * Rejects explicit non-existent database names with FATAL SQLSTATE 3D000 and closes the socket.
     * When database is omitted or empty, uses `startupParams.user` if a matching database exists,
     * otherwise defaults to `'relational'`.
     * @returns {string|null} Resolved database name, or null if rejected
     */
    resolveStartupDatabase() {
        const dbManager = getDatabaseManager();
        const requestedDb = this.startupParams.database;

        if (requestedDb !== undefined && requestedDb !== '') {
            if (!dbManager.hasDatabase(requestedDb)) {
                this.logger.error('PgWire requested database does not exist', { database: requestedDb });
                this.socket.write(
                    MessageBuilder.errorResponse('FATAL', '3D000', `database "${requestedDb}" does not exist`)
                );
                this.socket.end();
                return null;
            }
            return requestedDb;
        }

        // PostgreSQL defaults omitted database to the user name when a matching database exists
        const startupUser = this.startupParams.user;
        if (startupUser && dbManager.hasDatabase(startupUser)) {
            return startupUser;
        }
        return 'relational';
    }

    /**
     * Upgrades the underlying raw TCP socket in-place to a server-side `tls.TLSSocket`
     * after responding with `'S'` to a PostgreSQL `SSLRequest`.
     * Uses a shared `SecureContext` with `tls.TLSSocket` directly instead of constructing
     * a throwaway `tls.Server` per connection.
     * @private
     */
    _upgradeSocketToTls() {
        const rawSocket = this.socket;
        if (typeof rawSocket.off === 'function') {
            rawSocket.off('data', this._onSocketData);
        } else {
            rawSocket.removeListener('data', this._onSocketData);
        }

        rawSocket.write(Buffer.from('S'));

        const secureContext = this.tlsConfig.secureContext || tls.createSecureContext({
            key: this.tlsConfig.key,
            cert: this.tlsConfig.cert,
            ...(this.tlsConfig.ca !== undefined ? { ca: this.tlsConfig.ca } : {}),
            minVersion: this.tlsConfig.minVersion || 'TLSv1.2'
        });

        const tlsSocket = new tls.TLSSocket(rawSocket, {
            isServer: true,
            secureContext,
            requestCert: Boolean(this.tlsConfig.requestCert),
            rejectUnauthorized: Boolean(this.tlsConfig.rejectUnauthorized)
        });

        tlsSocket.once('secure', () => {
            if (this.tlsConfig.rejectUnauthorized) {
                // Standalone TLSSocket instances do not run tls.Server's internal onServerSocketSecure
                // hook that populates .authorized, so inspect the underlying OpenSSL verifyError and peer cert.
                const verifyErr = typeof tlsSocket._handle?.verifyError === 'function'
                    ? tlsSocket._handle.verifyError()
                    : null;
                const peerCert = typeof tlsSocket.getPeerCertificate === 'function'
                    ? tlsSocket.getPeerCertificate()
                    : null;
                const hasPeerCert = Boolean(peerCert && Object.keys(peerCert).length > 0);
                const isAuthorized = Boolean(tlsSocket.authorized || (hasPeerCert && !verifyErr));
                if (!isAuthorized) {
                    this._clearHandshakeTimer();
                    cleanupSession(this.session);
                    this._resolveIdleWaiters();
                    const rawAuthErr = verifyErr || tlsSocket.authorizationError;
                    const authErr = rawAuthErr instanceof Error
                        ? rawAuthErr
                        : new Error(String(rawAuthErr || 'TLS client certificate unauthorized'));
                    tlsSocket.destroy(authErr);
                    return;
                }
            }
            this.socket = tlsSocket;
            this._socketPaused = false;
            this.isTlsUpgraded = true;
            if (this.session) {
                this.session.tls = true;
            }

            if (rawSocket.timeout > 0) {
                tlsSocket.setTimeout(rawSocket.timeout, () => {
                    tlsSocket.end();
                });
            }

            tlsSocket.on('data', this._onSocketData);
        });

        tlsSocket.on('error', (err) => {
            this._socketPaused = false;
            this._closeAllPortals();
            this._clearHandshakeTimer();
            this._clearIdleInTxTimer();
            cleanupSession(this.session);
            this._resolveIdleWaiters();
            this.logger.error('PgWire TLS error', { error: err.message });
            if (!tlsSocket.destroyed) {
                tlsSocket.destroy();
            }
        });

        tlsSocket.on('close', () => {
            this._socketPaused = false;
            this._closeAllPortals();
            this._clearHandshakeTimer();
            this._clearIdleInTxTimer();
            cleanupSession(this.session);
            this._resolveIdleWaiters();
        });
    }

    /**
     * Completes startup after authentication succeeds (or in trust mode): validates the target
     * database, checks per-role connection limits, sends AuthenticationOk, startup ParameterStatus
     * messages, BackendKeyData, and ReadyForQuery.
     * @returns {boolean} True when startup succeeded; false when connection was rejected and closed
     */
    completeStartup() {
        const targetDb = this.resolveStartupDatabase();
        if (targetDb === null) {
            this._clearHandshakeTimer();
            return false;
        }
        if (this.isShuttingDown) {
            this.terminateForShutdown(false);
            return false;
        }
        const replParam = this.startupParams.replication ? String(this.startupParams.replication).trim().toLowerCase() : '';
        const wantsReplication = replParam === 'true' || replParam === 'on' || replParam === 'yes' || replParam === '1' || replParam === 'database';

        const username = this.startupParams.user || 'postgres';
        const databaseManager = getDatabaseManager();
        const startupRoleRecord = databaseManager.getRole(username);
        const isNonTrustAuth = Boolean(this.authenticator && this.authenticator.method !== 'trust');
        const isStaticBootstrapUser = Boolean(
            this.authenticator?.user &&
            this.authenticator?.password &&
            username === this.authenticator.user
        );
        if (isNonTrustAuth && !startupRoleRecord && !isStaticBootstrapUser) {
            getMetricsRegistry().recordConnectionRejected('auth_failed');
            this._clearHandshakeTimer();
            this.socket.write(
                MessageBuilder.errorResponse('FATAL', '28P01', `password authentication failed for user "${username}"`)
            );
            this.socket.end();
            return false;
        }
        if (startupRoleRecord && startupRoleRecord.canLogin === false) {
            getMetricsRegistry().recordConnectionRejected('auth_failed');
            this._clearHandshakeTimer();
            this.socket.write(
                MessageBuilder.errorResponse('FATAL', '28000', `role "${username}" is not permitted to log in`)
            );
            this.socket.end();
            return false;
        }
        if (wantsReplication) {
            const roleRecord = startupRoleRecord;
            if (!roleRecord || (!roleRecord.isSuperuser && !roleRecord.canReplication)) {
                getMetricsRegistry().recordConnectionRejected('connect_denied');
                this._clearHandshakeTimer();
                this.socket.write(
                    MessageBuilder.errorResponse('FATAL', '42501', `must be superuser or replication role to start walsender`)
                );
                this.socket.end();
                return false;
            }
            this._clearHandshakeTimer();
            this.isReplicationSession = true;
            this.replicationHandler = new ReplicationHandler({
                socket: this.socket,
                databaseManager,
                writeWithBackpressure,
                backendPid: this.backendPid,
                usename: username,
                applicationName: this.startupParams.application_name || 'standby',
                clientAddr: this.remoteAddress
            });
            if (this.session) {
                this.session.currentDatabase = targetDb;
                this.session.user = username;
                this.session.authenticatedUser = username;
                this.session.currentRole = null;
            }
            this.state = STATE_AUTHENTICATED;
            this.socket.write(MessageBuilder.authenticationOk());
            this.sendStartupMessages();
            this.state = STATE_READY;
            this.socket.write(MessageBuilder.readyForQuery('I'));
            return true;
        }
        if (!hasDatabasePrivilege(databaseManager, targetDb, username, 'CONNECT')) {
            getMetricsRegistry().recordConnectionRejected('connect_denied');
            this._clearHandshakeTimer();
            this.socket.write(
                MessageBuilder.errorResponse('FATAL', '42501', `permission denied for database "${targetDb}"`)
            );
            this.socket.end();
            return false;
        }
        if (this.acquireRoleSlot) {
            const roleRecord = databaseManager.getRole(username);
            if (!this.acquireRoleSlot(username, roleRecord)) {
                getMetricsRegistry().recordConnectionRejected('role_limit');
                this._clearHandshakeTimer();
                this.socket.write(
                    MessageBuilder.errorResponse('FATAL', '53300', `too many connections for role "${username}"`)
                );
                this.socket.end();
                return false;
            }
        }
        this._clearHandshakeTimer();
        if (this.session) {
            this.session.currentDatabase = targetDb;
            this.session.user = username;
            this.session.authenticatedUser = username;
            this.session.currentRole = null;
        }
        this.state = STATE_AUTHENTICATED;
        this.socket.write(MessageBuilder.authenticationOk());
        this.sendStartupMessages();
        this.state = STATE_READY;
        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
        return true;
    }

    /**
     * Sends ParameterStatus and BackendKeyData messages between AuthenticationOk
     * and ReadyForQuery, informing the client about server configuration.
     */
    sendStartupMessages() {
        if (this.session && !this.session.currentDatabase) {
            this.session.currentDatabase = 'relational';
        }
        const gucs = GucRegistry.ensureSession(this.session);
        const dbManager = this.databaseManager || getDatabaseManager();
        syncSessionRoleState(this.session, gucs, dbManager);

        const startupGucKeys = [
            ['application_name', 'application_name'],
            ['client_encoding', 'client_encoding'],
            ['TimeZone', 'TimeZone'],
            ['timezone', 'TimeZone'],
            ['DateStyle', 'DateStyle'],
            ['datestyle', 'DateStyle'],
            ['IntervalStyle', 'intervalstyle'],
            ['intervalstyle', 'intervalstyle'],
            ['standard_conforming_strings', 'standard_conforming_strings'],
            ['default_transaction_read_only', 'default_transaction_read_only']
        ];
        for (const [startupKey, gucKey] of startupGucKeys) {
            if (this.startupParams[startupKey] !== undefined && this.startupParams[startupKey] !== '') {
                try {
                    gucs.set(gucKey, this.startupParams[startupKey]);
                } catch {
                    // Ignore invalid startup GUC overrides to preserve connection handshake
                }
            }
        }

        const isStandby = Boolean(dbManager?.isStandby?.());
        const ps = (name, value) => this.socket.write(MessageBuilder.parameterStatus(name, value));

        ps('server_version', gucs.get('server_version'));
        ps('server_encoding', gucs.get('server_encoding'));
        ps('integer_datetimes', gucs.get('integer_datetimes'));

        this._reportedParams.clear();
        for (const entry of TRACKED_PARAMETER_STATUS) {
            const val = this._resolveTrackedParamValue(entry, gucs, isStandby);
            this._reportedParams.set(entry.wireName, val);
            ps(entry.wireName, val);
        }

        ps('relational_version', RELATIONAL_VERSION);

        this.onRegisterBackend?.(this.backendPid, this.secretKey);
        this.socket.write(MessageBuilder.backendKeyData(this.backendPid, this.secretKey));
    }

    handleMessage(type, payload) {
        this._clearIdleInTxTimer();
        if (this.isShuttingDown && type !== 'X') {
            this.terminateForShutdown(false);
            return;
        }
        // Extended Query error recovery: discard all messages until Sync
        if (this.discardUntilSync && type !== 'S') {
            return;
        }

        switch (type) {
            case 'Q': {
                // Simple Query: the payload must be a null-terminated string
                if (payload.length === 0 || payload[payload.length - 1] !== 0) {
                    this.markTransactionFailed();
                    this.socket.write(MessageBuilder.errorResponse('ERROR', '08P01', 'Query message missing null terminator'));
                    this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                    this._armIdleInTxTimer();
                    break;
                }
                const query = payload.toString('utf8', 0, payload.length - 1);
                debugLog(`PGWire Query: ${query}`);

                if (this.isReplicationSession && this.replicationHandler) {
                    this.pendingExecute = true;
                    runWithDatabaseManager(this.databaseManager, () => this.replicationHandler.handleQuery(query))
                        .catch((err) => {
                            if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                                this.socket.write(MessageBuilder.errorResponse('ERROR', err.code || err.sqlState || 'XX000', err.message));
                                this.socket.write(MessageBuilder.readyForQuery('I'));
                            }
                        })
                        .finally(() => {
                            this.pendingExecute = false;
                            this._resumeSocketIfNeeded();
                            this._resolveIdleWaiters();
                            this.handleData(Buffer.alloc(0));
                        });
                    break;
                }

                // Pause draining buffered messages so pipelined Simple Queries execute strictly in FIFO order
                this.pendingExecute = true;
                this._pauseSocketForFlowControl();
                const statements = splitSimpleQueryStatements(query);
                if (statements.length > 1) {
                    this.executeMultiStatementSimpleQuery(statements);
                    break;
                }
                try {
                    const execOptions = this.onQueryHandler.length >= 3
                        ? {
                            streamCallbacks: this._createSimpleQueryStreamCallbacks(),
                            copyCallbacks: this._createCopyCallbacks()
                        }
                        : undefined;
                    const cb = async (error, result) => {
                        try {
                            if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                                const signal = this._getWriteSignal();
                                if (error) {
                                    const errCode = error.code || classifySqlState(error);
                                    await writeWithBackpressure(
                                        this.socket,
                                        MessageBuilder.errorResponse('ERROR', errCode, error.message, extractErrorDetails(error)),
                                        signal
                                    );
                                    await this._flushPendingNotifications(signal);
                                    await writeWithBackpressure(this.socket, MessageBuilder.readyForQuery(this.getTransactionStatus()), signal);
                                } else {
                                    await this.sendResult(result);
                                }
                            }
                        } catch {
                            // Socket closed or aborted during result delivery; close/error handler cleans up
                        } finally {
                            this.pendingExecute = false;
                            if (!this._terminatedForShutdown && this.socket && !this.socket.destroyed) {
                                this._armIdleInTxTimer();
                            }
                            this._resumeSocketIfNeeded();
                            this._resolveIdleWaiters();
                            this.handleData(Buffer.alloc(0));
                        }
                    };
                    if (execOptions) {
                        this.onQueryHandler(query, cb, execOptions);
                    } else {
                        this.onQueryHandler(query, cb);
                    }
                } catch (e) {
                    this.pendingExecute = false;
                    this._resumeSocketIfNeeded();
                    this.logger.error('Unhandled query error', { error: e.message });
                    this.markTransactionFailed();
                    if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                        this.socket.write(MessageBuilder.errorResponse('ERROR', 'XX000', e.message || 'Internal server error'));
                        this._flushPendingNotificationsSync();
                        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                        this._armIdleInTxTimer();
                    }
                    this._resolveIdleWaiters();
                }
                break;
            }
            case 'P': {
                this.handleParse(payload);
                break;
            }
            case 'B': {
                this.handleBind(payload);
                break;
            }
            case 'D': {
                this.handleDescribe(payload);
                break;
            }
            case 'E': {
                this.handleExecute(payload);
                break;
            }
            case 'S': {
                this.handleSync();
                break;
            }
            case 'C': {
                this.handleClose(payload);
                break;
            }
            case 'H': {
                // Flush: Node.js socket.write pushes data immediately, no buffering to flush
                break;
            }
            case 'd':
            case 'c':
            case 'f': {
                // Discard trailing COPY IN frames arriving after COPY aborted or finished on '\.'.
                break;
            }
            case 'X': {
                this._closeAllPortals();
                this.replicationHandler?.stop();
                cleanupSession(this.session);
                debugLog('PGWire: Terminate requested');
                this.socket.end();
                break;
            }
            default:
                this.logger.warn('PgWire unhandled message type', { type });
                this.socket.write(MessageBuilder.errorResponse('ERROR', '0A000', `Unsupported protocol message type: ${type}`));
                this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                this._armIdleInTxTimer();
                break;
        }
    }

    /**
     * Reads a null-terminated string from a buffer at the given offset.
     * @param {Buffer} buf
     * @param {number} offset
     * @returns {{ value: string, nextOffset: number }}
     */
    readCString(buf, offset) {
        const nullIdx = buf.indexOf(0, offset);
        if (nullIdx === -1) {
            return { value: buf.toString('utf8', offset), nextOffset: buf.length };
        }
        return { value: buf.toString('utf8', offset, nullIdx), nextOffset: nullIdx + 1 };
    }

    /**
     * Handles Parse message: parses and binds the statement, infers parameter OIDs and
     * output column descriptors, and stores the prepared statement without executing it.
     * Format: (string stmtName\0) (string sql\0) (int16 numParamTypes) (int32 paramOid)...
     * @param {Buffer} payload
     */
    handleParse(payload) {
        try {
            let offset = 0;

            const stmtName = this.readCString(payload, offset);
            offset = stmtName.nextOffset;

            if (stmtName.value !== '' && this.preparedStatements.has(stmtName.value)) {
                const err = new Error(`prepared statement "${stmtName.value}" already exists`);
                err.code = '42P05';
                throw err;
            }
            if (!this.preparedStatements.has(stmtName.value) && this.preparedStatements.size >= this.maxPreparedStatements) {
                const err = new Error(`too many prepared statements (limit: ${this.maxPreparedStatements})`);
                err.code = '53200';
                throw err;
            }

            const sql = this.readCString(payload, offset);
            offset = sql.nextOffset;

            let paramCount = 0;
            const clientParamOids = [];
            if (offset + 2 <= payload.length) {
                paramCount = payload.readInt16BE(offset);
                offset += 2;
                if (paramCount < 0 || offset + paramCount * 4 > payload.length) {
                    const err = new Error('Parse message truncated while reading parameter type OIDs');
                    err.code = '08P01';
                    throw err;
                }
                for (let i = 0; i < paramCount; i++) {
                    clientParamOids.push(payload.readUInt32BE(offset));
                    offset += 4;
                }
            }

            const metadata = QueryProxy.describeStatement(sql.value, this.session, clientParamOids);

            this.preparedStatements.set(stmtName.value, {
                sql: sql.value,
                clientParamOids,
                clientParamTypes: clientParamOids.map(oid => oidToInternalType(oid)),
                paramOids: metadata.paramOids,
                inferredParamTypes: metadata.inferredParamTypes,
                resultFields: metadata.resultFields,
                isEmpty: metadata.isEmpty
            });

            this.socket.write(MessageBuilder.parseComplete());
        } catch (err) {
            const errCode = err.code || classifySqlState(err);
            if (isPgWireDebugEnabled() || errCode === 'XX000') {
                this.logger.error('PgWire Parse error', { error: err.message, sqlstate: errCode });
            }
            this.markTransactionFailed();
            this.discardUntilSync = true;
            this.socket.write(MessageBuilder.errorResponse('ERROR', errCode, err.message, extractErrorDetails(err)));
        }
    }

    /**
     * Handles Bind message: decodes text/binary parameters natively (with zero SQL string
     * interpolation), parses result format codes, and creates an executable portal.
     * Format: (string portalName\0) (string stmtName\0)
     *         (int16 numFormatCodes) (int16 formatCode)...
     *         (int16 numParams) (int32 paramLen, bytes paramData)...
     *         (int16 numResultFormatCodes) (int16 formatCode)...
     * @param {Buffer} payload
     */
    handleBind(payload) {
        try {
            let offset = 0;

            const portalName = this.readCString(payload, offset);
            offset = portalName.nextOffset;

            if (portalName.value !== '' && this.portals.has(portalName.value)) {
                const err = new Error(`cursor "${portalName.value}" already exists`);
                err.code = '42P03';
                throw err;
            }
            if (!this.portals.has(portalName.value) && this.portals.size >= this.maxPortals) {
                const err = new Error(`too many portals (limit: ${this.maxPortals})`);
                err.code = '53200';
                throw err;
            }

            const stmtName = this.readCString(payload, offset);
            offset = stmtName.nextOffset;

            const rawStmt = this.preparedStatements.get(stmtName.value);
            if (!rawStmt) {
                const err = new Error(`Prepared statement "${stmtName.value}" does not exist`);
                err.code = '26000';
                throw err;
            }
            const stmt = this._ensureWireStmtMetadata(rawStmt);

            let numFormatCodes = 0;
            if (offset + 2 <= payload.length) {
                numFormatCodes = payload.readInt16BE(offset);
                offset += 2;
            }
            if (numFormatCodes < 0 || offset + numFormatCodes * 2 > payload.length) {
                const err = new Error('Bind message truncated while reading parameter format codes');
                err.code = '08P01';
                throw err;
            }
            const formatCodes = [];
            for (let i = 0; i < numFormatCodes; i++) {
                const fc = payload.readInt16BE(offset);
                if (fc !== 0 && fc !== 1) {
                    const err = new Error(`Unsupported parameter format code: ${fc}`);
                    err.code = '08P01';
                    throw err;
                }
                formatCodes.push(fc);
                offset += 2;
            }

            let numParams = 0;
            if (offset + 2 <= payload.length) {
                numParams = payload.readInt16BE(offset);
                offset += 2;
            }
            if (numParams < 0) {
                const err = new Error(`Invalid parameter count in Bind message: ${numParams}`);
                err.code = '08P01';
                throw err;
            }
            if (numFormatCodes > 1 && numFormatCodes !== numParams) {
                const err = new Error(`Bind message has ${numFormatCodes} format codes for ${numParams} parameters`);
                err.code = '08P01';
                throw err;
            }
            const expectedParams = stmt.paramOids.length;
            if (numParams !== expectedParams) {
                const err = new Error(
                    `Bind message supplies ${numParams} parameters, but prepared statement "${stmtName.value}" requires ${expectedParams}`
                );
                err.code = '08P01';
                throw err;
            }

            const params = [];
            for (let i = 0; i < numParams; i++) {
                if (offset + 4 > payload.length) {
                    const err = new Error('Bind message truncated while reading parameter length');
                    err.code = '08P01';
                    throw err;
                }
                const paramLen = payload.readInt32BE(offset);
                offset += 4;

                const clientOid = stmt.clientParamOids?.[i] ?? 0;
                const inferredType = stmt.inferredParamTypes?.[i] ?? null;
                const effectiveBinaryOid = clientOid || (inferredType ? resolveFieldDescriptor(inferredType).typeOid : 0);
                const fc = resolveFormatCode(formatCodes, i);

                if (paramLen === -1) {
                    params.push({
                        value: null,
                        oid: effectiveBinaryOid,
                        format: fc,
                        dataType: clientOid ? oidToInternalType(clientOid) : inferredType
                    });
                } else {
                    if (paramLen < 0 || offset + paramLen > payload.length) {
                        const err = new Error(`Invalid parameter length ${paramLen} for parameter $${i + 1}`);
                        err.code = '08P01';
                        throw err;
                    }
                    const slice = payload.subarray(offset, offset + paramLen);
                    offset += paramLen;

                    if (fc === 1) {
                        if (effectiveBinaryOid === 0) {
                            const err = new Error(
                                `Parameter $${i + 1} uses binary format but has no type OID; ` +
                                'specify parameter types in the Parse message'
                            );
                            err.code = '08P01';
                            throw err;
                        }
                        const decoded = readBinaryParam(slice, effectiveBinaryOid);
                        params.push({
                            value: decoded,
                            oid: effectiveBinaryOid,
                            format: 1,
                            dataType: oidToInternalType(effectiveBinaryOid) || inferredType
                        });
                    } else {
                        params.push({
                            value: slice.toString('utf8'),
                            oid: clientOid,
                            format: 0,
                            dataType: clientOid ? oidToInternalType(clientOid) : null
                        });
                    }
                }
            }

            // Read trailing result column format codes (0 = all text, 1 = applies to all, N = per column)
            const resultFormatCodes = [];
            if (offset + 2 <= payload.length) {
                const numResultFormatCodes = payload.readInt16BE(offset);
                offset += 2;
                if (numResultFormatCodes < 0 || offset + numResultFormatCodes * 2 > payload.length) {
                    const err = new Error('Bind message truncated while reading result format codes');
                    err.code = '08P01';
                    throw err;
                }
                for (let i = 0; i < numResultFormatCodes; i++) {
                    const rfc = payload.readInt16BE(offset);
                    if (rfc !== 0 && rfc !== 1) {
                        const err = new Error(`Unsupported result format code: ${rfc}`);
                        err.code = '08P01';
                        throw err;
                    }
                    resultFormatCodes.push(rfc);
                    offset += 2;
                }
            }

            let portalResultFields = null;
            if (stmt.resultFields !== null) {
                if (resultFormatCodes.length > 1 && resultFormatCodes.length !== stmt.resultFields.length) {
                    const err = new Error(
                        `Bind message has ${resultFormatCodes.length} result format codes for ${stmt.resultFields.length} columns`
                    );
                    err.code = '08P01';
                    throw err;
                }
                portalResultFields = stmt.resultFields.map((field, idx) => ({
                    ...field,
                    formatCode: resolveFormatCode(resultFormatCodes, idx)
                }));
            }

            if (portalName.value === '' && this.portals.has('')) {
                this._closePortal('');
            }

            this.portals.set(portalName.value, {
                sql: stmt.sql,
                stmtName: stmtName.value,
                params,
                clientParamOids: stmt.clientParamOids,
                resultFormatCodes,
                resultFields: portalResultFields,
                isEmpty: stmt.isEmpty,
                completed: false,
                commandTag: null,
                cursor: null,
                cursorFields: null,
                pendingRows: null,
                pendingTag: null,
                pendingFields: null
            });

            this.socket.write(MessageBuilder.bindComplete());
        } catch (err) {
            const errCode = err.code || classifySqlState(err);
            if (isPgWireDebugEnabled() || errCode === 'XX000') {
                this.logger.error('PgWire Bind error', { error: err.message, sqlstate: errCode });
            }
            this.markTransactionFailed();
            this.discardUntilSync = true;
            this.socket.write(MessageBuilder.errorResponse('ERROR', errCode, err.message, extractErrorDetails(err)));
        }
    }

    /**
     * Handles Describe message: returns ParameterDescription + RowDescription/NoData for
     * statements ('S'), or RowDescription (with Bind result format codes) / NoData for portals ('P').
     * Format: (byte type) (string name\0) where type is 'S' (statement) or 'P' (portal)
     * @param {Buffer} payload
     */
    handleDescribe(payload) {
        try {
            const descType = String.fromCharCode(payload[0]);
            const name = this.readCString(payload, 1);

            if (descType === 'S') {
                const rawStmt = this.preparedStatements.get(name.value);
                if (!rawStmt) {
                    const err = new Error(`Prepared statement "${name.value}" does not exist`);
                    err.code = '26000';
                    throw err;
                }
                const stmt = this._ensureWireStmtMetadata(rawStmt);

                // Re-describe against live catalog so schema/search_path changes since Parse are reflected
                const metadata = QueryProxy.describeStatement(stmt.sql, this.session, stmt.clientParamOids);
                stmt.paramOids = metadata.paramOids;
                stmt.inferredParamTypes = metadata.inferredParamTypes;
                stmt.resultFields = metadata.resultFields;
                stmt.isEmpty = metadata.isEmpty;

                this.socket.write(MessageBuilder.parameterDescription(stmt.paramOids));

                if (stmt.resultFields !== null) {
                    // Statement Describe always reports format code 0 (text) before Bind selects result formats
                    const textFields = stmt.resultFields.map(f => ({ ...f, formatCode: 0 }));
                    this.socket.write(MessageBuilder.rowDescription(textFields));
                } else {
                    this.socket.write(MessageBuilder.noData());
                }
            } else if (descType === 'P') {
                const portal = this.portals.get(name.value);
                if (!portal) {
                    const err = new Error(`Portal "${name.value}" does not exist`);
                    err.code = '34000';
                    throw err;
                }

                const metadata = QueryProxy.describeStatement(portal.sql, this.session, portal.clientParamOids);
                if (metadata.resultFields !== null) {
                    const fields = metadata.resultFields.map((f, idx) => ({
                        ...f,
                        formatCode: resolveFormatCode(portal.resultFormatCodes, idx)
                    }));
                    portal.resultFields = fields;
                    this.socket.write(MessageBuilder.rowDescription(fields));
                } else {
                    portal.resultFields = null;
                    this.socket.write(MessageBuilder.noData());
                }
            } else {
                const err = new Error(`Invalid Describe target type: ${descType}`);
                err.code = '08P01';
                throw err;
            }
        } catch (err) {
            const errCode = err.code || classifySqlState(err);
            if (isPgWireDebugEnabled() || errCode === 'XX000') {
                this.logger.error('PgWire Describe error', { error: err.message, sqlstate: errCode });
            }
            this.markTransactionFailed();
            this.discardUntilSync = true;
            this.socket.write(MessageBuilder.errorResponse('ERROR', errCode, err.message, extractErrorDetails(err)));
        }
    }

    /**
     * Handles Execute message: runs a bound portal (or resumes a suspended portal)
     * and emits DataRow(s) + CommandComplete / PortalSuspended without emitting RowDescription.
     * Format: (string portalName\0) (int32 maxRows)
     * @param {Buffer} payload
     */
    handleExecute(payload) {
        try {
            const portalName = this.readCString(payload, 0);
            const maxRows = (portalName.nextOffset + 4 <= payload.length)
                ? payload.readInt32BE(portalName.nextOffset)
                : 0;

            const portal = this.portals.get(portalName.value);
            if (!portal) {
                const err = new Error(`Portal "${portalName.value}" does not exist`);
                err.code = '34000';
                throw err;
            }

            if (portal.completed) {
                if (portal.isEmpty) {
                    this.socket.write(MessageBuilder.emptyQueryResponse());
                } else {
                    this.socket.write(MessageBuilder.commandComplete(toExhaustedPortalTag(portal.commandTag)));
                }
                return;
            }

            if (portal.cursor) {
                this.pendingExecute = true;
                this._pauseSocketForFlowControl();
                this._emitPortalCursorBatch(portal, maxRows)
                    .catch((err) => {
                        this._closePortalCursor(portal);
                        this.markTransactionFailed();
                        if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                            const errCode = err.code || classifySqlState(err);
                            this.discardUntilSync = true;
                            this.socket.write(
                                MessageBuilder.errorResponse('ERROR', errCode, err.message, extractErrorDetails(err))
                            );
                        }
                    })
                    .finally(() => {
                        this.pendingExecute = false;
                        this._resumeSocketIfNeeded();
                        this._resolveIdleWaiters();
                        this.handleData(Buffer.alloc(0));
                    });
                return;
            }

            if (portal.pendingRows !== null) {
                this.pendingExecute = true;
                this._pauseSocketForFlowControl();
                this._emitPortalBatch(portal, maxRows)
                    .catch((err) => {
                        if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                            const errCode = err.code || classifySqlState(err);
                            this.discardUntilSync = true;
                            this.socket.write(
                                MessageBuilder.errorResponse('ERROR', errCode, err.message, extractErrorDetails(err))
                            );
                        }
                    })
                    .finally(() => {
                        this.pendingExecute = false;
                        this._resumeSocketIfNeeded();
                        this._resolveIdleWaiters();
                        this.handleData(Buffer.alloc(0));
                    });
                return;
            }

            debugLog(`PGWire Execute: ${portal.sql}`);

            const execOptions = {
                params: portal.params,
                paramOids: portal.clientParamOids,
                copyCallbacks: this._createCopyCallbacks(),
                ...(maxRows === 0
                    ? { streamCallbacks: this._createExtendedQueryStreamCallbacks(portal) }
                    : { portalMaxRows: maxRows })
            };

            const onComplete = async (error, result) => {
                try {
                    if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                        const signal = this._getWriteSignal();
                        if (error) {
                            const errCode = error.code || classifySqlState(error);
                            this.discardUntilSync = true;
                            await writeWithBackpressure(
                                this.socket,
                                MessageBuilder.errorResponse('ERROR', errCode, error.message, extractErrorDetails(error)),
                                signal
                            );
                        } else {
                            await this.sendExecuteResult(result, portal, maxRows);
                        }
                    } else if (result?.portalCursor) {
                        result.portalCursor.close?.().catch?.(() => {});
                    }
                } catch (err) {
                    this._closePortalCursor(portal);
                    if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                        const errCode = err?.code || classifySqlState(err);
                        this.markTransactionFailed();
                        this.discardUntilSync = true;
                        try {
                            this.socket.write(
                                MessageBuilder.errorResponse('ERROR', errCode, err?.message || 'Internal server error', extractErrorDetails(err))
                            );
                        } catch {
                            // Socket closed during error delivery
                        }
                    }
                } finally {
                    this.pendingExecute = false;
                    this._resumeSocketIfNeeded();
                    this._resolveIdleWaiters();
                    // Resume processing buffered messages (e.g. the pending Sync)
                    this.handleData(Buffer.alloc(0));
                }
            };

            // Pause the message loop so Sync doesn't fire before results are sent
            this.pendingExecute = true;
            this._pauseSocketForFlowControl();
            if (portal.params.length > 0 && this.onQueryHandler.length < 3) {
                // Legacy 2-argument handlers ignore the options parameter; route directly so native params are preserved
                QueryProxy.execute(portal.sql, this.session, onComplete, execOptions);
            } else {
                this.onQueryHandler(portal.sql, onComplete, execOptions);
            }
        } catch (e) {
            this.pendingExecute = false;
            this._resumeSocketIfNeeded();
            const errCode = e.code || classifySqlState(e);
            if (isPgWireDebugEnabled() || errCode === 'XX000') {
                this.logger.error('PgWire Execute error', { error: e.message, sqlstate: errCode });
            }
            this.markTransactionFailed();
            this.discardUntilSync = true;
            if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                this.socket.write(
                    MessageBuilder.errorResponse('ERROR', errCode, e.message || 'Internal server error', extractErrorDetails(e))
                );
            }
            this._resolveIdleWaiters();
        }
    }

    /**
     * Streams up to `maxRows` rows directly from a portal's suspended async cursor
     * under TCP backpressure, emitting `PortalSuspended` if more rows remain or
     * `CommandComplete` once exhausted.
     * @param {Object} portal
     * @param {number} maxRows - 0 for all remaining rows
     */
    async _emitPortalCursorBatch(portal, maxRows) {
        const signal = this._getWriteSignal();
        const fields = portal.cursorFields;
        const { suspended, commandTag } = await portal.cursor.fetch(maxRows, (row) =>
            writeWithBackpressure(this.socket, MessageBuilder.dataRow(row, fields), signal)
        );
        if (suspended) {
            await writeWithBackpressure(this.socket, MessageBuilder.portalSuspended(), signal);
        } else {
            this._closePortalCursor(portal);
            portal.completed = true;
            portal.commandTag = commandTag;
            await this._emitChangedParameterStatuses(signal);
            await writeWithBackpressure(this.socket, MessageBuilder.commandComplete(commandTag), signal);
        }
    }

    /**
     * Emits the next batch of rows from a suspended portal under socket backpressure
     * and completes or re-suspends it.
     * @param {Object} portal
     * @param {number} maxRows - 0 for unlimited remaining rows
     */
    async _emitPortalBatch(portal, maxRows) {
        const signal = this._getWriteSignal();
        const batch = (maxRows > 0)
            ? portal.pendingRows.splice(0, maxRows)
            : portal.pendingRows.splice(0);

        for (const row of batch) {
            // eslint-disable-next-line no-await-in-loop
            await writeWithBackpressure(this.socket, MessageBuilder.dataRow(row, portal.pendingFields), signal);
        }

        if (portal.pendingRows.length > 0) {
            await writeWithBackpressure(this.socket, MessageBuilder.portalSuspended(), signal);
        } else {
            const tag = portal.pendingTag;
            portal.pendingRows = null;
            portal.pendingTag = null;
            portal.pendingFields = null;
            portal.completed = true;
            portal.commandTag = tag;
            await this._emitChangedParameterStatuses(signal);
            await writeWithBackpressure(this.socket, MessageBuilder.commandComplete(tag), signal);
        }
    }

    /**
     * Handles Sync message: ends the extended query sequence.
     * Clears error state and sends ReadyForQuery.
     */
    handleSync() {
        this.discardUntilSync = false;
        this._flushPendingNotificationsSync();
        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
        this._armIdleInTxTimer();
    }

    /**
     * Handles Close message: removes a prepared statement or portal.
     * Format: (byte type) (string name\0) where type is 'S' or 'P'
     * @param {Buffer} payload
     */
    handleClose(payload) {
        try {
            const closeType = String.fromCharCode(payload[0]);
            const name = this.readCString(payload, 1);

            if (closeType === 'S') {
                this.preparedStatements.delete(name.value);
            } else if (closeType === 'P') {
                this._closePortal(name.value);
            } else {
                const err = new Error(`Invalid Close target type: ${closeType}`);
                err.code = '08P01';
                throw err;
            }

            this.socket.write(MessageBuilder.closeComplete());
        } catch (err) {
            const errCode = err.code || classifySqlState(err);
            if (isPgWireDebugEnabled() || errCode === 'XX000') {
                this.logger.error('PgWire Close error', { error: err.message, sqlstate: errCode });
            }
            this.markTransactionFailed();
            this.discardUntilSync = true;
            this.socket.write(MessageBuilder.errorResponse('ERROR', errCode, err.message, extractErrorDetails(err)));
        }
    }

    /**
     * Builds RowDescription field descriptors from a query result object.
     * @param {{ column_names: string[], column_types?: string[], table_oids?: number[], column_attr_nums?: number[] }} result
     * @returns {Array<{name: string, tableOid: number, columnAttrNum: number, typeOid: number, typeLen: number, typeMod: number}>}
     */
    buildFields(result) {
        const columnTypes = result.column_types || [];
        const tableOids = result.table_oids || [];
        const columnAttrNums = result.column_attr_nums || [];
        return result.column_names.map((name, i) => ({
            name,
            tableOid: tableOids[i] ?? 0,
            columnAttrNum: columnAttrNums[i] ?? 0,
            ...resolveFieldDescriptor(columnTypes[i])
        }));
    }

    /**
     * Sends result for an Extended Query Execute command.
     * Per PostgreSQL v3 protocol, Execute NEVER emits RowDescription (clients obtain it
     * via Describe('S') or Describe('P')) and NEVER emits ReadyForQuery (sent on Sync).
     * @param {*} result
     * @param {Object|null} [portal=null]
     * @param {number} [maxRows=0]
     */
    _writeResultNotice(result) {
        const notice = result?.notice;
        if (!notice) return;

        // Enforce client_min_messages threshold before emitting asynchronous notices on the wire
        const severityRanks = {
            debug5: 0,
            debug4: 1,
            debug3: 2,
            debug2: 3,
            debug1: 4,
            log: 5,
            info: 6,
            notice: 6,
            warning: 7,
            error: 8
        };
        const minLevel = GucRegistry.ensureSession(this.session).get('client_min_messages') || 'notice';
        const minRank = severityRanks[String(minLevel).toLowerCase()] ?? 6;
        const msgRank = severityRanks[String(notice.severity || 'NOTICE').toLowerCase()] ?? 6;
        if (msgRank >= minRank) {
            this.socket.write(MessageBuilder.noticeResponse(
                notice.severity || 'NOTICE',
                notice.code || '00000',
                notice.message || ''
            ));
        }
    }

    async sendExecuteResult(result, portal = null, maxRows = 0) {
        const signal = this._getWriteSignal();
        if (result?.portalCursor && portal) {
            const meta = result.portalCursor.meta;
            const baseFields = (portal.resultFields && portal.resultFields.length === meta.column_names.length)
                ? portal.resultFields
                : this.buildFields(meta);
            const formatCodes = portal.resultFormatCodes || [];
            portal.cursor = result.portalCursor;
            portal.cursorFields = baseFields.map((field, i) => ({
                ...field,
                formatCode: resolveFormatCode(formatCodes, i)
            }));
            await this._emitPortalCursorBatch(portal, maxRows);
            return;
        }
        if (result?.streamed || result?.copyCompleted) {
            const tag = result.command || 'SELECT 0';
            if (portal) {
                portal.completed = true;
                portal.commandTag = tag;
            }
            this._writeResultNotice(result);
            await this._emitChangedParameterStatuses(signal);
            if (this.socket && !this.socket.destroyed) {
                await writeWithBackpressure(
                    this.socket,
                    MessageBuilder.commandComplete(tag),
                    signal
                );
            }
            return;
        }
        if (Array.isArray(result) && result.length === 0) {
            if (portal) {
                portal.completed = true;
                portal.commandTag = null;
            }
            await writeWithBackpressure(this.socket, MessageBuilder.emptyQueryResponse(), signal);
            return;
        }

        let tag = 'SELECT 0';
        if (result && Array.isArray(result.rows) && result.column_names) {
            const baseFields = (portal?.resultFields && portal.resultFields.length === result.column_names.length)
                ? portal.resultFields
                : this.buildFields(result);
            const formatCodes = portal?.resultFormatCodes || [];
            const fields = baseFields.map((field, i) => ({
                ...field,
                formatCode: resolveFormatCode(formatCodes, i)
            }));

            tag = (result.command && !['SELECT_STATEMENT', 'SET_OPERATION'].includes(result.command))
                ? result.command
                : `SELECT ${result.rows.length}`;

            if (portal && maxRows > 0 && result.rows.length > maxRows) {
                const firstBatch = result.rows.slice(0, maxRows);
                for (const row of firstBatch) {
                    // eslint-disable-next-line no-await-in-loop
                    await writeWithBackpressure(this.socket, MessageBuilder.dataRow(row, fields), signal);
                }
                portal.pendingRows = result.rows.slice(maxRows);
                portal.pendingTag = tag;
                portal.pendingFields = fields;
                await writeWithBackpressure(this.socket, MessageBuilder.portalSuspended(), signal);
                return;
            }

            for (const row of result.rows) {
                // eslint-disable-next-line no-await-in-loop
                await writeWithBackpressure(this.socket, MessageBuilder.dataRow(row, fields), signal);
            }
        } else if (result && result.status === 'ok') {
            tag = result.command || 'SUCCESS';
        }

        if (portal) {
            portal.completed = true;
            portal.commandTag = tag;
        }
        this._writeResultNotice(result);
        await this._emitChangedParameterStatuses(signal);
        await writeWithBackpressure(this.socket, MessageBuilder.commandComplete(tag), signal);
    }

    /**
     * Executes a sequence of Simple Query statements one by one, emitting
     * RowDescription/DataRow/CommandComplete for each and a single ReadyForQuery
     * at the end (stopping immediately on the first error per PostgreSQL v3 protocol).
     * When not already inside a transaction and the first statement is not an explicit
     * `BEGIN` / `START TRANSACTION`, wraps the batch in an implicit transaction block so
     * a mid-batch failure atomically rolls back earlier statements in the string.
     * @param {string[]} statements - Non-empty SQL statements
     */
    executeMultiStatementSimpleQuery(statements) {
        let index = 0;
        let implicitTx = null;

        const finishBatch = () => {
            this.pendingExecute = false;
            if (!this._terminatedForShutdown && this.socket && !this.socket.destroyed) {
                this._armIdleInTxTimer();
            }
            this._resumeSocketIfNeeded();
            this._resolveIdleWaiters();
            this.handleData(Buffer.alloc(0));
        };

        const rollbackImplicitIfActive = async () => {
            if (implicitTx && this.session?.transaction === implicitTx) {
                implicitTx = null;
                try {
                    await runWithDatabaseManager(this.databaseManager, () =>
                        executeSql({ type: 'ROLLBACK_TRANSACTION' }, this.session)
                    );
                } catch {
                    // Best-effort rollback of implicit multi-statement transaction
                }
            }
        };

        const runNext = () => {
            if (index >= statements.length) {
                const signal = this._getWriteSignal();
                Promise.resolve()
                    .then(async () => {
                        if (implicitTx && this.session?.transaction === implicitTx) {
                            implicitTx = null;
                            try {
                                await runWithDatabaseManager(this.databaseManager, () =>
                                    executeSql({ type: 'COMMIT_TRANSACTION' }, this.session)
                                );
                            } catch (commitErr) {
                                if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                                    const errCode = commitErr.code || classifySqlState(commitErr);
                                    await this._emitChangedParameterStatuses(signal);
                                    await writeWithBackpressure(
                                        this.socket,
                                        MessageBuilder.errorResponse('ERROR', errCode, commitErr.message, extractErrorDetails(commitErr)),
                                        signal
                                    );
                                    await this._flushPendingNotifications(signal);
                                    await writeWithBackpressure(
                                        this.socket,
                                        MessageBuilder.readyForQuery(this.getTransactionStatus()),
                                        signal
                                    );
                                }
                                return;
                            }
                        }
                        if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                            await this._emitChangedParameterStatuses(signal);
                            await this._flushPendingNotifications(signal);
                            await writeWithBackpressure(
                                this.socket,
                                MessageBuilder.readyForQuery(this.getTransactionStatus()),
                                signal
                            );
                        }
                    })
                    .catch(() => {})
                    .finally(finishBatch);
                return;
            }

            const stmt = statements[index++];
            try {
                const execOptions = this.onQueryHandler.length >= 3
                    ? {
                        streamCallbacks: this._createSimpleQueryStreamCallbacks(),
                        copyCallbacks: this._createCopyCallbacks()
                    }
                    : undefined;
                const cb = async (error, result) => {
                    if (error) {
                        try {
                            await rollbackImplicitIfActive();
                            if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                                const signal = this._getWriteSignal();
                                const errCode = error.code || classifySqlState(error);
                                await this._emitChangedParameterStatuses(signal);
                                await writeWithBackpressure(
                                    this.socket,
                                    MessageBuilder.errorResponse('ERROR', errCode, error.message, extractErrorDetails(error)),
                                    signal
                                );
                                await writeWithBackpressure(this.socket, MessageBuilder.readyForQuery(this.getTransactionStatus()), signal);
                            }
                        } catch {
                            // Socket closed or aborted during error delivery
                        } finally {
                            finishBatch();
                        }
                        return;
                    }
                    try {
                        await this.sendSingleStatementResult(result);
                    } catch {
                        await rollbackImplicitIfActive();
                        this.pendingExecute = false;
                        this._resumeSocketIfNeeded();
                        this._resolveIdleWaiters();
                        return;
                    }
                    runNext();
                };
                if (execOptions) {
                    this.onQueryHandler(stmt, cb, execOptions);
                } else {
                    this.onQueryHandler(stmt, cb);
                }
            } catch (e) {
                Promise.resolve(rollbackImplicitIfActive()).finally(() => {
                    this.pendingExecute = false;
                    this._resumeSocketIfNeeded();
                    this.logger.error('Unhandled query error', { error: e.message });
                    this.markTransactionFailed();
                    if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                        this.socket.write(
                            MessageBuilder.errorResponse('ERROR', 'XX000', e.message || 'Internal server error', extractErrorDetails(e))
                        );
                        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                        this._armIdleInTxTimer();
                    }
                    this._resolveIdleWaiters();
                    this.handleData(Buffer.alloc(0));
                });
            }
        };

        const needsImplicitTx = Boolean(
            this.session &&
            !this.session.transaction &&
            !startsWithExplicitTxStart(statements[0])
        );
        if (needsImplicitTx) {
            runWithDatabaseManager(this.databaseManager, () =>
                executeSql({ type: 'BEGIN_TRANSACTION' }, this.session)
            )
                .then(() => {
                    implicitTx = this.session.transaction;
                    runNext();
                })
                .catch((err) => {
                    if (this.socket && !this.socket.destroyed && !this._terminatedForShutdown) {
                        const errCode = err.code || classifySqlState(err);
                        this.socket.write(
                            MessageBuilder.errorResponse('ERROR', errCode, err.message, extractErrorDetails(err))
                        );
                        this.socket.write(MessageBuilder.readyForQuery(this.getTransactionStatus()));
                    }
                    finishBatch();
                });
        } else {
            runNext();
        }
    }

    /**
     * Builds streaming callbacks for Simple Query execution, writing RowDescription once
     * before the first row and each DataRow with TCP backpressure.
     * @returns {{ onMeta: (meta: Object) => Promise<void>, onRow: (values: Array<*>) => Promise<void> }}
     * @private
     */
    _createSimpleQueryStreamCallbacks() {
        return {
            onMeta: (meta) => {
                const fields = this.buildFields(meta);
                return writeWithBackpressure(this.socket, MessageBuilder.rowDescription(fields), this._getWriteSignal());
            },
            onRow: (values) => {
                return writeWithBackpressure(this.socket, MessageBuilder.dataRow(values), this._getWriteSignal());
            }
        };
    }

    /**
     * Builds streaming callbacks for Extended Query Execute (`maxRows === 0`).
     * Captures portal format codes from `onMeta` without emitting RowDescription and
     * streams DataRows under socket backpressure.
     * @param {Object} portal - Bound portal descriptor
     * @returns {{ onMeta: (meta: Object) => void, onRow: (values: Array<*>) => Promise<void> }}
     * @private
     */
    _createExtendedQueryStreamCallbacks(portal) {
        let fields = null;
        return {
            onMeta: (meta) => {
                const baseFields = (portal?.resultFields && portal.resultFields.length === meta.column_names.length)
                    ? portal.resultFields
                    : this.buildFields(meta);
                const formatCodes = portal?.resultFormatCodes || [];
                fields = baseFields.map((field, i) => ({
                    ...field,
                    formatCode: resolveFormatCode(formatCodes, i)
                }));
            },
            onRow: (values) => {
                return writeWithBackpressure(this.socket, MessageBuilder.dataRow(values, fields), this._getWriteSignal());
            }
        };
    }

    /**
     * Handle an inbound PgWire frame while `COPY FROM STDIN` is active (`'d'`, `'c'`, `'f'`, or `'X'`).
     * @param {string} type - Frame type byte
     * @param {Buffer} payload - Frame payload bytes
     * @private
     */
    _handleCopyInFrame(type, payload) {
        const copyState = this._activeCopyIn;
        if (!copyState) return;

        if (type === 'd') {
            const copyBuf = Buffer.from(payload);
            copyState.queue.push(copyBuf);
            copyState.queuedBytes += copyBuf.length;
            if (this._isCopyInOverHighWater(copyState)) {
                this._pauseSocketForFlowControl();
            }
        } else if (type === 'c') {
            copyState.done = true;
        } else if (type === 'f') {
            const msg = this.readCString(payload, 0).value;
            const err = new Error(msg || 'COPY failed by client');
            err.code = '57014';
            copyState.failError = err;
            copyState.done = true;
        } else if (type === 'X') {
            copyState.failError = new Error('Client terminated connection during COPY FROM STDIN');
            copyState.done = true;
            cleanupSession(this.session);
            this.socket.end();
        }

        if (copyState.waiter) {
            const { resolve } = copyState.waiter;
            copyState.waiter = null;
            resolve();
        }
    }

    /**
     * Reject an active `COPY FROM STDIN` consumer on socket disconnect or framing error.
     * @param {Error} err - Failure cause
     * @private
     */
    _abortActiveCopyIn(err) {
        const copyState = this._activeCopyIn;
        if (!copyState) return;
        copyState.failError = err || new Error('COPY FROM STDIN aborted');
        copyState.done = true;
        this._activeCopyIn = null;
        this._resumeSocketIfNeeded();
        if (copyState.waiter) {
            const { reject } = copyState.waiter;
            copyState.waiter = null;
            reject(copyState.failError);
        }
    }

    /**
     * Builds COPY IN / COPY OUT protocol streaming callbacks for PgWire query execution.
     * @returns {Object}
     * @private
     */
    _createCopyCallbacks() {
        const handler = this;
        return {
            beginCopyIn: (columnCount) => {
                const copyState = {
                    queue: [],
                    queuedBytes: 0,
                    done: false,
                    failError: null,
                    waiter: null
                };
                handler._activeCopyIn = copyState;
                // Resume socket reads so incoming CopyData frames can flow up to the high-water mark
                handler._resumeSocketIfNeeded();
                handler.socket.write(MessageBuilder.copyInResponse(columnCount, 0));

                // Drain any CopyData/CopyDone frames already buffered in `this.buffer` on the next tick.
                setImmediate(() => {
                    if (handler._activeCopyIn === copyState && !handler.socket?.destroyed) {
                        handler.handleData(Buffer.alloc(0));
                    }
                });

                const chunks = (async function* streamCopyInChunks() {
                    while (true) {
                        if (copyState.failError) {
                            throw copyState.failError;
                        }
                        if (copyState.queue.length > 0) {
                            const item = copyState.queue.shift();
                            copyState.queuedBytes -= item.length;
                            if (handler._isCopyInAtOrBelowLowWater(copyState)) {
                                handler._resumeSocketIfNeeded();
                                if (handler.buffer.length > 0 && !handler._draining && !handler.socket?.destroyed) {
                                    setImmediate(() => {
                                        if (handler._activeCopyIn === copyState && !handler.socket?.destroyed) {
                                            handler.handleData(Buffer.alloc(0));
                                        }
                                    });
                                }
                            }
                            yield item;
                            continue;
                        }
                        if (copyState.done) {
                            break;
                        }
                        handler._resumeSocketIfNeeded();
                        if (handler.buffer.length > 0 && !handler._draining && !handler.socket?.destroyed) {
                            handler.handleData(Buffer.alloc(0));
                            continue;
                        }
                        // eslint-disable-next-line no-await-in-loop
                        await new Promise((resolve, reject) => {
                            copyState.waiter = { resolve, reject };
                        });
                    }
                }());

                return {
                    chunks,
                    finishDrain: () => {
                        if (handler._activeCopyIn === copyState) {
                            handler._activeCopyIn = null;
                        }
                        if (!handler.pendingExecute) {
                            handler._resumeSocketIfNeeded();
                        }
                    }
                };
            },
            onCopyOutStart: (columnCount) => {
                const signal = this._getWriteSignal();
                return writeWithBackpressure(this.socket, MessageBuilder.copyOutResponse(columnCount, 0), signal);
            },
            onCopyOutData: (chunk) => {
                const signal = this._getWriteSignal();
                return writeWithBackpressure(this.socket, MessageBuilder.copyData(chunk), signal);
            },
            onCopyOutEnd: () => {
                const signal = this._getWriteSignal();
                return writeWithBackpressure(this.socket, MessageBuilder.copyDone(), signal);
            }
        };
    }

    /**
     * Sends RowDescription/DataRow/CommandComplete for a single Simple Query result
     * under socket backpressure without emitting ReadyForQuery.
     * @param {*} result
     */
    async sendSingleStatementResult(result) {
        const signal = this._getWriteSignal();
        if (result?.streamed || result?.copyCompleted) {
            this._writeResultNotice(result);
            await this._emitChangedParameterStatuses(signal);
            if (this.socket && !this.socket.destroyed) {
                await writeWithBackpressure(
                    this.socket,
                    MessageBuilder.commandComplete(result.command || 'SELECT 0'),
                    signal
                );
            }
            return;
        }
        let tag = 'SELECT 0';
        if (result && Array.isArray(result.rows) && result.column_names) {
            const fields = this.buildFields(result);
            const fieldsBuf = MessageBuilder.rowDescription(fields);
            await writeWithBackpressure(this.socket, fieldsBuf, signal);

            for (const row of result.rows) {
                // eslint-disable-next-line no-await-in-loop
                await writeWithBackpressure(this.socket, MessageBuilder.dataRow(row), signal);
            }

            tag = (result.command && !['SELECT_STATEMENT', 'SET_OPERATION'].includes(result.command))
                ? result.command
                : `SELECT ${result.rows.length}`;
        } else if (result && result.status === 'ok') {
            tag = result.command || 'SUCCESS';
        }

        this._writeResultNotice(result);
        await this._emitChangedParameterStatuses(signal);
        await writeWithBackpressure(this.socket, MessageBuilder.commandComplete(tag), signal);
    }

    /**
     * Sends result for a Simple Query command followed by ReadyForQuery under socket backpressure.
     * @param {*} result
     */
    async sendResult(result) {
        await this.sendSingleStatementResult(result);
        const signal = this._getWriteSignal();
        await this._flushPendingNotifications(signal);
        await writeWithBackpressure(this.socket, MessageBuilder.readyForQuery(this.getTransactionStatus()), signal);
    }
}
