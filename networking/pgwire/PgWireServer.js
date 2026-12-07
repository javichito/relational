import crypto from 'node:crypto';
import tls from 'node:tls';
import { defaultRealEnv } from '../../utils/env/index.js';
import { createUserCancelError } from '../../execution-engine/QueryCancellation.js';
import { ProtocolHandler } from './ProtocolHandler.js';
import { MessageBuilder } from './MessageBuilder.js';
import { QueryProxy, isPgWireDebugEnabled } from './QueryProxy.js';
import { Authenticator } from './Authenticator.js';
import { AuthRateLimiter } from './AuthRateLimiter.js';
import {
    parseSocketTimeoutMs,
    parseMaxConnections,
    parseMaxRecvBufferBytes,
    parseHandshakeTimeoutMs
} from '../../utils/config.js';
import { getLogger } from '../../utils/Logger.js';
import { getMetricsRegistry } from '../../utils/MetricsRegistry.js';
import { getSessionRegistry } from '../../execution-engine/SessionRegistry.js';
import { cleanupSession, runWithDatabaseManager } from '../../execution-engine/index.js';

export { parseSocketTimeoutMs };

/**
 * PostgreSQL Wire Protocol Server
 * Listens for standard Postgres clients executing standard protocols.
 */
export class PgWireServer {
    /**
     * Creates a new PgWireServer.
     * @param {number|string} [port=5432] - Listening TCP port
     * @param {string} [host='127.0.0.1'] - Bind address
     * @param {number|string} [socketTimeoutMs=0] - Idle socket timeout in ms (0 disables idle disconnects)
     * @param {{ user?: string, password?: string, method?: 'trust'|'md5'|'scram-sha-256'|'auto' }} [authConfig={}] - Auth configuration
     * @param {object|null} [tlsConfig=null] - Optional TLS configuration from parseTlsConfig()
     * @param {object} [limitsConfig={}] - Optional DoS protection limits (maxConnections, maxRecvBufferBytes, handshakeTimeoutMs, authRateLimit)
     */
    constructor(port = 5432, host = '127.0.0.1', socketTimeoutMs = 0, authConfig = {}, tlsConfig = null, limitsConfig = {}) {
        this.port = port;
        this.host = host;
        this.socketTimeoutMs = parseSocketTimeoutMs(socketTimeoutMs, 0);
        this.server = null;

        this.maxConnections = parseMaxConnections(limitsConfig.maxConnections);
        this.maxRecvBufferBytes = parseMaxRecvBufferBytes(limitsConfig.maxRecvBufferBytes);
        this.handshakeTimeoutMs = parseHandshakeTimeoutMs(limitsConfig.handshakeTimeoutMs);
        this.authRateLimiter = limitsConfig.authRateLimiter ?? new AuthRateLimiter(limitsConfig.authRateLimit || {});
        this.databaseManager = limitsConfig.databaseManager || null;
        this.env = limitsConfig.env || this.databaseManager?.env || defaultRealEnv;
        /** @type {Set<{ socket: import('net').Socket, handler: ProtocolHandler|null, session: object, roleName: string|null, backendPid: number|null, released: boolean }>} */
        this.activeConnections = new Set();
        /** @type {Map<string, number>} */
        this.roleConnectionCounts = new Map();
        this._nextBackendPid = 1;
        /** @type {Map<number, { secretKey: number, session: object }>} */
        this.backendRegistry = new Map();
        this.logger = getLogger().child({ component: 'pgwire' });
        this.metricsRegistry = getMetricsRegistry();
        this.sessionRegistry = getSessionRegistry();
        this._startPromise = null;

        const authMethod = authConfig.method || ((authConfig.user && authConfig.password) ? 'md5' : 'auto');
        this.authenticator = authMethod === 'trust'
            ? null
            : new Authenticator(authConfig.user || null, authConfig.password || null, { method: authMethod });

        this.tlsConfig = null;
        this.reloadTlsConfig(tlsConfig);
    }

    /**
     * Atomically validates and replaces the server TLS configuration and shared SecureContext
     * for subsequent client SSLRequest handshakes. Preserves the previous config if validation fails.
     * @param {object|null} tlsConfig - Parsed TLS configuration from `parseTlsConfig()`, or null to disable
     */
    reloadTlsConfig(tlsConfig) {
        if (!tlsConfig) {
            this.tlsConfig = null;
            return;
        }
        const minVersion = tlsConfig.minVersion || 'TLSv1.2';
        // Validate PEM buffers upfront and share one SecureContext across all TLS upgrades
        const secureContext = tls.createSecureContext({
            key: tlsConfig.key,
            cert: tlsConfig.cert,
            ca: tlsConfig.ca,
            minVersion
        });
        this.tlsConfig = { ...tlsConfig, minVersion, secureContext };
    }

    /**
     * Dynamically updates the global connection limit (`PG_MAX_CONNECTIONS`).
     * @param {number|string|undefined|null} maxConnections - New connection limit (0 = unlimited)
     */
    setMaxConnections(maxConnections) {
        this.maxConnections = parseMaxConnections(maxConnections);
    }

    /**
     * Starts the pgwire server and resolves once the listening socket is bound,
     * or rejects if binding fails (e.g. `EADDRINUSE` / `EACCES`).
     * @returns {Promise<{ port: number, host: string }>}
     */
    start() {
        if (this.server) {
            const addr = this.server.address();
            if (addr) {
                return Promise.resolve({ port: addr.port, host: addr.address });
            }
            if (this._startPromise) {
                return this._startPromise;
            }
        }

        this.server = this.env.net.createServer((socket) => {
            if (this.maxConnections > 0 && this.activeConnections.size >= this.maxConnections) {
                this.metricsRegistry.recordConnectionRejected('max_connections');
                this.logger.warn('Rejected client connection: max_connections reached', {
                    max_connections: this.maxConnections
                });
                socket.write(MessageBuilder.errorResponse('FATAL', '53300', 'sorry, too many clients already'));
                socket.end();
                return;
            }

            this.metricsRegistry.recordConnectionAccepted();
            const client = `${socket.remoteAddress}:${socket.remotePort}`;
            if (isPgWireDebugEnabled()) {
                this.logger.debug('Client connected', { client });
            }

            // Only arm idle timeouts when explicitly configured so pooled connections stay alive by default
            if (this.socketTimeoutMs > 0) {
                socket.setTimeout(this.socketTimeoutMs);
                socket.on('timeout', () => {
                    this.logger.warn('Client socket idle timeout', { client, timeout_ms: this.socketTimeoutMs });
                    socket.end();
                });
            }

            const session = {
                transaction: null,
                searchPath: ['public'],
                currentDatabase: 'relational',
                ...(this.databaseManager ? { databaseManager: this.databaseManager } : {})
            };
            const connEntry = { socket, handler: null, session, roleName: null, backendPid: null, released: false };
            this.activeConnections.add(connEntry);

            const backendPid = this._nextBackendPid;
            this._nextBackendPid = this._nextBackendPid >= 0x7fffffff ? 1 : this._nextBackendPid + 1;
            const secretKey = this.env.rng.nextInt(1, 0x7fffffff);

            const releaseConnection = () => {
                if (connEntry.released) {
                    return;
                }
                connEntry.released = true;
                this.activeConnections.delete(connEntry);
                if (connEntry.backendPid !== null) {
                    this.backendRegistry.delete(connEntry.backendPid);
                    this.sessionRegistry.unregisterSession(connEntry.backendPid);
                    connEntry.backendPid = null;
                }
                if (connEntry.roleName !== null) {
                    const prev = this.roleConnectionCounts.get(connEntry.roleName) || 0;
                    if (prev <= 1) {
                        this.roleConnectionCounts.delete(connEntry.roleName);
                    } else {
                        this.roleConnectionCounts.set(connEntry.roleName, prev - 1);
                    }
                    connEntry.roleName = null;
                }
            };

            const acquireRoleSlot = (username, roleRecord) => {
                if (connEntry.released) {
                    return false;
                }
                const connLimit = roleRecord?.connLimit;
                const current = this.roleConnectionCounts.get(username) || 0;
                if (Number.isSafeInteger(connLimit) && connLimit >= 0 && current >= connLimit) {
                    return false;
                }
                this.roleConnectionCounts.set(username, current + 1);
                connEntry.roleName = username;
                return true;
            };

            connEntry.handler = new ProtocolHandler(
                socket,
                (query, callback, options) => {
                    runWithDatabaseManager(this.databaseManager, () => {
                        QueryProxy.execute(query, session, callback, options);
                    });
                },
                session,
                this.authenticator,
                this.tlsConfig,
                {
                    databaseManager: this.databaseManager,
                    maxRecvBufferBytes: this.maxRecvBufferBytes,
                    handshakeTimeoutMs: this.handshakeTimeoutMs,
                    authRateLimiter: this.authRateLimiter,
                    remoteAddress: socket.remoteAddress || 'unknown',
                    acquireRoleSlot,
                    backendPid,
                    secretKey,
                    onRegisterBackend: (pid, key) => {
                        this.backendRegistry.set(pid, { secretKey: key, session });
                        connEntry.backendPid = pid;
                        this.sessionRegistry.registerSession(pid, {
                            session,
                            clientAddr: socket.remoteAddress || null,
                            clientPort: socket.remotePort ?? null,
                            onTerminate: () => {
                                if (connEntry.handler && typeof connEntry.handler.terminateConnection === 'function') {
                                    connEntry.handler.terminateConnection();
                                } else {
                                    cleanupSession(session);
                                    if (socket && !socket.destroyed) {
                                        socket.destroy();
                                    }
                                }
                            }
                        });
                    },
                    onCancelRequest: (pid, key) => this.handleCancelRequest(pid, key)
                }
            );

            socket.on('end', () => {
                cleanupSession(session);
                if (isPgWireDebugEnabled()) {
                    this.logger.debug('Client disconnected', { client, pid: connEntry.backendPid });
                }
            });

            socket.on('close', () => {
                releaseConnection();
                cleanupSession(session);
            });

            socket.on('error', (error) => {
                releaseConnection();
                cleanupSession(session);
                this.logger.error('Client socket error', { client, error: error.message });
            });
        });

        const mode = this.authenticator ? this.authenticator.method.toUpperCase() : 'trust';
        const tlsMode = this.tlsConfig ? (this.tlsConfig.mode || 'prefer') : 'off';

        this._startPromise = new Promise((resolve, reject) => {
            let settled = false;
            const srv = this.server;
            const onStartupError = (error) => {
                srv.off('listening', onListening);
                if (error.code === 'EADDRINUSE') {
                    this.logger.error('PgWire port already in use', { port: this.port, code: error.code });
                } else {
                    this.logger.error('PgWire server error', { error: error.message, code: error.code });
                }
                if (!settled) {
                    settled = true;
                    this._startPromise = null;
                    reject(error);
                }
            };
            const onListening = () => {
                srv.off('error', onStartupError);
                srv.on('error', (error) => {
                    this.logger.error('PgWire server error', { error: error.message, code: error.code });
                });
                const addr = srv.address();
                const boundPort = addr?.port ?? this.port;
                const boundHost = addr?.address ?? this.host;
                this.logger.info('PgWire server listening', {
                    host: boundHost,
                    port: boundPort,
                    auth: mode,
                    tls: tlsMode
                });
                if (!settled) {
                    settled = true;
                    resolve({ port: boundPort, host: boundHost });
                }
            };
            srv.once('error', onStartupError);
            srv.once('listening', onListening);
            srv.listen(this.port, this.host);
        });
        return this._startPromise;
    }

    /**
     * Closes the PgWire listener immediately without draining active connections.
     */
    close() {
        this._startPromise = null;
        if (this.server) {
            this.server.close();
            this.logger.info('PgWire server closed');
        }
    }

    /**
     * Handles a PostgreSQL CancelRequest (`BackendKeyData` pid + secretKey verification)
     * using constant-time secret comparison and aborts the target session's active query if running.
     * @param {number} pid - Target backend ID from BackendKeyData
     * @param {number} secretKey - Secret cancellation token from BackendKeyData
     * @returns {boolean} True when a matching in-flight query was canceled
     */
    handleCancelRequest(pid, secretKey) {
        if (!Number.isInteger(pid) || !Number.isInteger(secretKey)) {
            return false;
        }
        const entry = this.backendRegistry.get(pid);
        if (!entry) {
            return false;
        }
        const expectedBuf = Buffer.allocUnsafe(4);
        const providedBuf = Buffer.allocUnsafe(4);
        expectedBuf.writeInt32BE(entry.secretKey, 0);
        providedBuf.writeInt32BE(secretKey, 0);
        if (!crypto.timingSafeEqual(expectedBuf, providedBuf)) {
            return false;
        }
        const controller = entry.session?.activeQueryController;
        if (controller && !controller.signal.aborted) {
            controller.abort(createUserCancelError());
            return true;
        }
        return false;
    }

    /**
     * Stops accepting new connections, terminates idle connections with FATAL 57P01,
     * waits up to `graceMs` for in-flight queries to complete cleanly, and forcefully
     * destroys any remaining sockets after the deadline expires.
     * @param {number} [graceMs=10000] - Grace period in milliseconds before forced termination
     * @returns {Promise<{ forced: number }>} Number of connections forcefully destroyed after timeout
     */
    async drainAndClose(graceMs = 10_000) {
        this._startPromise = null;
        if (!this.server) {
            return { forced: 0 };
        }

        const closePromise = new Promise((resolve) => {
            this.server.close(() => resolve());
        });

        const entries = Array.from(this.activeConnections);
        const waitPromises = [];

        for (const entry of entries) {
            entry.handler.beginShutdown();
            if (!entry.handler.isBusy()) {
                entry.handler.terminateForShutdown(false);
                continue;
            }
            const drainPromise = entry.handler.waitUntilIdle().then(() => {
                entry.handler.terminateForShutdown(false);
            });
            waitPromises.push(drainPromise);
        }

        let timedOut = false;
        const destroyRemaining = () => {
            let count = 0;
            for (const entry of entries) {
                if (entry.handler?.socket && !entry.handler.socket.destroyed) {
                    count++;
                    entry.handler.terminateForShutdown(true);
                } else if (entry.socket && !entry.socket.destroyed) {
                    count++;
                    const controller = entry.session?.activeQueryController;
                    if (controller && !controller.signal.aborted) {
                        const err = new Error('terminating connection due to administrator command');
                        err.sqlState = '57P01';
                        controller.abort(err);
                    }
                    entry.socket.destroy();
                } else {
                    entry.handler?.terminateForShutdown(true);
                }
            }
            return count;
        };

        const completion = Promise.allSettled(waitPromises).then(() => closePromise);
        if (graceMs > 0) {
            let timer = null;
            const timeoutPromise = new Promise((resolve) => {
                timer = this.env.clock.setTimeout(() => {
                    timedOut = true;
                    resolve();
                }, graceMs);
                if (typeof timer.unref === 'function') {
                    timer.unref();
                }
            });
            await Promise.race([completion, timeoutPromise]);
            if (timer) {
                this.env.clock.clearTimeout(timer);
            }
        } else {
            timedOut = true;
        }

        const forced = timedOut ? destroyRemaining() : 0;
        await closePromise;
        this.logger.info('PgWire server closed gracefully', { forced });
        return { forced };
    }
}
