import fs from 'node:fs';
import net from 'net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
    parseSocketTimeoutMs,
    isLegacyTcpEnabled,
    parseTlsConfig,
    parseAuthMethod,
    parseMaxConnections,
    parseMaxRecvBufferBytes,
    parseHandshakeTimeoutMs,
    parseAuthRateLimitConfig,
    parseShutdownGraceMs,
    parseLogConfig,
    parseAdminServerConfig,
    parseWalArchiveConfig,
    parseReplicationConfig,
    registerConfigReloader,
    reloadConfig
} from './utils/config.js';
import { configureLogger, getLogger } from './utils/Logger.js';

export {
    parseSocketTimeoutMs,
    isLegacyTcpEnabled,
    parseTlsConfig,
    parseAuthMethod,
    parseMaxConnections,
    parseMaxRecvBufferBytes,
    parseHandshakeTimeoutMs,
    parseAuthRateLimitConfig,
    parseShutdownGraceMs,
    parseLogConfig,
    parseAdminServerConfig,
    parseWalArchiveConfig,
    parseReplicationConfig,
    reloadConfig
};

/**
 * Checks whether this module was executed directly as the Node.js entrypoint.
 * Prevents importing helpers in unit tests from opening storage or binding ports.
 * @returns {boolean}
 */
function isMainModule() {
    if (!process.argv[1]) return false;
    try {
        return fs.realpathSync(process.argv[1]) === fs.realpathSync(fileURLToPath(import.meta.url));
    } catch {
        return path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
    }
}

/**
 * Creates the unauthenticated legacy TCP JSON server (used in dev mode and legacy tests).
 * @param {object} deps - Execution dependencies and socket configuration
 * @param {function} deps.parseSql - SQL parser function
 * @param {function} deps.executeSql - SQL executor function
 * @param {function} deps.ValidationError - ValidationError constructor
 * @param {function} deps.DivisionByZeroError - DivisionByZeroError constructor
 * @param {function} deps.cleanupSession - Session disconnect cleanup function
 * @param {number} deps.socketTimeout - Idle timeout in ms (0 = disabled)
 * @returns {import('net').Server}
 */
function createLegacyTcpServer({ parseSql, executeSql, ValidationError, DivisionByZeroError, cleanupSession, socketTimeout, logger }) {
    const tcpLogger = logger || getLogger().child({ component: 'legacy-tcp' });
    return net.createServer((socket) => {
        const client = `${socket.remoteAddress}:${socket.remotePort}`;
        tcpLogger.debug('Legacy TCP client connected', { client });
        let message = '';

        if (socketTimeout > 0) {
            socket.setTimeout(socketTimeout);
            socket.on('timeout', () => {
                tcpLogger.warn('Legacy TCP client timed out', { client, timeout_ms: socketTimeout });
                socket.end();
            });
        }

        socket.on('data', async (data) => {
            message += data.toString();

            if (message.endsWith("\0")) {
                const queryStr = message.slice(0, message.length - 1).trim();
                const preview = queryStr.length > 512 ? `${queryStr.slice(0, 512)}... (${queryStr.length} chars)` : queryStr;
                tcpLogger.debug('Legacy TCP query received', { client, query: preview });
                let response = null;

                try {
                    const ast = parseSql(queryStr);

                    if (!socket.session) {
                        socket.session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
                    }

                    response = await executeSql(ast, socket.session);
                } catch (e) {
                    tcpLogger.error('Legacy TCP query execution error', { client, error: e.message });
                    let errorType = 'parsing_error';
                    if (e instanceof DivisionByZeroError) {
                        errorType = 'division_by_zero_error';
                    } else if (e instanceof ValidationError) {
                        errorType = 'validation_error';
                    }

                    response = `${JSON.stringify({ status: 'error', error_type: errorType, message: e.message })}\0`;
                }

                const respPreview = response.length > 512 ? `${response.slice(0, 512)}... (${response.length} chars)` : response;
                const flushed = socket.write(response, 'utf8', () => {
                    tcpLogger.debug('Legacy TCP response sent', { client, response: respPreview });
                });
                tcpLogger.debug('Legacy TCP socket write', { client, flushed });
                message = '';
            }
        });

        socket.on('end', () => {
            cleanupSession(socket.session);
            tcpLogger.debug('Legacy TCP client disconnected', { client });
        });

        socket.on('close', () => {
            cleanupSession(socket.session);
        });

        socket.on('error', (error) => {
            cleanupSession(socket.session);
            tcpLogger.error('Legacy TCP socket error', { client, error: error.message });
            message = '';
        });
    });
}

/**
 * Starts the PgWire server and, when enabled, the legacy TCP JSON server,
 * registering graceful SIGTERM/SIGINT shutdown, SIGHUP reload, and fatal error handlers.
 */
async function startServerProcess() {
    configureLogger(parseLogConfig(process.env));
    const logger = getLogger();
    const adminConfig = parseAdminServerConfig(process.env);

    let adminServer = null;
    let legacyServer = null;
    const legacySockets = new Set();
    let pgWireServer = null;
    let shutdownFn = null;
    let shutdownInProgress = false;
    let fatalInProgress = false;

    /**
     * Drains active listeners and flushes storage before exiting with the given code.
     * @param {number} exitCode - Process exit code (`0` for clean signal, `1` for fatal fault)
     */
    async function teardownAndExit(exitCode) {
        registerConfigReloader(null);
        adminServer?.beginShutdown();

        const shutdownGraceMs = parseShutdownGraceMs(
            process.env.SHUTDOWN_GRACE_MS ?? process.env.PG_SHUTDOWN_GRACE_MS
        );

        if (legacyServer) {
            legacyServer.close();
            for (const socket of legacySockets) {
                socket.end();
            }
        }
        try {
            await pgWireServer?.drainAndClose(exitCode === 0 ? shutdownGraceMs : Math.min(shutdownGraceMs, 1000));
        } catch (err) {
            logger.error('Error draining PgWire connections', { error: err.message });
        }
        for (const socket of legacySockets) {
            if (!socket.destroyed) {
                socket.destroy();
            }
        }

        try {
            await adminServer?.close();
        } catch (err) {
            logger.error('Error closing admin HTTP server', { error: err.message });
        }

        if (typeof shutdownFn === 'function') {
            try {
                await shutdownFn();
            } catch (err) {
                logger.error('Error during shutdown', { error: err.message });
            }
        }

        process.exit(exitCode);
    }

    /**
     * Fatal error handler for uncaughtException and unhandledRejection.
     * Logs structured context, transitions /readyz to 503, flushes storage cleanly, and exits 1.
     * @param {string} kind - Error event name
     * @param {*} err - Thrown error or rejection reason
     */
    async function handleFatalError(kind, err) {
        const message = err instanceof Error ? err.message : String(err);
        const stack = err instanceof Error ? err.stack : undefined;
        logger.error(`Fatal ${kind}`, {
            event: kind,
            error: message,
            ...(stack ? { stack } : {})
        });
        if (fatalInProgress) {
            return;
        }
        fatalInProgress = true;
        adminServer?.beginShutdown();

        const failSafeTimer = setTimeout(() => {
            process.exit(1);
        }, 5000);
        failSafeTimer.unref?.();

        if (!shutdownInProgress) {
            shutdownInProgress = true;
            await teardownAndExit(1);
        } else {
            process.exit(1);
        }
    }

    process.on('uncaughtException', (err) => {
        void handleFatalError('uncaughtException', err);
    });
    process.on('unhandledRejection', (reason) => {
        void handleFatalError('unhandledRejection', reason);
    });

    const port = process.env.PORT ?? 3003;
    const pgwirePort = process.env.PG_WIRE_PORT ?? 5432;
    const host = process.env.HOST || "127.0.0.1";
    const socketTimeout = parseSocketTimeoutMs(process.env.SOCKET_TIMEOUT_MS, 0);

    const [
        { default: parseSql },
        { default: executeSql, ValidationError, DivisionByZeroError, cleanupSession, shutdown, getDatabaseManager },
        { PgWireServer },
        { AdminServer }
    ] = await Promise.all([
        import('./parser/index.js'),
        import('./execution-engine/index.js'),
        import('./networking/pgwire/PgWireServer.js'),
        import('./networking/http/AdminServer.js')
    ]);
    shutdownFn = shutdown;

    try {
        if (adminConfig.enabled) {
            adminServer = new AdminServer({
                port: adminConfig.port,
                host: adminConfig.host,
                databaseManager: getDatabaseManager()
            });
            await adminServer.start();
        }

        if (isLegacyTcpEnabled(process.env)) {
            const tcpLogger = logger.child({ component: 'legacy-tcp' });
            legacyServer = createLegacyTcpServer({
                parseSql,
                executeSql,
                ValidationError,
                DivisionByZeroError,
                cleanupSession,
                socketTimeout,
                logger: tcpLogger
            });

            legacyServer.on('connection', (socket) => {
                legacySockets.add(socket);
                socket.on('close', () => {
                    legacySockets.delete(socket);
                });
            });

            await new Promise((resolve, reject) => {
                const onStartupErr = (error) => {
                    legacyServer.off('listening', onListening);
                    if (error.code === 'EADDRINUSE') {
                        tcpLogger.error('Legacy TCP port already in use', { port, code: error.code });
                    } else {
                        tcpLogger.error('Legacy TCP server error', { error: error.message, code: error.code });
                    }
                    reject(error);
                };
                const onListening = () => {
                    legacyServer.off('error', onStartupErr);
                    legacyServer.on('error', (error) => {
                        tcpLogger.error('Legacy TCP server error', { error: error.message, code: error.code });
                    });
                    const addr = legacyServer.address();
                    tcpLogger.info('Legacy TCP server listening', {
                        host: addr?.address ?? host,
                        port: addr?.port ?? port
                    });
                    resolve();
                };
                legacyServer.once('error', onStartupErr);
                legacyServer.once('listening', onListening);
                legacyServer.listen(port, host);
            });

            legacyServer.on('close', () => {
                tcpLogger.info('Legacy TCP server closed');
            });
        }

        const pgAuthConfig = {
            user: process.env.PG_USER || undefined,
            password: process.env.PG_PASSWORD || undefined,
            method: parseAuthMethod(process.env),
        };
        const pgTlsConfig = parseTlsConfig(process.env);
        const pgLimitsConfig = {
            maxConnections: parseMaxConnections(process.env.PG_MAX_CONNECTIONS),
            maxRecvBufferBytes: parseMaxRecvBufferBytes(process.env.PG_MAX_RECV_BUFFER_BYTES),
            handshakeTimeoutMs: parseHandshakeTimeoutMs(process.env.PG_HANDSHAKE_TIMEOUT_MS),
            authRateLimit: parseAuthRateLimitConfig(process.env)
        };
        pgWireServer = new PgWireServer(pgwirePort, host, socketTimeout, pgAuthConfig, pgTlsConfig, pgLimitsConfig);
        await pgWireServer.start();
    } catch (startupErr) {
        logger.error('Fatal startup failure', { error: startupErr.message, code: startupErr.code });
        if (!shutdownInProgress) {
            shutdownInProgress = true;
            await teardownAndExit(1);
        }
        return;
    }

    // Only advertise readiness once PgWire (and legacy TCP if enabled) are bound and accepting connections
    adminServer?.setReady(true);

    /**
     * Dynamically reloads log level, slow-query threshold, max_connections, and TLS certificates.
     * Validates all settings before applying them so invalid reloads leave existing config intact.
     * @param {NodeJS.ProcessEnv} [env=process.env] - Environment configuration source
     * @returns {boolean}
     */
    function reloadServerConfig(env = process.env) {
        const logCfg = parseLogConfig(env);
        const maxConns = parseMaxConnections(env.PG_MAX_CONNECTIONS);
        const tlsCfg = parseTlsConfig(env);

        pgWireServer.reloadTlsConfig(tlsCfg);
        pgWireServer.setMaxConnections(maxConns);
        configureLogger({
            level: logCfg.level,
            format: logCfg.format,
            minDurationStatementMs: logCfg.minDurationStatementMs
        });
        logger.info('Server configuration reloaded', {
            log_level: logCfg.level,
            log_format: logCfg.format,
            log_min_duration_statement: logCfg.minDurationStatementMs,
            max_connections: maxConns,
            tls: tlsCfg ? tlsCfg.mode : 'off'
        });
        return true;
    }

    registerConfigReloader(reloadServerConfig);

    /**
     * Graceful shutdown handler for SIGTERM/SIGINT.
     * Closes active listeners, flushes all data to SSTables, truncates the WAL,
     * and exits cleanly.
     * @param {string} signal - The signal that triggered shutdown
     */
    async function handleShutdown(signal) {
        if (shutdownInProgress) return;
        shutdownInProgress = true;
        logger.info(`Received ${signal}, shutting down gracefully...`, { signal });
        await teardownAndExit(0);
    }

    process.on('SIGTERM', () => handleShutdown('SIGTERM'));
    process.on('SIGINT', () => handleShutdown('SIGINT'));
    process.on('SIGHUP', () => {
        try {
            reloadServerConfig();
        } catch (err) {
            logger.error('Failed to reload configuration on SIGHUP', { error: err.message });
        }
    });
}

if (isMainModule()) {
    await startServerProcess();
}
