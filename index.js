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
    parseReplicationConfig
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
    parseReplicationConfig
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
function createLegacyTcpServer({ parseSql, executeSql, ValidationError, DivisionByZeroError, cleanupSession, socketTimeout }) {
    return net.createServer((socket) => {
        const client = `${socket.remoteAddress}:${socket.remotePort}`;
        console.log(`Client connected: ${client}`);
        let message = '';

        if (socketTimeout > 0) {
            socket.setTimeout(socketTimeout);
            socket.on('timeout', () => {
                console.error(`Client ${client} timed out after ${socketTimeout} ms`);
                socket.end();
            });
        }

        socket.on('data', async (data) => {
            message += data.toString();

            if (message.endsWith("\0")) {
                const queryStr = message.slice(0, message.length - 1).trim();
                const preview = queryStr.length > 512 ? `${queryStr.slice(0, 512)}... (${queryStr.length} chars)` : queryStr;
                console.log(`Received from client ${client}: ${preview}`);
                let response = null;

                try {
                    const ast = parseSql(queryStr);

                    if (!socket.session) {
                        socket.session = { transaction: null, searchPath: ['public'], currentDatabase: 'relational' };
                    }

                    response = await executeSql(ast, socket.session);
                } catch (e) {
                    console.error(e);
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
                    console.log(`Response <${respPreview}> sent through socket`);
                });
                console.log(`Written data is flushed: ${flushed}`);
                message = '';
            }
        });

        socket.on('end', () => {
            cleanupSession(socket.session);
            console.log(`Client disconnected: ${client}`);
        });

        socket.on('close', () => {
            cleanupSession(socket.session);
        });

        socket.on('error', (error) => {
            cleanupSession(socket.session);
            console.error(`Socket error for client ${client}: ${error.message}`);
            message = '';
        });
    });
}

/**
 * Starts the PgWire server and, when enabled, the legacy TCP JSON server,
 * registering graceful SIGTERM/SIGINT shutdown handlers.
 */
async function startServerProcess() {
    configureLogger(parseLogConfig(process.env));
    const logger = getLogger();
    const adminConfig = parseAdminServerConfig(process.env);
    let adminServer = null;

    const port = process.env.PORT || 3003;
    const pgwirePort = process.env.PG_WIRE_PORT || 5432;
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

    if (adminConfig.enabled) {
        adminServer = new AdminServer({
            port: adminConfig.port,
            host: adminConfig.host,
            databaseManager: getDatabaseManager()
        });
        await adminServer.start();
    }

    let legacyServer = null;
    const legacySockets = new Set();
    if (isLegacyTcpEnabled(process.env)) {
        legacyServer = createLegacyTcpServer({
            parseSql,
            executeSql,
            ValidationError,
            DivisionByZeroError,
            cleanupSession,
            socketTimeout
        });

        legacyServer.on('connection', (socket) => {
            legacySockets.add(socket);
            socket.on('close', () => {
                legacySockets.delete(socket);
            });
        });

        legacyServer.listen(port, host, () => {
            console.log(`TCP server listening on ${host}:${port}`);
        });

        legacyServer.on('error', (error) => {
            if (error.code === 'EADDRINUSE') {
                console.error(`Port ${port} is already in use. Please choose a different port or stop the other process.`);
            } else {
                console.error(`Server error: ${error.message}`);
            }

            process.exit(1);
        });

        legacyServer.on('close', () => {
            console.log('TCP server closed');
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
    const pgWireServer = new PgWireServer(pgwirePort, host, socketTimeout, pgAuthConfig, pgTlsConfig, pgLimitsConfig);
    pgWireServer.start();
    adminServer?.setReady(true);

    let shutdownInProgress = false;

    /**
     * Graceful shutdown handler for SIGTERM/SIGINT.
     * Closes active listeners, flushes all data to SSTables, truncates the WAL,
     * and exits cleanly.
     * @param {string} signal - The signal that triggered shutdown
     */
    async function handleShutdown(signal) {
        if (shutdownInProgress) return;
        shutdownInProgress = true;
        adminServer?.beginShutdown();

        logger.info(`Received ${signal}, shutting down gracefully...`, { signal });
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
            await pgWireServer.drainAndClose(shutdownGraceMs);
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

        try {
            await shutdown();
        } catch (err) {
            logger.error('Error during shutdown', { error: err.message });
        }

        process.exit(0);
    }

    process.on('SIGTERM', () => handleShutdown('SIGTERM'));
    process.on('SIGINT', () => handleShutdown('SIGINT'));
}

if (isMainModule()) {
    await startServerProcess();
}
